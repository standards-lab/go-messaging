package nats_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/standards-lab/go-messaging/nats"
)

type creds struct {
	user, password, token, credsFile string
}

func brokerConfig(c creds) nats.Config {
	return nats.Config{URL: "u", Stream: "s", Prefix: "p", User: c.user, Password: c.password, Token: c.token, CredsFile: c.credsFile}
}

func queueConfig(c creds) nats.QueueConfig {
	return nats.QueueConfig{URL: "u", Stream: "s", Subject: "j", DeadLetter: "d", User: c.user, Password: c.password, Token: c.token, CredsFile: c.credsFile}
}

func TestCredentialsValidateAccepts(t *testing.T) {
	for name, c := range map[string]creds{
		"none":              {},
		"user and password": {user: "alice", password: "hunter2"},
		"token":             {token: "s3cret"},
		"creds file":        {credsFile: "/run/secrets/nats.creds"},
	} {
		if err := brokerConfig(c).Validate(); err != nil {
			t.Errorf("%s: Config.Validate = %v", name, err)
		}
		if err := queueConfig(c).Validate(); err != nil {
			t.Errorf("%s: QueueConfig.Validate = %v", name, err)
		}
	}
}

func TestCredentialsValidateRejects(t *testing.T) {
	together := "set one of user and password, token, or creds_file"
	for name, tc := range map[string]struct {
		creds
		want []string
	}{
		"password without user":    {creds{password: "hunter2"}, []string{"password is set without a user"}},
		"user without password":    {creds{user: "alice"}, []string{"user is set without a password"}},
		"user, password and token": {creds{user: "alice", password: "hunter2", token: "s3cret"}, []string{"user, password, token are set together", together}},
		"token plus user":          {creds{user: "alice", token: "s3cret"}, []string{"user, token are set together", together}},
		"token plus password":      {creds{password: "hunter2", token: "s3cret"}, []string{"password is set without a user", "password, token are set together"}},
		"creds plus user":          {creds{user: "alice", password: "hunter2", credsFile: "f"}, []string{"user, password, creds_file are set together"}},
		"creds plus token":         {creds{token: "s3cret", credsFile: "f"}, []string{"token, creds_file are set together"}},
		"creds plus password":      {creds{password: "hunter2", credsFile: "f"}, []string{"password, creds_file are set together"}},
	} {
		t.Run(name, func(t *testing.T) {
			check := func(what string, err error) {
				t.Helper()
				if err == nil {
					t.Fatalf("%s accepted %+v", what, tc.creds)
				}
				for _, want := range tc.want {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("%s = %v, want an error naming %q", what, err, want)
					}
				}
				for _, secret := range []string{"hunter2", "s3cret"} {
					if strings.Contains(err.Error(), secret) {
						t.Errorf("%s = %v, which carries a secret", what, err)
					}
				}
			}
			check("Config.Validate", brokerConfig(tc.creds).Validate())
			check("QueueConfig.Validate", queueConfig(tc.creds).Validate())
			_, err := nats.New(brokerConfig(tc.creds))
			check("New", err)
			_, err = nats.NewQueue(queueConfig(tc.creds))
			check("NewQueue", err)
		})
	}
}

func TestCredentialsValidateRejectsUnparseableURL(t *testing.T) {
	url := "nats://127.0.0.1:4222, nats://alice:hunter%zz@127.0.0.1:4223"
	cfg := brokerConfig(creds{})
	cfg.URL = url
	qcfg := queueConfig(creds{})
	qcfg.URL = url
	for what, err := range map[string]error{"Config.Validate": cfg.Validate(), "QueueConfig.Validate": qcfg.Validate()} {
		if err == nil || !strings.Contains(err.Error(), "url: server 2 does not parse") {
			t.Errorf("%s = %v, want server 2 refused", what, err)
		}
		if err != nil && (strings.Contains(err.Error(), "hunter") || strings.Contains(err.Error(), "alice")) {
			t.Errorf("%s = %v, which carries the URL's userinfo", what, err)
		}
	}
}

func TestCredentialsMerge(t *testing.T) {
	doc := []byte(`{"user":"alice","password":"hunter2","token":"t","creds_file":"f"}`)

	var overlay nats.Config
	if err := json.Unmarshal(doc, &overlay); err != nil {
		t.Fatal(err)
	}
	cfg := nats.Config{User: "base", Password: "base", Token: "base", CredsFile: "base"}
	cfg.Merge(&nats.Config{})
	if cfg.User != "base" || cfg.Password != "base" || cfg.Token != "base" || cfg.CredsFile != "base" {
		t.Errorf("an empty overlay changed the credentials: %+v", cfg)
	}
	cfg.Merge(&overlay)
	if cfg.User != "alice" || cfg.Password != "hunter2" || cfg.Token != "t" || cfg.CredsFile != "f" {
		t.Errorf("Config.Merge = %+v, want the overlay's credentials", cfg)
	}

	var qoverlay nats.QueueConfig
	if err := json.Unmarshal(doc, &qoverlay); err != nil {
		t.Fatal(err)
	}
	qcfg := nats.QueueConfig{User: "base", Password: "base", Token: "base", CredsFile: "base"}
	qcfg.Merge(&nats.QueueConfig{})
	if qcfg.User != "base" || qcfg.Password != "base" || qcfg.Token != "base" || qcfg.CredsFile != "base" {
		t.Errorf("an empty overlay changed the credentials: %+v", qcfg)
	}
	qcfg.Merge(&qoverlay)
	if qcfg.User != "alice" || qcfg.Password != "hunter2" || qcfg.Token != "t" || qcfg.CredsFile != "f" {
		t.Errorf("QueueConfig.Merge = %+v, want the overlay's credentials", qcfg)
	}
}

func TestCredentialsFinalizeEnv(t *testing.T) {
	for name, env := range map[string]string{"Config": "SVC_NATS_", "QueueConfig": "SVC_NATS_QUEUE_"} {
		t.Run(name, func(t *testing.T) {
			finalize := func(c creds) (creds, error) {
				if name == "Config" {
					cfg := nats.Config{Stream: "s", Prefix: "p", User: c.user, Password: c.password, Token: c.token, CredsFile: c.credsFile}
					err := cfg.Finalize("svc")
					return creds{cfg.User, cfg.Password, cfg.Token, cfg.CredsFile}, err
				}
				cfg := nats.QueueConfig{Stream: "s", Subject: "j", DeadLetter: "d", User: c.user, Password: c.password, Token: c.token, CredsFile: c.credsFile}
				err := cfg.Finalize("svc")
				return creds{cfg.User, cfg.Password, cfg.Token, cfg.CredsFile}, err
			}

			t.Run("user and password", func(t *testing.T) {
				t.Setenv(env+"USER", "alice")
				t.Setenv(env+"PASSWORD", "hunter2")
				got, err := finalize(creds{user: "file", password: "file"})
				if err != nil {
					t.Fatal(err)
				}
				if want := (creds{user: "alice", password: "hunter2"}); got != want {
					t.Errorf("Finalize = %+v, want %+v", got, want)
				}
			})
			t.Run("password alone", func(t *testing.T) {
				t.Setenv(env+"PASSWORD", "hunter2")
				got, err := finalize(creds{user: "alice"})
				if err != nil {
					t.Fatal(err)
				}
				if want := (creds{user: "alice", password: "hunter2"}); got != want {
					t.Errorf("Finalize = %+v, want %+v", got, want)
				}
			})
			t.Run("token", func(t *testing.T) {
				t.Setenv(env+"TOKEN", "s3cret")
				got, err := finalize(creds{})
				if err != nil {
					t.Fatal(err)
				}
				if want := (creds{token: "s3cret"}); got != want {
					t.Errorf("Finalize = %+v, want %+v", got, want)
				}
			})
			t.Run("creds file", func(t *testing.T) {
				t.Setenv(env+"CREDS_FILE", "/run/secrets/nats.creds")
				got, err := finalize(creds{})
				if err != nil {
					t.Fatal(err)
				}
				if want := (creds{credsFile: "/run/secrets/nats.creds"}); got != want {
					t.Errorf("Finalize = %+v, want %+v", got, want)
				}
			})
			t.Run("token over a file's user", func(t *testing.T) {
				t.Setenv(env+"TOKEN", "s3cret")
				_, err := finalize(creds{user: "alice", password: "hunter2"})
				if err == nil || !strings.Contains(err.Error(), "user, password, token are set together") {
					t.Errorf("Finalize = %v, want the two forms refused", err)
				}
			})
		})
	}
}

func TestStartRedactsCredentials(t *testing.T) {
	first, second := closedURL(t), closedURL(t)
	url := strings.Replace(first, "nats://", "nats://s3cret-token@", 1) + "," + strings.Replace(second, "nats://", "nats://alice:hunter2@", 1)
	want := fmt.Sprintf("nats: connect %s,%s: ", first, second)

	b, err := nats.New(nats.Config{URL: url, Stream: "test", Prefix: "test"})
	if err != nil {
		t.Fatal(err)
	}
	q, err := nats.NewQueue(nats.QueueConfig{URL: url, Stream: "test", Subject: "test.jobs", DeadLetter: "test.dead"})
	if err != nil {
		t.Fatal(err)
	}
	for what, start := range map[string]func(context.Context) error{"Broker.Start": b.Start, "Queue.Start": q.Start} {
		t.Run(what, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := start(ctx)
			if err == nil {
				t.Fatal("Start succeeded against closed ports")
			}
			if !strings.HasPrefix(err.Error(), want) {
				t.Errorf("Start = %v, want it to begin %q", err, want)
			}
			for _, secret := range []string{"s3cret", "alice", "hunter2", "@"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("Start = %v, which carries %q", err, secret)
				}
			}
		})
	}
}

func TestStartNamesDefaultPort(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b, err := nats.New(nats.Config{URL: "alice:hunter2@127.0.0.1", Stream: "test", Prefix: "test"})
	if err != nil {
		t.Fatal(err)
	}
	err = b.Start(ctx)
	if want := "nats: connect nats://127.0.0.1:4222: context canceled"; err == nil || err.Error() != want {
		t.Errorf("Start = %v, want %q", err, want)
	}
}

type connectInfo struct {
	User  string `json:"user"`
	Pass  string `json:"pass"`
	Token string `json:"auth_token"`
	JWT   string `json:"jwt"`
	Sig   string `json:"sig"`
}

func sentConnect(t *testing.T, start func(url string) error) connectInfo {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	sent := make(chan connectInfo, 1)
	go func() {
		c, err := lis.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		if _, err := fmt.Fprintf(c, "INFO {\"server_id\":\"fake\",\"max_payload\":1048576,\"nonce\":\"n0nce\"}\r\n"); err != nil {
			return
		}
		line, err := bufio.NewReader(c).ReadString('\n')
		if err != nil {
			return
		}
		var info connectInfo
		if payload, ok := strings.CutPrefix(line, "CONNECT "); ok && json.Unmarshal([]byte(payload), &info) == nil {
			sent <- info
		}
	}()
	if err := start(lis.Addr().String()); err == nil {
		t.Fatal("Start succeeded against a server that closes after CONNECT")
	}
	select {
	case info := <-sent:
		return info
	default:
		t.Fatal("the client sent no CONNECT")
		return connectInfo{}
	}
}

func TestStartSendsCredentials(t *testing.T) {
	for name, tc := range map[string]struct {
		creds
		userinfo string
		check    func(connectInfo) bool
	}{
		"user and password": {creds: creds{user: "alice", password: "hunter2"}, check: func(c connectInfo) bool {
			return c.User == "alice" && c.Pass == "hunter2" && c.Token == "" && c.JWT == ""
		}},
		"token": {creds: creds{token: "s3cret"}, check: func(c connectInfo) bool {
			return c.Token == "s3cret" && c.User == "" && c.JWT == ""
		}},
		"creds file": {creds: creds{credsFile: "testdata/user.creds"}, check: func(c connectInfo) bool {
			return c.JWT == "eyJ0eXAiOiJKV1QifQ.e30.user-jwt" && c.Sig != "" && c.User == "" && c.Token == ""
		}},
		"URL's user over User": {creds: creds{user: "alice", password: "hunter2"}, userinfo: "bob:pw@", check: func(c connectInfo) bool {
			return c.User == "bob" && c.Pass == "pw"
		}},
		"URL's token over Token": {creds: creds{token: "s3cret"}, userinfo: "url-token@", check: func(c connectInfo) bool {
			return c.Token == "url-token"
		}},
	} {
		t.Run(name, func(t *testing.T) {
			for what, start := range map[string]func(url string) error{
				"Broker.Start": func(url string) error {
					cfg := brokerConfig(tc.creds)
					cfg.URL = "nats://" + tc.userinfo + url
					b, err := nats.New(cfg)
					if err != nil {
						t.Fatal(err)
					}
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					return b.Start(ctx)
				},
				"Queue.Start": func(url string) error {
					cfg := queueConfig(tc.creds)
					cfg.URL = "nats://" + tc.userinfo + url
					q, err := nats.NewQueue(cfg)
					if err != nil {
						t.Fatal(err)
					}
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					return q.Start(ctx)
				},
			} {
				if got := sentConnect(t, start); !tc.check(got) {
					t.Errorf("%s sent CONNECT %+v", what, got)
				}
			}
		})
	}
}
