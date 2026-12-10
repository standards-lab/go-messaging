package nats

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	natsgo "github.com/nats-io/nats.go"
)

type credentials struct {
	user, password, token, credsFile string
}

func (c credentials) check() []error {
	var errs []error
	if c.password != "" && c.user == "" {
		errs = append(errs, errors.New("password is set without a user"))
	}
	if c.user != "" && c.password == "" {
		errs = append(errs, errors.New("user is set without a password"))
	}
	var set []string
	forms := 0
	if c.user != "" || c.password != "" {
		forms++
	}
	if c.user != "" {
		set = append(set, "user")
	}
	if c.password != "" {
		set = append(set, "password")
	}
	if c.token != "" {
		forms++
		set = append(set, "token")
	}
	if c.credsFile != "" {
		forms++
		set = append(set, "creds_file")
	}
	if forms > 1 {
		errs = append(errs, fmt.Errorf("%s are set together: set one of user and password, token, or creds_file", strings.Join(set, ", ")))
	}
	return errs
}

func (c credentials) options() []natsgo.Option {
	switch {
	case c.user != "":
		return []natsgo.Option{natsgo.UserInfo(c.user, c.password)}
	case c.token != "":
		return []natsgo.Option{natsgo.Token(c.token)}
	case c.credsFile != "":
		return []natsgo.Option{natsgo.UserCredentials(c.credsFile)}
	}
	return nil
}

func serverURLs(s string) []string {
	var out []string
	for u := range strings.SplitSeq(s, ",") {
		if u = strings.TrimSpace(u); u != "" {
			out = append(out, u)
		}
	}
	return out
}

func parseServer(s string) (*url.URL, error) {
	if !strings.Contains(s, "://") {
		s = "nats://" + s
	}
	return url.Parse(s)
}

func checkURL(s string) error {
	for i, srv := range serverURLs(s) {
		if _, err := parseServer(srv); err != nil {
			return fmt.Errorf("url: server %d does not parse", i+1)
		}
	}
	return nil
}

func servers(s string) string {
	var out []string
	for _, srv := range serverURLs(s) {
		u, err := parseServer(srv)
		if err != nil || u.Hostname() == "" {
			out = append(out, "(unparseable server URL)")
			continue
		}
		port := u.Port()
		if port == "" {
			port = defaultPort(u.Scheme)
		}
		out = append(out, u.Scheme+"://"+net.JoinHostPort(u.Hostname(), port))
	}
	return strings.Join(out, ",")
}

func defaultPort(scheme string) string {
	switch scheme {
	case "ws":
		return "80"
	case "wss":
		return "443"
	}
	return strconv.Itoa(natsgo.DefaultPort)
}
