#!/usr/bin/env bash
# The check's sqlint step: sqlint holds the postgres module's statements and migrations to
# postgres/sqlint.toml, with GOWORK=off, writing nothing.
# See docs/internals.md
set -eu
cd "$(dirname "$0")/../../postgres"
export GOWORK=off
echo "check: sqlint"
go tool sqlint .
