package testutil

import (
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestPostgresConfig(t *testing.T) {
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGSERVICEFILE", "")
	for _, dsn := range []string{
		"postgres://fixture@localhost/sandbox_test?sslmode=disable",
		"postgresql://fixture@127.0.0.1:5433/sandbox_test?sslmode=disable",
		"postgres://fixture@[::1]:5432/sandbox_test?sslmode=disable",
		"postgres://fixture@localhost/" + strings.Repeat("a", 58) + "_test?sslmode=disable",
	} {
		config, err := postgresConfig(dsn)
		if err != nil {
			t.Error("valid test URL rejected")

			continue
		}
		if !strings.HasSuffix(config.Database, "_test") || config.ConnectTimeout != 5*time.Second ||
			config.RuntimeParams["search_path"] != adminSearchPath || config.RuntimeParams["statement_timeout"] != "15s" ||
			config.RuntimeParams["lock_timeout"] != "2s" {
			t.Error("fixture config was not constrained")
		}
	}
}

//nolint:paralleltest // t.Setenv в родителе несовместим с параллельными subtests.
func TestPostgresConfigRejectsUnsafeDSN(t *testing.T) {
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGSERVICEFILE", "")
	sentinel := t.Name()
	valid := "postgres://" + url.UserPassword("fixture", sentinel).String() + "@localhost/sandbox_test?sslmode=disable"
	for _, example := range []struct {
		name string
		dsn  string
	}{
		{
			name: "empty",
		},
		{
			name: "whitespace",
			dsn:  " ",
		},
		{
			name: "keyword",
			dsn:  "host=localhost dbname=sandbox_test",
		},
		{
			name: "registered config",
			dsn:  "registeredConnConfig0",
		},
		{
			name: "wrong scheme",
			dsn:  strings.Replace(valid, "postgres:", "https:", 1),
		},
		{
			name: "missing database",
			dsn:  "postgres://fixture@localhost?sslmode=disable",
		},
		{
			name: "ordinary database",
			dsn:  strings.Replace(valid, "sandbox_test", "sandbox", 1),
		},
		{
			name: "default database",
			dsn:  strings.Replace(valid, "sandbox_test", "postgres", 1),
		},
		{
			name: "uppercase database",
			dsn:  strings.Replace(valid, "sandbox_test", "Sandbox_test", 1),
		},
		{
			name: "empty prefix",
			dsn:  strings.Replace(valid, "sandbox_test", "_test", 1),
		},
		{
			name: "long database",
			dsn:  strings.Replace(valid, "sandbox_test", strings.Repeat("a", 59)+"_test", 1),
		},
		{
			name: "encoded path",
			dsn:  strings.Replace(valid, "sandbox_test", "prefix%2Fsandbox_test", 1),
		},
		{
			name: "missing host",
			dsn:  "postgres://fixture@/sandbox_test?sslmode=disable",
		},
		{
			name: "missing user",
			dsn:  "postgres://localhost/sandbox_test?sslmode=disable",
		},
		{
			name: "multiple hosts",
			dsn:  strings.Replace(valid, "localhost", "localhost,other", 1),
		},
		{
			name: "empty port",
			dsn:  strings.Replace(valid, "localhost", "localhost:", 1),
		},
		{
			name: "invalid port",
			dsn:  strings.Replace(valid, "localhost", "localhost:broken", 1),
		},
		{
			name: "zero port",
			dsn:  strings.Replace(valid, "localhost", "localhost:0", 1),
		},
		{
			name: "large port",
			dsn:  strings.Replace(valid, "localhost", "localhost:65536", 1),
		},
		{
			name: "database override",
			dsn:  valid + "&dbname=production",
		},
		{
			name: "database alias",
			dsn:  valid + "&database=production",
		},
		{
			name: "encoded override",
			dsn:  valid + "&db%6eame=production",
		},
		{
			name: "host override",
			dsn:  valid + "&host=other",
		},
		{
			name: "service override",
			dsn:  valid + "&service=production",
		},
		{
			name: "options",
			dsn:  valid + "&options=-csearch_path%3Dpublic",
		},
		{
			name: "search path",
			dsn:  valid + "&search_path=public",
		},
		{
			name: "timeout override",
			dsn:  valid + "&connect_timeout=0",
		},
		{
			name: "duplicate TLS",
			dsn:  valid + "&sslmode=require",
		},
		{
			name: "missing TLS",
			dsn:  strings.TrimSuffix(valid, "?sslmode=disable"),
		},
		{
			name: "fallback TLS",
			dsn:  strings.Replace(valid, "sslmode=disable", "sslmode=prefer", 1),
		},
		{
			name: "empty TLS",
			dsn:  strings.TrimSuffix(valid, "disable"),
		},
		{
			name: "TLS config error",
			dsn:  strings.Replace(valid, "sslmode=disable", "sslmode=verify-full", 1) + "&sslrootcert=" + url.QueryEscape(sentinel+"/missing.pem"),
		},
		{
			name: "invalid query",
			dsn:  valid + ";other=1",
		},
		{
			name: "invalid escape",
			dsn:  valid + "%zz",
		},
		{
			name: "fragment",
			dsn:  valid + "#fragment",
		},
		{
			name: "empty query",
			dsn:  strings.TrimSuffix(valid, "sslmode=disable"),
		},
	} {
		t.Run(example.name, func(t *testing.T) {
			config, err := postgresConfig(example.dsn)
			if config != nil || !errors.Is(err, errPostgresDSN) || strings.Contains(err.Error(), sentinel) {
				t.Error("unsafe DSN was accepted or error contained credentials")
			}
		})
	}
}

func TestPostgresConfigPinsExplicitTarget(t *testing.T) {
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGSERVICEFILE", "")
	t.Setenv("PGDATABASE", "production")
	t.Setenv("PGHOST", "other-host")
	t.Setenv("PGPORT", "1")
	t.Setenv("PGOPTIONS", "-csearch_path=public")
	config, err := postgresConfig("postgres://fixture@localhost/sandbox_test?sslmode=disable")
	if err != nil {
		t.Fatal("explicit test target was rejected")
	}
	if config.Database != "sandbox_test" || config.Host != "localhost" || config.Port != 5432 ||
		config.RuntimeParams["options"] != "" || config.RuntimeParams["search_path"] != adminSearchPath {
		t.Error("environment changed the fixture target")
	}
	for _, key := range []string{"PGSERVICE", "PGSERVICEFILE"} {
		t.Setenv(key, "untrusted-service")
		if config, err := postgresConfig("postgres://fixture@localhost/sandbox_test?sslmode=disable"); config != nil || !errors.Is(err, errPostgresDSN) {
			t.Error("service environment was accepted")
		}
		t.Setenv(key, "")
	}
}
