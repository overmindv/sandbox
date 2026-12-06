package testutil

import (
	"errors"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

var errPostgresDSN = errors.New("COMPONENT_TEST_DSN requires an explicit PostgreSQL URL for a dedicated database ending in _test")

var testDatabase = regexp.MustCompile(`^[a-z][a-z0-9_]{0,57}_test$`)

const adminSearchPath = "pg_catalog"

func postgresConfig(dsn string) (*pgx.ConnConfig, error) {
	address, err := url.Parse(dsn)
	if err != nil || (address.Scheme != "postgres" && address.Scheme != "postgresql") ||
		address.Opaque != "" || address.Hostname() == "" || address.Fragment != "" || address.ForceQuery ||
		address.User == nil || address.User.Username() == "" || strings.ContainsAny(address.Host, ", \t\r\n") ||
		strings.HasSuffix(address.Host, ":") || !testDatabase.MatchString(strings.TrimPrefix(address.Path, "/")) {
		return nil, errPostgresDSN
	}
	params, err := url.ParseQuery(address.RawQuery)
	if err != nil {
		return nil, errPostgresDSN
	}
	for key, values := range params {
		if len(values) != 1 || values[0] == "" {
			return nil, errPostgresDSN
		}
		switch key {
		case "sslmode", "sslrootcert", "sslcert", "sslkey":
		default:
			return nil, errPostgresDSN
		}
	}
	switch params.Get("sslmode") {
	case "disable", "require", "verify-ca", "verify-full":
	default:
		return nil, errPostgresDSN
	}
	if os.Getenv("PGSERVICE") != "" || os.Getenv("PGSERVICEFILE") != "" {
		return nil, errPostgresDSN
	}
	port := address.Port()
	if port == "" {
		port = "5432"
	}
	address.Host = net.JoinHostPort(address.Hostname(), port)
	config, err := pgx.ParseConfig(address.String())
	if err != nil || config.Port == 0 {
		return nil, errPostgresDSN
	}
	config.ConnectTimeout = 5 * time.Second
	config.RuntimeParams = map[string]string{
		"search_path":                         adminSearchPath,
		"application_name":                    "sandbox_fixture_admin",
		"statement_timeout":                   "15s",
		"lock_timeout":                        "2s",
		"idle_in_transaction_session_timeout": "15s",
	}

	return config, nil
}
