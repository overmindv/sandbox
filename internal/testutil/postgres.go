//go:build component

package testutil

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

var errFixtureSession = errors.New("PostgreSQL session does not belong to this fixture")

type PostgresFixture struct {
	DB       *sql.DB
	DSN      string
	admin    *sql.DB
	schema   string
	database string
	close    sync.Once
	closeErr error
}

func Postgres(t testing.TB) *PostgresFixture {
	t.Helper()
	config, err := postgresConfig(os.Getenv("COMPONENT_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	admin := stdlib.OpenDB(*config)
	admin.SetMaxOpenConns(2)
	admin.SetMaxIdleConns(2)
	var token [12]byte
	if _, randomErr := rand.Read(token[:]); randomErr != nil {
		_ = admin.Close()
		t.Fatal("create PostgreSQL fixture identifier failed")
	}
	schema := "sandbox_test_" + hex.EncodeToString(token[:])
	fixture := &PostgresFixture{
		admin:    admin,
		schema:   schema,
		database: config.Database,
	}
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, createErr := admin.ExecContext(ctx, "CREATE SCHEMA "+quoted); createErr != nil {
		_ = admin.Close()
		t.Fatal("create PostgreSQL test schema failed")
	}
	t.Cleanup(func() {
		if cleanupErr := fixture.Close(); cleanupErr != nil {
			t.Error(cleanupErr)
		}
	})
	config.RuntimeParams["search_path"] = quoted
	config.RuntimeParams["application_name"] = schema
	fixture.DSN = stdlib.RegisterConnConfig(config)
	fixture.DB = stdlib.OpenDB(*config)
	fixture.DB.SetMaxOpenConns(4)
	fixture.DB.SetMaxIdleConns(2)
	raw, err := os.ReadFile(filepath.Join("..", "..", "migrations", "001_init_runs.sql"))
	if err != nil {
		t.Fatal("read PostgreSQL component migration failed")
	}
	if _, err := fixture.DB.ExecContext(ctx, string(raw)); err != nil {
		t.Fatal("migrate PostgreSQL test schema failed")
	}

	return fixture
}

func (f *PostgresFixture) Close() error {
	f.close.Do(func() {
		if f.DB != nil {
			if err := f.DB.Close(); err != nil {
				f.closeErr = errors.New("close PostgreSQL fixture pool failed")
			}
		}
		if f.DSN != "" {
			stdlib.UnregisterConnConfig(f.DSN)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		quoted := pgx.Identifier{f.schema}.Sanitize()
		if _, err := f.admin.ExecContext(ctx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			f.closeErr = errors.New("clean up PostgreSQL test schema failed")
		}
		if err := f.admin.Close(); err != nil && f.closeErr == nil {
			f.closeErr = errors.New("close PostgreSQL fixture admin pool failed")
		}
	})

	return f.closeErr
}

// Terminate проверяет соединение, а не принимает PID из вызывающего теста.
func (f *PostgresFixture) Terminate(ctx context.Context, conn *sql.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var database, schema, application string
	var pid int
	err := conn.QueryRowContext(ctx, `SELECT current_database(), current_schema(),
		current_setting('application_name'), pg_backend_pid()`).Scan(&database, &schema, &application, &pid)
	if err != nil || database != f.database || schema != f.schema || application != f.schema {
		return errFixtureSession
	}
	var terminated bool
	err = f.admin.QueryRowContext(ctx, `SELECT pg_terminate_backend(pid, 5000)
		FROM pg_stat_activity
		WHERE pid = $1 AND datname = current_database() AND application_name = $2
		AND usename = current_user AND pid <> pg_backend_pid()`, pid, f.schema).Scan(&terminated)
	if err != nil || !terminated {
		return errFixtureSession
	}

	return nil
}
