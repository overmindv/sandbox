//go:build component

package testutil

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestPostgresFixturesAreIsolated(t *testing.T) {
	t.Parallel()
	control := Postgres(t)
	writeCanary(t, control.DB, "control")
	var schemas [2]string
	ready := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	t.Run("parallel", func(t *testing.T) {
		for i := range 2 {
			t.Run(string(rune('a'+i)), func(t *testing.T) {
				t.Parallel()
				signaled := false
				defer func() {
					if !signaled {
						close(ready[i])
					}
				}()
				fixture := Postgres(t)
				schemas[i] = fixture.schema
				writeCanary(t, fixture.DB, fixture.schema)
				close(ready[i])
				signaled = true
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				select {
				case <-ready[1-i]:
				case <-ctx.Done():
					t.Fatal("parallel fixture did not become ready")
				}
				// Оба fixture остаются живы во время проверки независимых подключений.
				first, err := sql.Open("pgx", fixture.DSN)
				if err != nil {
					t.Fatal("open registered fixture config failed")
				}
				defer func() {
					if closeErr := first.Close(); closeErr != nil {
						t.Error("close fixture connection failed")
					}
				}()
				second, err := sql.Open("pgx", fixture.DSN)
				if err != nil {
					t.Fatal("open second fixture connection failed")
				}
				defer func() {
					if closeErr := second.Close(); closeErr != nil {
						t.Error("close second fixture connection failed")
					}
				}()
				checkCanary(t, first, fixture.schema)
				checkCanary(t, second, fixture.schema)
			})
		}
	})
	if schemas[0] == "" || schemas[0] == schemas[1] {
		t.Error("parallel fixtures shared a schema")
	}
	checkCanary(t, control.DB, "control")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var remaining int
	if err := control.admin.QueryRowContext(ctx, `SELECT count(*) FROM pg_namespace WHERE nspname IN ($1, $2)`, schemas[0], schemas[1]).Scan(&remaining); err != nil || remaining != 0 {
		t.Error("parallel fixture schemas were not cleaned up", err)
	}
}

func TestPostgresFixtureCloseIsScoped(t *testing.T) {
	t.Parallel()
	control := Postgres(t)
	writeCanary(t, control.DB, "control")
	fixture := Postgres(t)
	writeCanary(t, fixture.DB, "temporary")
	if err := fixture.Close(); err != nil {
		t.Error(err)
	}
	if err := fixture.Close(); err != nil {
		t.Error("repeat cleanup failed", err)
	}
	checkCanary(t, control.DB, "control")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var exists bool
	if err := control.admin.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, fixture.schema).Scan(&exists); err != nil || exists {
		t.Error("closed fixture schema remained", err)
	}
}

func TestPostgresTerminateOwnedSession(t *testing.T) {
	t.Parallel()
	owned := Postgres(t)
	other := Postgres(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	foreign, err := other.DB.Conn(ctx)
	if err != nil {
		t.Fatal("open foreign fixture connection failed")
	}
	defer func() {
		if closeErr := foreign.Close(); closeErr != nil {
			t.Error("close foreign fixture connection failed")
		}
	}()
	if err = owned.Terminate(ctx, foreign); !errors.Is(err, errFixtureSession) {
		t.Error("foreign fixture connection was not rejected")
	}
	var one int
	if err = foreign.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Error("foreign fixture connection was affected", err)
	}
	conn, err := owned.DB.Conn(ctx)
	if err != nil {
		t.Fatal("open owned fixture connection failed")
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, sql.ErrConnDone) {
			t.Error("close terminated fixture connection failed")
		}
	}()
	if err := owned.Terminate(ctx, conn); err != nil {
		t.Error("owned fixture connection was not terminated", err)
	}
	if err := conn.QueryRowContext(ctx, "SELECT 1").Scan(&one); err == nil {
		t.Error("terminated fixture connection remained usable")
	}
	if err := owned.DB.PingContext(ctx); err != nil {
		t.Error("fixture pool could not reconnect", err)
	}
}

func writeCanary(t *testing.T, db *sql.DB, label string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "CREATE TABLE fixture_canary (id integer PRIMARY KEY, label text NOT NULL)"); err != nil {
		t.Fatal("create fixture canary failed")
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO fixture_canary VALUES (1, $1)", label); err != nil {
		t.Fatal("write fixture canary failed")
	}
}

func checkCanary(t *testing.T, db *sql.DB, expected string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var actual string
	if err := db.QueryRowContext(ctx, "SELECT label FROM fixture_canary WHERE id = 1").Scan(&actual); err != nil || actual != expected {
		t.Error("fixture canary was not isolated", err)
	}
}
