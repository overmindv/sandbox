//go:build component

package testutil

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPostgresFixtureGuardBeforeDial(t *testing.T) {
	if os.Getenv("SANDBOX_FIXTURE_GUARD_CHILD") == "1" {
		Postgres(t)
		t.Fatal("unsafe fixture was created")
	}
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("start fixture guard canary failed")
	}
	var connections atomic.Int32
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			connections.Add(1)
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-stopped
	})
	executable, err := os.Executable()
	if err != nil {
		t.Fatal("locate fixture guard test binary failed")
	}
	sentinel := t.Name()
	base := "postgres://" + url.UserPassword("fixture", sentinel).String() + "@" + listener.Addr().String()
	for _, dsn := range []string{
		"",
		base + "/sandbox?sslmode=disable",
		base + "/sandbox_test?sslmode=disable&dbname=production",
		base + "/sandbox_test?sslmode=disable&sslmode=require",
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		cmd := exec.CommandContext(ctx, executable, "-test.run=^TestPostgresFixtureGuardBeforeDial$") //nolint:gosec // Текущий test binary и фиксированные аргументы.
		cmd.Env = []string{
			"SANDBOX_FIXTURE_GUARD_CHILD=1",
			"COMPONENT_TEST_DSN=" + dsn,
			"GOMAXPROCS=2",
		}
		for _, key := range []string{"SYSTEMROOT", "TEMP", "TMP"} {
			if value, ok := os.LookupEnv(key); ok {
				cmd.Env = append(cmd.Env, key+"="+value)
			}
		}
		output, err := cmd.CombinedOutput()
		cancel()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 ||
			!bytes.Contains(output, []byte(errPostgresDSN.Error())) || strings.Contains(string(output), sentinel+"@") {
			t.Error("fixture guard did not reject safely before setup")
		}
	}
	if connections.Load() != 0 {
		t.Error("unsafe fixture attempted a network connection")
	}
}
