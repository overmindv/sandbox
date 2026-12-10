//go:build component

package storage

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/security"
	"overmindv/sandbox/internal/testutil"
)

func BenchmarkPostgresReserveSnapshot(b *testing.B) {
	const (
		newRun    = "new_run"
		duplicate = "duplicate"
	)
	for _, count := range []int{1, 16, 32} {
		for _, state := range []string{newRun, duplicate, "new_attempt"} {
			b.Run(fmt.Sprintf("%d/%s", count, state), func(b *testing.B) {
				store, _, trace := snapshotStore(b)
				req := snapshotRequest(count)
				validateSnapshotRequest(b, req)
				if state != newRun {
					if _, err := store.ReserveAttempt(b.Context(), req, "snapshot-worker"); err != nil {
						b.Fatal(err)
					}
				}
				const maxSamples = 10000
				samples := make([]int64, min(b.N, maxSamples))
				queries := trace.queries.Load()
				txTime := trace.txTime.Load()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if state != duplicate {
						req.AttemptID = StableUUID(b.Name(), "attempt", fmt.Sprint(i))
					}
					if state == newRun {
						req.SubmissionID = StableUUID(b.Name(), "submission", fmt.Sprint(i))
					}
					start := time.Now()
					reservation, err := store.ReserveAttempt(b.Context(), req, "snapshot-worker")
					if err != nil {
						b.Fatal(err)
					}
					if state == duplicate && reservation.State != AttemptDuplicateRunning {
						b.Fatal("unexpected duplicate state:", reservation.State)
					}
					samples[i%len(samples)] = time.Since(start).Nanoseconds()
				}
				b.StopTimer()
				slices.Sort(samples)
				b.ReportMetric(float64(samples[(len(samples)-1)/2]), "p50-ns")
				b.ReportMetric(float64(samples[(len(samples)-1)*95/100]), "p95-ns")
				b.ReportMetric(float64(trace.queries.Load()-queries)/float64(b.N), "queries/op")
				b.ReportMetric(float64(trace.txTime.Load()-txTime)/float64(b.N), "tx-ns/op")
			})
		}
	}
}

type snapshotTrace struct {
	queries atomic.Int64
	txStart atomic.Pointer[time.Time]
	txTime  atomic.Int64
}

type snapshotTxEndKey struct{}

func (s *snapshotTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	s.queries.Add(1)
	if data.SQL == "begin" {
		now := time.Now()
		s.txStart.Store(&now)
	}
	if data.SQL == "commit" || data.SQL == "rollback" {
		return context.WithValue(ctx, snapshotTxEndKey{}, true)
	}

	return ctx
}

func (s *snapshotTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if ctx.Value(snapshotTxEndKey{}) == true {
		s.txTime.Add(time.Since(*s.txStart.Load()).Nanoseconds())
	}
}

func snapshotStore(t testing.TB) (*PostgresRunStore, *testutil.PostgresFixture, *snapshotTrace) {
	t.Helper()
	fixture := testutil.Postgres(t)
	conn, err := fixture.DB.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var pgConfig *pgx.ConnConfig
	err = conn.Raw(func(raw any) error {
		pgConfig = raw.(*stdlib.Conn).Conn().Config().Copy()

		return nil
	})
	_ = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	trace := &snapshotTrace{}
	pgConfig.Tracer = trace
	dsn := stdlib.RegisterConnConfig(pgConfig)
	t.Cleanup(func() { stdlib.UnregisterConnConfig(dsn) })
	store, err := NewPostgresRunStore(t.Context(), config.PostgresStore{
		DSN:                dsn,
		MaxOpenConnections: 4,
		MaxIdleConnections: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	store.now = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

	return store, fixture, trace
}

func snapshotRequest(count int) contracts.RunRequest {
	req := contracts.RunRequest{
		SchemaVersion: contracts.RunRequestSchemaVersion,
		SubmissionID:  StableUUID("snapshot", "submission"),
		AttemptID:     StableUUID("snapshot", "attempt"),
		UserID:        StableUUID("snapshot", "user"),
		TaskID:        StableUUID("snapshot", "task"),
		Language: contracts.LanguageSpec{
			ID:      "python",
			Version: "3.12",
		},
		Code: contracts.CodeSpec{
			Entrypoint: "part_00.py",
		},
		Tests: contracts.TestSpec{
			Mode:       contracts.TestModePytest,
			Source:     contracts.TestSourceInline,
			Entrypoint: "test_00.py",
		},
		Limits: contracts.Limits{
			CPUms:          1000,
			Wallms:         3000,
			MemoryMB:       128,
			PIDs:           16,
			StdoutBytes:    65536,
			StderrBytes:    65536,
			WorkspaceBytes: 8 << 20,
		},
		TraceID:   "snapshot-trace",
		CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	for i := range count {
		req.Code.Files = append(req.Code.Files, contracts.SourceFile{
			Path:       fmt.Sprintf("part_%02d.py", i),
			ContentB64: base64.StdEncoding.EncodeToString([]byte("pass\n")),
		})
		req.Tests.Files = append(req.Tests.Files, contracts.SourceFile{
			Path:       fmt.Sprintf("test_%02d.py", i),
			ContentB64: base64.StdEncoding.EncodeToString([]byte("assert True\n")),
		})
	}

	return req
}

func validateSnapshotRequest(t testing.TB, req contracts.RunRequest) {
	t.Helper()
	guard := security.NewGuard(security.DefaultPolicy())
	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := contracts.ValidateRunRequest(req); err != nil {
		t.Fatal(err)
	}
	if err := guard.ValidatePayload(payload); err != nil {
		t.Fatal(err)
	}
	if err := guard.ValidateRunRequest(req); err != nil {
		t.Fatal(err)
	}
}
