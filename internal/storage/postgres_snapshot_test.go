//go:build component

package storage

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"overmindv/sandbox/internal/contracts"
)

func TestPostgresSnapshotRoundTrip(t *testing.T) {
	t.Parallel()
	for _, count := range []int{1, 16, 32} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()
			store, _, trace := snapshotStore(t)
			req := snapshotRequest(count)
			req.AttemptID = StableUUID(t.Name(), rand.Text())
			validateSnapshotRequest(t, req)
			ctx, release, err := store.AcquireAttempt(t.Context(), req.AttemptID)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			before := trace.queries.Load()
			reservation, err := store.ReserveAttempt(ctx, req, "snapshot-worker")
			if err != nil || reservation.State != AttemptReserved {
				t.Fatal("reserve:", reservation.State, err)
			}
			if calls := trace.queries.Load() - before; calls != 9 {
				t.Error("reservation queries:", calls, "want 9")
			}
			snapshot, err := BuildRunSnapshot(req, store.now())
			if err != nil {
				t.Fatal(err)
			}
			checkSnapshotRecords(t, store, snapshot)
			reservation, err = store.ReserveAttempt(ctx, req, "snapshot-worker")
			if err != nil || reservation.State != AttemptDuplicateRunning {
				t.Fatal("duplicate:", reservation.State, err)
			}
			checkSnapshotRecords(t, store, snapshot)
		})
	}
}

func TestPostgresSnapshotBatches(t *testing.T) {
	t.Parallel()
	for _, count := range []int{0, 1, 16, 64, 65, 128, 129, 257} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()
			store, _, trace := snapshotStore(t)
			snapshot, err := BuildRunSnapshot(snapshotRequest(count), store.now())
			if err != nil {
				t.Fatal(err)
			}
			if count > 0 {
				snapshot.Files[0].ObjectKey = "objects/'); SELECT 'quoted'"
				snapshot.Tests[0].TestRefID = "suite-'quoted'"
				snapshot.Tests[0].Name = "test-'quoted'"
				snapshot.Tests[0].TestJSON = json.RawMessage(`{"text":"a'\\b","nested":[true,null,123]}`)
			}
			tx, err := store.db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer rollback(tx)
			if err := upsertRunTx(t.Context(), tx, snapshot.Run); err != nil {
				t.Fatal(err)
			}
			before := trace.queries.Load()
			if err := insertRunFilesTx(t.Context(), tx, snapshot.Files); err != nil {
				t.Fatal(err)
			}
			if err := insertRunTestsTx(t.Context(), tx, snapshot.Tests); err != nil {
				t.Fatal(err)
			}
			wantCalls := (len(snapshot.Files)+127)/128 + (len(snapshot.Tests)+127)/128
			if calls := trace.queries.Load() - before; calls != int64(wantCalls) {
				t.Error("snapshot queries:", calls, "want", wantCalls)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			checkSnapshotRecords(t, store, snapshot)
		})
	}
}

func TestPostgresSnapshotRollback(t *testing.T) {
	t.Parallel()
	const fileTrigger = `CREATE FUNCTION reject_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN IF NEW.path = 'test_00.py' THEN RAISE EXCEPTION 'fixture failure'; END IF;
			RETURN NEW; END $$;
			CREATE TRIGGER reject_snapshot BEFORE INSERT ON run_files FOR EACH ROW EXECUTE FUNCTION reject_snapshot()`
	for _, tc := range []struct {
		name    string
		count   int
		trigger string
	}{
		{
			name:    "file",
			count:   32,
			trigger: fileTrigger,
		},
		{
			name:    "later_chunk",
			count:   129,
			trigger: fileTrigger,
		},
		{
			name:  "test",
			count: 32,
			trigger: `CREATE FUNCTION reject_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN IF NEW.order_index = 1 THEN RAISE EXCEPTION 'fixture failure'; END IF;
			RETURN NEW; END $$;
			CREATE TRIGGER reject_snapshot BEFORE INSERT ON run_tests FOR EACH ROW EXECUTE FUNCTION reject_snapshot()`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, fixture, _ := snapshotStore(t)
			if _, err := fixture.DB.ExecContext(t.Context(), tc.trigger); err != nil {
				t.Fatal(err)
			}
			if _, err := store.ReserveAttempt(t.Context(), snapshotRequest(tc.count), "rollback-worker"); err == nil {
				t.Fatal("failure trigger did not reject reservation")
			}
			checkEmptySnapshot(t, store)
		})
	}
}

func TestPostgresSnapshotCancellation(t *testing.T) {
	t.Parallel()
	store, fixture, _ := snapshotStore(t)
	lock, err := fixture.DB.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(lock)
	if _, err := lock.ExecContext(t.Context(), "LOCK TABLE run_tests IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := store.ReserveAttempt(ctx, snapshotRequest(32), "cancel-worker")
		done <- err
	}()
	settled := false
	t.Cleanup(func() {
		cancel()
		if !settled {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("reservation did not stop")
			}
		}
	})
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		var blocked bool
		err := fixture.DB.QueryRowContext(t.Context(), `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity WHERE application_name = current_schema()
			AND wait_event_type = 'Lock' AND query LIKE '%INSERT INTO run_tests%')`).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("reservation did not reach blocked test insert")
		case <-tick.C:
		}
	}
	cancel()
	select {
	case err := <-done:
		settled = true
		if !errors.Is(err, context.Canceled) {
			t.Error("cancellation:", err)
		}
	case <-deadline.C:
		t.Fatal("reservation ignored cancellation")
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	checkEmptySnapshot(t, store)
}

func TestPostgresSnapshotOtherSources(t *testing.T) {
	t.Parallel()
	for _, execution := range []bool{false, true} {
		t.Run(fmt.Sprint(execution), func(t *testing.T) {
			t.Parallel()
			store, _, _ := snapshotStore(t)
			req := snapshotRequest(1)
			if execution {
				req.Tests = contracts.TestSpec{}
				req.Execution = &contracts.ExecutionSpec{
					Mode:   contracts.ExecutionMode,
					Inputs: []string{"x"},
				}
			} else {
				req.Tests = contracts.TestSpec{
					Source:         contracts.TestSourceObjectStorage,
					Mode:           contracts.TestModePytest,
					SuiteID:        "suite",
					Version:        "1",
					ChecksumSHA256: strings.Repeat("a", 64),
				}
			}
			validateSnapshotRequest(t, req)
			if _, err := store.ReserveAttempt(t.Context(), req, "snapshot-worker"); err != nil {
				t.Fatal(err)
			}
			snapshot, err := BuildRunSnapshot(req, store.now())
			if err != nil {
				t.Fatal(err)
			}
			checkSnapshotRecords(t, store, snapshot)
		})
	}
}

func checkSnapshotRecords(t *testing.T, store *PostgresRunStore, snapshot RunSnapshot) {
	t.Helper()
	files, err := store.ListRunFiles(t.Context(), snapshot.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for i := range files {
		files[i].CreatedAt = files[i].CreatedAt.UTC()
	}
	wantFiles := slices.Clone(snapshot.Files)
	slices.SortFunc(wantFiles, func(a, b RunFileRecord) int {
		if a.Kind != b.Kind {
			return strings.Compare(string(a.Kind), string(b.Kind))
		}

		return strings.Compare(a.Path, b.Path)
	})
	if len(files) != len(wantFiles) || (len(files) > 0 && !reflect.DeepEqual(files, wantFiles)) {
		t.Error("file records differ")
	}
	tests, err := store.ListRunTests(t.Context(), snapshot.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(tests) != len(snapshot.Tests) {
		t.Fatal("test count:", len(tests), "want", len(snapshot.Tests))
	}
	for i, test := range tests {
		want := snapshot.Tests[i]
		test.CreatedAt = test.CreatedAt.UTC()
		var gotJSON, wantJSON any
		if err := json.Unmarshal(test.TestJSON, &gotJSON); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(want.TestJSON, &wantJSON); err != nil {
			t.Fatal(err)
		}
		test.TestJSON, want.TestJSON = nil, nil
		if !reflect.DeepEqual(test, want) || !reflect.DeepEqual(gotJSON, wantJSON) {
			t.Error("test record differs at", i)

			break
		}
	}
}

func checkEmptySnapshot(t *testing.T, store *PostgresRunStore) {
	t.Helper()
	var rows int
	err := store.db.QueryRowContext(t.Context(), `SELECT
		(SELECT count(*) FROM worker_instances) + (SELECT count(*) FROM runs) +
		(SELECT count(*) FROM attempts) + (SELECT count(*) FROM run_files) + (SELECT count(*) FROM run_tests)`).Scan(&rows)
	if err != nil || rows != 0 {
		t.Error("partial reservation survived:", rows, err)
	}
}
