//go:build component

package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/testutil"
)

func TestPostgresAttemptFence(t *testing.T) {
	fixture := testutil.Postgres(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	a, err := NewPostgresRunStore(ctx, config.PostgresStore{
		DSN:                fixture.DSN,
		MaxOpenConnections: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := NewPostgresRunStore(ctx, config.PostgresStore{
		DSN:                fixture.DSN,
		MaxOpenConnections: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	req := contracts.RunRequest{
		SubmissionID: StableUUID(t.Name(), time.Now().String()),
		AttemptID:    StableUUID(t.Name(), time.Now().String(), "attempt"),
		UserID:       StableUUID("user"),
		TaskID:       StableUUID("task"),
		Language: contracts.LanguageSpec{
			ID:      "python",
			Version: "3.12",
		},
		Execution: &contracts.ExecutionSpec{
			Mode:   "execution",
			Inputs: []string{"x"},
		},
		CreatedAt: time.Now(),
	}
	owned, release, err := a.AcquireAttempt(ctx, req.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, _, err = b.AcquireAttempt(ctx, req.AttemptID); !errors.Is(err, ErrAttemptInProgress) {
		t.Fatal("concurrent claim:", err)
	}
	if _, _, err = b.AcquireAttempt(ctx, strings.ToUpper(req.AttemptID)); !errors.Is(err, ErrAttemptInProgress) {
		t.Fatal("case bypassed fence:", err)
	}
	r, err := a.ReserveAttempt(owned, req, "worker-a")
	if err != nil || r.State != AttemptReserved {
		t.Fatal("reserve:", r, err)
	}
	if err = fixture.Terminate(ctx, owned.Value(attemptConnectionKey{}).(attemptConnection).conn); err != nil {
		t.Fatal(err)
	}
	recovered, releaseB, err := b.AcquireAttempt(ctx, req.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseB()
	r, err = b.ReserveAttempt(recovered, req, "worker-b")
	if err != nil || r.State != AttemptDuplicateRunning {
		t.Fatal("orphan:", r, err)
	}
	terminal := contracts.RunResult{
		SchemaVersion: contracts.RunResultSchemaVersion,
		SubmissionID:  req.SubmissionID,
		AttemptID:     req.AttemptID,
		Status:        contracts.StatusInternalError,
		WorkerID:      "worker-b",
		CreatedAt:     time.Now(),
	}
	if err = b.CompleteAttempt(recovered, terminal); err != nil {
		t.Fatal(err)
	}
	if err = a.CompleteAttempt(owned, terminal); err == nil {
		t.Fatal("old owner wrote after losing connection")
	}
	terminal.Status = contracts.StatusOK
	if err = b.CompleteAttempt(recovered, terminal); !errors.Is(err, ErrAttemptConflict) {
		t.Fatal("terminal overwritten:", err)
	}
	r, err = b.ReserveAttempt(recovered, req, "worker-b")
	if err != nil || r.State != AttemptDuplicateCompleted || r.Result.Status != contracts.StatusInternalError {
		t.Fatal("replay:", r, err)
	}
	req.Execution.Inputs = []string{"changed"}
	if _, err = b.ReserveAttempt(recovered, req, "worker-b"); !errors.Is(err, ErrAttemptConflict) {
		t.Fatal("changed request accepted:", err)
	}
}
