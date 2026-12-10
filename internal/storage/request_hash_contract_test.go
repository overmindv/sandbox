package storage_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/storage"
)

const (
	hashOwner   = "worker-1"
	hashOther   = "worker-2"
	hashChanged = "changed"
)

type hashStoreFactory func(*testing.T) storage.RunStore

func TestMemoryAttemptRequestHash(t *testing.T) {
	t.Parallel()
	checkAttemptRequestHash(t, func(*testing.T) storage.RunStore {
		return storage.NewMemoryRunStore()
	}, storage.AttemptReserved)
}

func checkAttemptRequestHash(t *testing.T, factory hashStoreFactory, retryState storage.AttemptReservationState) {
	t.Helper()
	for _, state := range []storage.AttemptStatus{storage.AttemptStatusRunning, storage.AttemptStatusCompleted, storage.AttemptStatusFailedInternal} {
		t.Run(string(state), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			store := factory(t)
			req := hashContractRequest()
			if _, err := store.ReserveAttempt(ctx, req, hashOwner); err != nil {
				t.Fatal("reserve contract attempt:", err)
			}
			result := validStorageRunResult(req)
			result.Tests = []contracts.TestCaseResult{{
				Name:   "fixture",
				Status: "passed",
			}}
			result.Logs.StdoutArtifact = &contracts.ArtifactReference{
				Provider: "s3",
				Key:      "fixture/stdout.txt",
				SHA256:   "0000000000000000000000000000000000000000000000000000000000000000",
			}
			switch state {
			case storage.AttemptStatusCompleted:
				if err := store.CompleteAttempt(ctx, result); err != nil {
					t.Fatal("complete contract attempt:", err)
				}
			case storage.AttemptStatusFailedInternal:
				if err := store.FailAttempt(ctx, storage.AttemptFailure{
					AttemptID:        req.AttemptID,
					SubmissionID:     req.SubmissionID,
					WorkerInstanceID: hashOwner,
					Status:           state,
					ErrorClass:       "infra",
					Reason:           "gojudge_unavailable",
					DeliveryAttempts: 2,
					FailedAt:         time.Now().UTC().Truncate(time.Microsecond),
				}); err != nil {
					t.Fatal("fail contract attempt:", err)
				}
			}
			if _, err := store.BindIdempotencyKey(ctx, "hash-contract", req.AttemptID); err != nil {
				t.Fatal("bind contract key:", err)
			}
			before := captureHashState(t, ctx, store, req)
			for _, mutation := range []struct {
				name   string
				change func(*contracts.RunRequest)
			}{
				{
					name: "code",
					change: func(r *contracts.RunRequest) {
						r.Code.Files[0].ContentB64 = base64.StdEncoding.EncodeToString([]byte("print(42)\n"))
					},
				},
				{
					name: "tests",
					change: func(r *contracts.RunRequest) {
						r.Tests.Files[0].ContentB64 = base64.StdEncoding.EncodeToString([]byte("assert False\n"))
					},
				},
				{
					name:   "limits",
					change: func(r *contracts.RunRequest) { r.Limits.CPUms++ },
				},
				{
					name:   "language id",
					change: func(r *contracts.RunRequest) { r.Language.ID = "go" },
				},
				{
					name:   "language version",
					change: func(r *contracts.RunRequest) { r.Language.Version = "3.13" },
				},
				{
					name:   "task",
					change: func(r *contracts.RunRequest) { r.TaskID = "55555555-5555-4555-8555-555555555555" },
				},
				{
					name:   "user",
					change: func(r *contracts.RunRequest) { r.UserID = "66666666-6666-4666-8666-666666666666" },
				},
				{
					name:   "submission",
					change: func(r *contracts.RunRequest) { r.SubmissionID = "77777777-7777-4777-8777-777777777777" },
				},
				{
					name:   "metadata",
					change: func(r *contracts.RunRequest) { r.Metadata["task_version_id"] = "88888888-8888-4888-8888-888888888888" },
				},
			} {
				changed := copyHashRequest(t, req)
				mutation.change(&changed)
				originalHash, hashErr := storage.RequestHash(req)
				changedHash, changedErr := storage.RequestHash(changed)
				if hashErr != nil || changedErr != nil || originalHash == changedHash {
					t.Fatal("contract mutation did not change hash:", mutation.name)
				}
				if _, err := store.ReserveAttempt(ctx, changed, hashOther); !errors.Is(err, storage.ErrAttemptConflict) {
					t.Error("changed request accepted:", mutation.name, err)
				}
				if after := captureHashState(t, ctx, store, req); !reflect.DeepEqual(before, after) {
					t.Fatal("conflict changed stored state:", mutation.name)
				}
				if changed.SubmissionID != req.SubmissionID {
					if _, found, err := store.GetRunBySubmission(ctx, changed.SubmissionID); err != nil || found {
						t.Fatal("conflict created a foreign run", err)
					}
				}
			}
			invalid := copyHashRequest(t, req)
			invalid.Metadata["invalid"] = func() {}
			if _, err := store.ReserveAttempt(ctx, invalid, hashOther); err == nil {
				t.Error("unhashable request accepted")
			}
			if after := captureHashState(t, ctx, store, req); !reflect.DeepEqual(before, after) {
				t.Fatal("hash error changed stored state")
			}
			binding, err := store.BindIdempotencyKey(ctx, "hash-contract", req.AttemptID)
			if err != nil || binding.Created || binding.AttemptID != req.AttemptID {
				t.Fatal("conflict changed the idempotency binding", err)
			}
			replay := copyHashRequest(t, req)
			replay.TraceID = "new-delivery-trace"
			replay.CreatedAt = req.CreatedAt.Add(time.Hour)
			replay.Metadata = map[string]any{"label": "fixture", "task_version_id": req.Metadata["task_version_id"]}
			reservation, err := store.ReserveAttempt(ctx, replay, hashOther)
			expected := storage.AttemptDuplicateRunning
			switch state {
			case storage.AttemptStatusCompleted:
				expected = storage.AttemptDuplicateCompleted
			case storage.AttemptStatusFailedInternal:
				expected = retryState
			}
			if err != nil || reservation.State != expected {
				t.Fatal("equivalent delivery was not preserved:", reservation.State, err)
			}
			if state == storage.AttemptStatusCompleted {
				if !reflect.DeepEqual(reservation.Result, result) {
					t.Fatal("replay did not preserve the known result")
				}
				reservation.Result.Tests[0].Name = hashChanged
				reservation.Result.Logs.StdoutArtifact.Key = hashChanged
				*reservation.Result.Resources.ExitCode = 99
				known, found, resultErr := store.GetAttemptResult(ctx, req.AttemptID)
				if resultErr != nil || !found || !reflect.DeepEqual(known, result) {
					t.Fatal("reservation result aliased stored data", resultErr)
				}
				known.Tests[0].Name = hashChanged
				*known.Resources.ExitCode = 99
				known.Logs.StdoutArtifact.Key = hashChanged
				again, _, resultErr := store.GetAttemptResult(ctx, req.AttemptID)
				if resultErr != nil || !reflect.DeepEqual(again, result) {
					t.Fatal("returned result aliased stored data", resultErr)
				}
			}
		})
	}
	t.Run("new_attempt_id", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		store := factory(t)
		req := hashContractRequest()
		if _, err := store.ReserveAttempt(ctx, req, hashOwner); err != nil {
			t.Fatal("reserve first grouped attempt:", err)
		}
		second := copyHashRequest(t, req)
		second.AttemptID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
		second.TraceID = "another-attempt-trace"
		second.CreatedAt = req.CreatedAt.Add(time.Minute)
		reservation, err := store.ReserveAttempt(ctx, second, hashOther)
		if err != nil || reservation.State != storage.AttemptReserved {
			t.Fatal("new physical attempt was not reserved:", err)
		}
		firstRecord, found, err := store.GetAttempt(ctx, req.AttemptID)
		if err != nil || !found {
			t.Fatal("first grouped attempt missing:", err)
		}
		secondRecord, found, err := store.GetAttempt(ctx, second.AttemptID)
		if err != nil || !found || firstRecord.RunID != secondRecord.RunID ||
			firstRecord.RequestHash != secondRecord.RequestHash || secondRecord.AttemptNo != 2 {
			t.Error("equivalent attempts did not share the run:", err)
		}
	})
}

type hashState struct {
	Attempt     storage.AttemptRecord
	Run         storage.RunRecord
	Files       []storage.RunFileRecord
	Tests       []storage.RunTestRecord
	TestResults []storage.AttemptTestResultRecord
	Artifacts   []storage.ArtifactRecord
	Owner       storage.WorkerInstanceRecord
	Other       storage.WorkerInstanceRecord
	OtherFound  bool
	Result      contracts.RunResult
	ResultFound bool
}

func captureHashState(t *testing.T, ctx context.Context, store storage.RunStore, req contracts.RunRequest) hashState {
	t.Helper()
	var state hashState
	var found bool
	var err error
	state.Attempt, found, err = store.GetAttempt(ctx, req.AttemptID)
	if err != nil || !found {
		t.Fatal("read contract attempt:", err)
	}
	state.Run, found, err = store.GetRunBySubmission(ctx, req.SubmissionID)
	if err != nil || !found {
		t.Fatal("read contract run:", err)
	}
	state.Files, err = store.ListRunFiles(ctx, state.Run.RunID)
	if err != nil {
		t.Fatal("read contract files:", err)
	}
	state.Tests, err = store.ListRunTests(ctx, state.Run.RunID)
	if err != nil {
		t.Fatal("read contract tests:", err)
	}
	state.TestResults, err = store.ListAttemptTestResults(ctx, req.AttemptID)
	if err != nil {
		t.Fatal("read contract test results:", err)
	}
	state.Artifacts, err = store.ListArtifacts(ctx, state.Run.RunID, req.AttemptID)
	if err != nil {
		t.Fatal("read contract artifacts:", err)
	}
	state.Owner, found, err = store.GetWorkerInstance(ctx, hashOwner)
	if err != nil || !found {
		t.Fatal("read contract worker:", err)
	}
	state.Other, state.OtherFound, err = store.GetWorkerInstance(ctx, hashOther)
	if err != nil {
		t.Fatal("read foreign worker:", err)
	}
	state.Result, state.ResultFound, err = store.GetAttemptResult(ctx, req.AttemptID)
	if err != nil {
		t.Fatal("read contract result:", err)
	}

	return state
}

func hashContractRequest() contracts.RunRequest {
	req := validStorageRunRequest()
	req.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	req.Limits = contracts.Limits{
		CPUms:          1000,
		Wallms:         3000,
		MemoryMB:       128,
		PIDs:           16,
		StdoutBytes:    65536,
		StderrBytes:    65536,
		WorkspaceBytes: 8 << 20,
	}
	req.Metadata = map[string]any{
		"task_version_id": "99999999-9999-4999-8999-999999999999",
		"label":           "fixture",
	}

	return req
}

func copyHashRequest(t *testing.T, req contracts.RunRequest) contracts.RunRequest {
	t.Helper()
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal("copy contract request:", err)
	}
	var copy contracts.RunRequest
	if err := json.Unmarshal(data, &copy); err != nil {
		t.Fatal("decode contract request:", err)
	}

	return copy
}
