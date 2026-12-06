package app_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"testing"
	"time"

	"overmindv/sandbox/internal/app"
	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/kafka"
	"overmindv/sandbox/internal/observability"
	"overmindv/sandbox/internal/storage"
)

func TestWorkerPipelineRejectsChangedDuplicatePayload(t *testing.T) {
	t.Parallel()
	cfg := config.Default()
	cfg.FeatureFlags.LegacyHarness = true
	cfg.App.WorkerID = "hash-contract-worker"
	cfg.Server.HealthAddr = "127.0.0.1:0"
	cfg.Observability.MetricsEnabled = false
	req := validPipelineRunRequest()
	changed := validPipelineRunRequest()
	changed.Code.Files[0].ContentB64 = base64.StdEncoding.EncodeToString([]byte("print(42)\n"))
	consumer := &pipelineConsumer{}
	for i, input := range []contracts.RunRequest{req, changed} {
		payload, err := kafka.EncodeRunRequest(input)
		if err != nil {
			t.Fatal("encode hash pipeline request:", err)
		}
		consumer.messages = append(consumer.messages, kafka.Message{
			Topic:  cfg.Kafka.Topics.Requests,
			Offset: int64(i + 1),
			Key:    []byte(req.SubmissionID),
			Value:  payload,
		})
	}
	producer := &pipelineProducer{}
	executor := &countingExecutor{}
	store := storage.NewMemoryRunStore()
	worker, err := app.NewWorkerWithDeps(cfg, observability.NewLogger("error", "json", io.Discard), app.WorkerDeps{
		Consumer: consumer,
		Producer: producer,
		Executor: executor,
		RunStore: store,
	})
	if err != nil {
		t.Fatal("build hash pipeline:", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err = worker.Start(ctx); err != nil {
		t.Fatal("start hash pipeline:", err)
	}
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if shutdownErr := worker.Shutdown(shutdown); shutdownErr != nil {
			t.Error("stop hash pipeline:", shutdownErr)
		}
	})
	if err = worker.ProcessOnce(ctx); err != nil {
		t.Fatal("process original request:", err)
	}
	before, found, err := store.GetAttemptResult(ctx, req.AttemptID)
	if err != nil || !found {
		t.Fatal("original result missing:", err)
	}
	if err = worker.ProcessOnce(ctx); err != nil {
		t.Fatal("handle conflicting duplicate:", err)
	}
	messages := producer.Messages()
	if executor.Calls() != 1 || len(consumer.committed) != 2 || len(messages) != 2 {
		t.Fatal("conflicting duplicate executed or was not handled once")
	}
	if messages[0].Topic != cfg.Kafka.Topics.Results || messages[1].Topic != cfg.Kafka.Topics.DeadLetter {
		t.Fatal("conflicting duplicate was published as a result")
	}
	var dead contracts.RunDeadLetter
	if err = json.Unmarshal(messages[1].Value, &dead); err != nil || dead.Reason != "attempt_conflict" {
		t.Fatal("conflicting duplicate lost its reason:", err)
	}
	after, found, err := store.GetAttemptResult(ctx, req.AttemptID)
	if err != nil || !found || after.Status != before.Status || !after.CreatedAt.Equal(before.CreatedAt) {
		t.Error("conflicting duplicate changed the known result", err)
	}
}
