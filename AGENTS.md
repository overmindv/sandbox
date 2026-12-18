# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this service is

`sandbox-worker` is a Go 1.26 service that consumes code-execution requests from Kafka, runs untrusted
Python/Go code through an isolated executor (go-judge), and publishes results back to Kafka. Kafka is the
queue; Postgres is the audit/idempotency store; object storage holds hidden test suites and large
artifacts. Detailed contracts live in `docs/` — treat those files as authoritative over this summary.

## Commands

```bash
go build ./...                                   # compile
make test                                        # go test -race ./...
go test -race ./internal/kafka -run TestName -v  # single test/package

# Component tests (real Postgres, build tag `component`, dedicated DB only)
make ctest COMPONENT_TEST_DSN='postgres://...'

# Wire-contract validation (CI runs this first)
python3 -m pip install -r scripts/requirements-contract.txt
python3 scripts/check_execution_contract.py [--peer ../tasks]

# Run the worker locally (fake executor, in-memory store)
go run ./cmd/sandbox-worker -config configs/local.yaml

# Benchmarks (worker-side adapters/parsers)
make perf-bench
```

Local stack (`docker-compose.yml`, scripts are PowerShell): `make dev-up`, `make dev-up-ui`,
`make dev-up-observability`, `make dev-up-object-storage`, `make e2e`, `make e2e-go`,
`make dev-down`. Kafka mTLS/SCRAM verification: `sh scripts/kafka-security-test.sh`.
There is no lint target or golangci config in this repository; CI is defined in `.github/workflows/ci.yml`.

Test gates: `//go:build component` (Postgres, `COMPONENT_TEST_DSN`), `//go:build integration`
(Kafka/TLS, `SANDBOX_TEST_*` env), live go-judge tests (`SANDBOX_GOJUDGE_INTEGRATION=1`,
`SANDBOX_GOJUDGE_BASE_URL`). Default `go test ./...` must not require external services.

## Architecture

### Message flow

`cmd/sandbox-worker` → `app.Worker` → `kafka.Processor.ProcessOnce` (one message at a time, the pending
message is retained until commit) → `requestPipeline.HandleRunRequest`:

1. `store.ReserveAttempt` — idempotency/fencing keyed by `attempt_id`; duplicates replay the stored
   terminal result or return `attempt_in_progress`.
2. `testsources.Resolve` — inline tests or an object-storage suite referenced by `suite_id`/version/checksum.
3. `security.Guard.ValidateRunRequest` — path, size, archive and limit guards.
4. `languages.Registry.BuildCommand` — resolves `configs/languages.yaml` and delegates to a language adapter.
5. `scheduler.Dispatcher.DispatchAndWait` — bounded queue + per-language slot pool around the executor.
6. `store.CompleteAttempt` → append outbox event → publish `RunResult` → **only then commit the Kafka offset**.

`internal/app/pipeline.go` wires all dependencies (`WorkerDeps` allows test injection). The Kafka loop is
synchronous per process: scale with replicas/partitions, not with `scheduler.max_in_flight` alone.

### Packages

- `internal/kafka` — consumer/producer wrapper, processor, retry headers/backoff, DLQ, topic/header constants.
- `internal/contracts` — `RunRequest`/`RunResult` wire types, validation, redaction.
- `internal/execution` — `Executor` interface (`Execute`, `Healthy`), result normalization; `gojudge/` (REST),
  `fake/` (deterministic local executor), `isolate/`.
- `internal/languages` — manifest-driven registry plus `python/` and `go/` adapters. JavaScript and C++ are
  listed but disabled. Adapters only build argv arrays; they never execute code or use a shell.
- `internal/scheduler` — dispatcher, queue policy, admission control, slot pool.
- `internal/storage` — `RunStore` interface with `memory` and `postgres` implementations, outbox/fencing.
- `internal/security`, `internal/artifacts`, `internal/testsources`, `internal/objectstore` — boundary guards,
  stdout/stderr artifact offload, test-suite resolution, S3/filesystem providers.
- `internal/observability` — slog logging, Prometheus metrics, span-shaped tracing, audit events.

### Wire contracts and compatibility

Schemas are in `api/schemas/*.json`; shared fixtures and checksums in `tests/fixtures/execution-contract`;
Go-side fixtures are asserted by `TestSharedExecutionFixtures`. Topic names carry a version suffix
(`code-execution.*.v1`), the Kafka message key must equal `submission_id`, and `attempt_id` is the
idempotency anchor. Adding an optional top-level field is still breaking for the strict Go decoder — prefer
the existing scalar `metadata`, otherwise introduce a new topic/schema major version.

Two execution shapes exist: the trusted stdin/stdout path (`execution.mode=execution` with `inputs` or a
private `suite`) and the legacy pytest/go-test harness, which is opt-in via
`SANDBOX_FEATURE_LEGACY_HARNESS` and forbidden in production. Grading (expected outputs/checker) belongs
to Tasks, not this service; exit code 0 means only that the process finished.

### Delivery semantics and fencing

At-least-once transport, exactly-once business result. Result is persisted before publication, publication
before offset commit; commit-before-publish is rejected. Terminal results are immutable; duplicate delivery
replays the stored result. In production (Postgres) a session advisory lock on `attempt_id` fences concurrent
workers; a lost owner converts a running attempt to `internal_error/execution_interrupted` and the same
attempt is never re-executed. Retryable infrastructure failures go through `code-execution.retry.v1` with
`x-retry-*` headers; exhausted or unsafe messages go to the DLQ (metadata only — no raw payload replay).

### Configuration

Precedence: environment variables > YAML selected by `SANDBOX_CONFIG_FILE` > built-in defaults.
Profiles: `configs/local.yaml` (fake executor, memory store), `configs/dev.yaml`, `configs/prod.yaml`.
`configs/languages.yaml` is the language registry, `configs/limits.yaml` holds hard/security limits, and
`configs/gojudge-mount.yaml` the copy-in/copy-out policy. The selected executor also requires its feature
flag (`feature_flags.gojudge_executor` for `executor.type: gojudge`). Security-sensitive request limits are
clamped to `configs/limits.yaml`. Env mapping is documented in `docs/configuration.md`.

### Operational surface

`/healthz`, `/readyz`, Prometheus `/metrics`; JSON logs with `trace_id`; metrics and alert/dashboard drafts
are described in `docs/operations.md`. Kubernetes manifests live in `deployments/k8s` (manifests are tested
for no hostPath/Docker socket), with a separate no-egress NetworkPolicy for the go-judge runtime.

## Working rules that matter here

- Never weaken the commit-after-publish ordering, attempt fencing, or path/archive guards.
- Do not log secrets, raw hidden tests, expected outputs, or private diagnostics; respect
  `diagnostics_visibility` and the redaction step in `completeAndPublish`.
- Hidden suites and artifacts use different S3 principals; suite readers get `GetObject` only on the suite
  prefix, artifact writers only `PutObject` on the artifact prefix.
- Update `docs/` and the JSON schemas/fixtures together with any contract change; migrations are append-only
  (`migrations/001_init_runs.sql`).
- Do not change the Go version or dependencies without approval.
