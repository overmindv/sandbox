package testsources

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
)

type suiteReaderFunc func(context.Context, string, string) ([]byte, error)

func (f suiteReaderFunc) Get(ctx context.Context, bucket, key string) ([]byte, error) {
	return f(ctx, bucket, key)
}

type suiteOutcome struct {
	request contracts.RunRequest
	err     error
}

func startSuiteResolve(ctx context.Context, provider *ObjectStorageProvider, req contracts.RunRequest) <-chan suiteOutcome {
	result := make(chan suiteOutcome, 1)
	go func() {
		resolved, err := provider.Resolve(ctx, req)
		result <- suiteOutcome{
			request: resolved,
			err:     err,
		}
	}()

	return result
}

func sharedSuiteRequest(t testing.TB, suite Suite) ([]byte, contracts.RunRequest) {
	t.Helper()
	payload, err := json.Marshal(suite)
	if err != nil {
		t.Error(err)
	}
	req := validObjectStorageRunRequest()
	req.Tests.SuiteID, req.Tests.Version = suite.SuiteID, suite.Version
	req.Tests.ChecksumSHA256 = SHA256Hex(payload)

	return payload, req
}

func assertSuiteLoads(t *testing.T, provider *ObjectStorageProvider, loads, waiters int) {
	t.Helper()
	provider.loadsMu.Lock()
	defer provider.loadsMu.Unlock()
	total := 0
	for _, load := range provider.loads {
		total += load.waiters
	}
	if provider.loadCount != loads || total != waiters {
		t.Errorf("unexpected load state: loads=%d, waiters=%d", provider.loadCount, total)
	}
	if waiters == 0 && len(provider.loads) != 0 {
		t.Error("load table retains entries without waiters")
	}
}

func TestSharedSuiteColdBurst(t *testing.T) {
	for _, warm := range []bool{false, true} {
		t.Run(fmt.Sprint(warm), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				payload, req := sharedSuiteRequest(t, validSuite())
				release := make(chan struct{})
				var calls atomic.Int64
				reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
					calls.Add(1)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
						return append([]byte(nil), payload...), nil
					}
				})
				cfg := modeCacheConfig()
				if !warm {
					cfg.CacheTTLMS = 0
				}
				provider := NewObjectStorageProvider(cfg, reader)
				results := make([]<-chan suiteOutcome, 32)
				for i := range results {
					results[i] = startSuiteResolve(t.Context(), provider, req)
				}
				synctest.Wait()
				assertSuiteLoads(t, provider, 1, 32)
				if calls.Load() != 1 {
					t.Errorf("expected one cold Get, got %d", calls.Load())
				}
				close(release)
				for _, result := range results {
					out := <-result
					if out.err != nil || len(out.request.Tests.Files) != 1 || out.request.Tests.Files[0].Path != validSuite().Files[0].Path {
						t.Errorf("resolve cold suite: %v", out.err)

						continue
					}
					out.request.Tests.Files[0].Path = "changed.py"
				}
				synctest.Wait()
				assertSuiteLoads(t, provider, 0, 0)
			})
		})
	}
}

func TestSharedSuiteIndependentCancellation(t *testing.T) {
	for _, cancelFirst := range []bool{true, false} {
		t.Run(fmt.Sprint(cancelFirst), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				payload, req := sharedSuiteRequest(t, validSuite())
				release := make(chan struct{})
				contexts := make(chan context.Context, 1)
				reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
					contexts <- ctx
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
						return payload, nil
					}
				})
				provider := NewObjectStorageProvider(modeCacheConfig(), reader)
				firstCtx, cancelA := context.WithCancel(t.Context())
				defer cancelA()
				secondCtx, cancelB := context.WithCancel(t.Context())
				defer cancelB()
				first := startSuiteResolve(firstCtx, provider, req)
				synctest.Wait()
				loadCtx := <-contexts
				second := startSuiteResolve(secondCtx, provider, req)
				synctest.Wait()
				assertSuiteLoads(t, provider, 1, 2)
				canceled, remaining := first, second
				if cancelFirst {
					cancelA()
				} else {
					cancelB()
					canceled, remaining = second, first
				}
				if out := <-canceled; !errors.Is(out.err, context.Canceled) {
					t.Errorf("canceled waiter: %v", out.err)
				}
				if loadCtx.Err() != nil {
					t.Error("one waiter canceled the shared load")
				}
				close(release)
				if out := <-remaining; out.err != nil {
					t.Errorf("remaining waiter: %v", out.err)
				}
				synctest.Wait()
				assertSuiteLoads(t, provider, 0, 0)
			})
		})
	}
}

func TestSharedSuiteAllCanceledRetainsSlotUntilReaderStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		payload, req := sharedSuiteRequest(t, validSuite())
		finish := make(chan struct{})
		var calls atomic.Int64
		reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done()
				<-finish

				return nil, ctx.Err()
			}

			return payload, nil
		})
		cfg := modeCacheConfig()
		cfg.MaxConcurrentFetches = 1
		provider := NewObjectStorageProvider(cfg, reader)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := startSuiteResolve(ctx, provider, req)
		second := startSuiteResolve(ctx, provider, req)
		synctest.Wait()
		assertSuiteLoads(t, provider, 1, 2)
		cancel()
		for _, result := range []<-chan suiteOutcome{first, second} {
			if out := <-result; !errors.Is(out.err, context.Canceled) {
				t.Errorf("all-canceled waiter: %v", out.err)
			}
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 1, 0)
		next := startSuiteResolve(t.Context(), provider, req)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Error("replacement Get started before the old reader stopped")
		}
		close(finish)
		if out := <-next; out.err != nil {
			t.Errorf("resolve after canceled load: %v", out.err)
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 0, 0)
		if calls.Load() != 2 {
			t.Errorf("expected a fresh Get, got %d", calls.Load())
		}
	})
}

func TestSharedSuiteValidatesEveryWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		payload, req := sharedSuiteRequest(t, validSuite())
		release := make(chan struct{})
		var calls atomic.Int64
		reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
			calls.Add(1)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return payload, nil
			}
		})
		provider := NewObjectStorageProvider(modeCacheConfig(), reader)
		requests := []contracts.RunRequest{req, req, req, req, req}
		requests[0].Tests.Mode = contracts.TestModeGoTest
		requests[1].Tests.SuiteID = " " + req.Tests.SuiteID + " "
		requests[2].Tests.Version = " " + req.Tests.Version + " "
		requests[3].Tests.ChecksumSHA256 = strings.Repeat("a", 64)
		reasons := []string{"test_suite_mode_mismatch", "test_suite_id_mismatch", "test_suite_version_mismatch", "test_suite_checksum_mismatch", ""}
		results := make([]<-chan suiteOutcome, len(requests))
		for i, request := range requests {
			results[i] = startSuiteResolve(t.Context(), provider, request)
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 2, 5)
		if calls.Load() != 2 {
			t.Errorf("different checksums shared a load: %d Get", calls.Load())
		}
		close(release)
		for i, result := range results {
			out := <-result
			if reasons[i] != "" {
				checkModeSourceError(t, out.request, out.err, reasons[i])
			} else if out.err != nil {
				t.Errorf("valid shared waiter: %v", out.err)
			}
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 0, 0)
	})
}

func TestSharedSuiteFetchTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, req := sharedSuiteRequest(t, validSuite())
		reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
			<-ctx.Done()

			return nil, ctx.Err()
		})
		cfg := modeCacheConfig()
		cfg.RequestTimeoutMS = 50
		provider := NewObjectStorageProvider(cfg, reader)
		result := startSuiteResolve(t.Context(), provider, req)
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		out := <-result
		var sourceErr SourceError
		if !errors.As(out.err, &sourceErr) || !sourceErr.Retryable || !errors.Is(out.err, context.DeadlineExceeded) {
			t.Errorf("shared fetch deadline: %v", out.err)
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 0, 0)
	})
}

func TestSharedSuiteBoundedParallelism(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		payloads := make(map[string][]byte)
		requests := make([]contracts.RunRequest, 4)
		for i := range requests {
			suite := validSuite()
			suite.Version = fmt.Sprintf("v%d", i+1)
			payload, req := sharedSuiteRequest(t, suite)
			key, err := SuiteKey("sandbox-tests", suite.SuiteID, suite.Version)
			if err != nil {
				t.Error(err)

				return
			}
			payloads[key], requests[i] = payload, req
		}
		release := make(chan struct{})
		var calls, active, peak atomic.Int64
		reader := suiteReaderFunc(func(ctx context.Context, _, key string) ([]byte, error) {
			calls.Add(1)
			current := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); current > old && !peak.CompareAndSwap(old, current); old = peak.Load() {
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return payloads[key], nil
			}
		})
		cfg := modeCacheConfig()
		cfg.MaxConcurrentFetches = 2
		provider := NewObjectStorageProvider(cfg, reader)
		first := startSuiteResolve(t.Context(), provider, requests[0])
		second := startSuiteResolve(t.Context(), provider, requests[1])
		synctest.Wait()
		assertSuiteLoads(t, provider, 2, 2)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		canceled := startSuiteResolve(ctx, provider, requests[2])
		queued := startSuiteResolve(t.Context(), provider, requests[3])
		synctest.Wait()
		if calls.Load() != 2 || active.Load() != 2 {
			t.Error("distinct references did not use independent bounded slots")
		}
		cancel()
		if out := <-canceled; !errors.Is(out.err, context.Canceled) {
			t.Errorf("queued cancellation: %v", out.err)
		}
		close(release)
		for _, result := range []<-chan suiteOutcome{first, second, queued} {
			if out := <-result; out.err != nil {
				t.Errorf("bounded resolve: %v", out.err)
			}
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 0, 0)
		if calls.Load() != 3 || peak.Load() > 2 {
			t.Errorf("unbounded or canceled fetch: calls=%d, peak=%d", calls.Load(), peak.Load())
		}
	})
}

func TestSharedSuiteLatePayloadIsRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		payload, req := sharedSuiteRequest(t, validSuite())
		reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
			<-ctx.Done()

			return payload, nil
		})
		cfg := modeCacheConfig()
		cfg.RequestTimeoutMS = 50
		provider := NewObjectStorageProvider(cfg, reader)
		result := startSuiteResolve(t.Context(), provider, req)
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		out := <-result
		var sourceErr SourceError
		if !errors.As(out.err, &sourceErr) || !sourceErr.Retryable || !errors.Is(out.err, context.DeadlineExceeded) {
			t.Errorf("late payload accepted after fetch deadline: %v", out.err)
		}
		if out.request.SubmissionID != "" || provider.CacheStats().Items != 0 {
			t.Error("late payload reached execution or cache")
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 0, 0)
	})
}

func TestSharedSuiteFailureIsNotCached(t *testing.T) {
	for _, failure := range []string{"fetch", "checksum", "decode"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				payload, req := sharedSuiteRequest(t, validSuite())
				release := make(chan struct{})
				var calls atomic.Int64
				reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
					if calls.Add(1) == 1 {
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						case <-release:
						}
						switch failure {
						case "fetch":
							return nil, errors.New("storage unavailable")
						case "checksum":
							return []byte("wrong bytes"), nil
						case "decode":
							return []byte("{"), nil
						}
					}

					return payload, nil
				})
				provider := NewObjectStorageProvider(modeCacheConfig(), reader)
				bad := req
				if failure == "decode" {
					bad.Tests.ChecksumSHA256 = SHA256Hex([]byte("{"))
				}
				first := startSuiteResolve(t.Context(), provider, bad)
				second := startSuiteResolve(t.Context(), provider, bad)
				synctest.Wait()
				close(release)
				for _, result := range []<-chan suiteOutcome{first, second} {
					out := <-result
					var sourceErr SourceError
					if !errors.As(out.err, &sourceErr) || sourceErr.Retryable != (failure == "fetch") {
						t.Errorf("unexpected shared failure: %v", out.err)
					}
				}
				synctest.Wait()
				if provider.CacheStats().Items != 0 || calls.Load() != 1 {
					t.Error("failed shared load was cached or duplicated")
				}
				if _, err := provider.Resolve(t.Context(), req); err != nil {
					t.Errorf("retry after shared failure: %v", err)
				}
				if calls.Load() != 2 {
					t.Error("retry did not fetch a fresh object")
				}
			})
		})
	}
}

func TestSharedSuitePolicyBounds(t *testing.T) {
	provider := NewObjectStorageProvider(config.ObjectStorageTestsConfig{}, nil)
	if provider.concurrentFetchLimit() != config.DefaultTestsConcurrentFetches || provider.fetchTimeout() != 10*time.Second {
		t.Error("shared load defaults changed")
	}
	provider.cfg.MaxConcurrentFetches = config.HardMaxTestsConcurrentFetches + 1
	provider.cfg.RequestTimeoutMS = int(^uint(0) >> 1)
	if provider.concurrentFetchLimit() != config.HardMaxTestsConcurrentFetches || provider.fetchTimeout() != time.Minute {
		t.Error("shared load hard limits were not applied")
	}
}

func TestSharedSuiteUnpinnedReferencesAreNotShared(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		payload, req := sharedSuiteRequest(t, validSuite())
		req.Tests.ChecksumSHA256 = ""
		release := make(chan struct{})
		var calls atomic.Int64
		reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
			calls.Add(1)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return payload, nil
			}
		})
		cfg := modeCacheConfig()
		cfg.CacheTTLMS = 0
		provider := NewObjectStorageProvider(cfg, reader)
		first := startSuiteResolve(t.Context(), provider, req)
		second := startSuiteResolve(t.Context(), provider, req)
		synctest.Wait()
		assertSuiteLoads(t, provider, 2, 0)
		if calls.Load() != 2 {
			t.Error("unpinned references shared one load")
		}
		close(release)
		for _, result := range []<-chan suiteOutcome{first, second} {
			if out := <-result; out.err != nil {
				t.Errorf("resolve unpinned reference: %v", out.err)
			}
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 0, 0)
	})
}

func TestSharedSuiteCompletionCancellationAndReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		payload, req := sharedSuiteRequest(t, validSuite())
		release := make(chan struct{})
		var calls atomic.Int64
		reader := suiteReaderFunc(func(ctx context.Context, _, _ string) ([]byte, error) {
			calls.Add(1)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return payload, nil
			}
		})
		provider := NewObjectStorageProvider(modeCacheConfig(), reader)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := startSuiteResolve(ctx, provider, req)
		synctest.Wait()
		cancel()
		close(release)
		next := startSuiteResolve(t.Context(), provider, req)
		if out := <-first; !errors.Is(out.err, context.Canceled) {
			t.Errorf("completion race ignored caller cancellation: %v", out.err)
		}
		if out := <-next; out.err != nil {
			t.Errorf("canceled completion poisoned a new waiter: %v", out.err)
		}
		synctest.Wait()
		assertSuiteLoads(t, provider, 0, 0)
		if calls.Load() < 1 || calls.Load() > 2 {
			t.Errorf("unexpected completion-race fetch count: %d", calls.Load())
		}
	})
}
