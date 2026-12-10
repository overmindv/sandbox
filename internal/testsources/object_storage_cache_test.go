package testsources

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/objectstore"
	"overmindv/sandbox/internal/observability"
)

func TestSuiteCacheDefaultBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		provider := NewObjectStorageProvider(modeCacheConfig(), objectstore.NewMemoryStore("tests"))
		suite := validSuite()
		for i := 0; i < 10000; i++ {
			provider.putCached(fmt.Sprintf("suite-%d", i), suite, "checksum")
			stats := provider.CacheStats()
			if stats.Items > 128 || stats.Bytes > config.DefaultTestsCacheMaxBytes {
				t.Errorf("cache exceeded defaults at write %d", i)

				return
			}
		}
		if stats := provider.CacheStats(); stats.Items != 128 || stats.Evictions != 9872 {
			t.Errorf("unexpected cache counters: %+v", stats)
		}
	})
}

func TestSuiteCacheByteBoundAndFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		suite := validSuite()
		suite.Metadata = map[string]any{"unused": strings.Repeat("x", 100000)}
		size := cachedSuiteBytes("a", suite, "checksum")
		cfg := modeCacheConfig()
		cfg.CacheMaxEntries, cfg.CacheMaxBytes = 10, 2*size
		provider := NewObjectStorageProvider(cfg, objectstore.NewMemoryStore("tests"))
		provider.putCached("a", suite, "checksum")
		provider.putCached("b", suite, "checksum")
		if _, ok, err := provider.getCached("a", "checksum"); !ok || err != nil {
			t.Errorf("read cached suite: %v", err)
		}
		provider.putCached("c", suite, "checksum")
		if _, ok, _ := provider.getCached("a", "checksum"); ok {
			t.Error("cache hit changed FIFO order")
		}
		if stats := provider.CacheStats(); stats.Items != 2 || stats.Bytes != 2*size || stats.Evictions != 1 {
			t.Errorf("unexpected byte-bound counters: %+v", stats)
		}
		cached, ok, _ := provider.getCached("b", "checksum")
		if !ok || cached.Metadata != nil || suite.Metadata == nil {
			t.Error("cache retained metadata or changed the input suite")
		}
		provider.putCached("b", suite, "checksum")
		if stats := provider.CacheStats(); stats.Items != 2 || stats.Bytes != 2*size || stats.Evictions != 1 {
			t.Errorf("replacement counted bytes twice: %+v", stats)
		}
	})
}

func TestSuiteCacheExpiresWithoutRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := modeCacheConfig()
		cfg.CacheTTLMS = 1000
		provider := NewObjectStorageProvider(cfg, objectstore.NewMemoryStore("tests"))
		metrics := observability.NewSchedulerMetrics()
		provider.SetCacheMetrics(metrics)
		provider.putCached("a", validSuite(), "checksum")
		time.Sleep(10 * time.Millisecond)
		provider.putCached("b", validSuite(), "checksum")
		time.Sleep(990 * time.Millisecond)
		synctest.Wait()
		if stats := provider.CacheStats(); stats.Items != 1 || stats.Evictions != 1 || stats.Bytes <= 0 {
			t.Errorf("first timer did not expire the old entry: %+v", stats)
		}
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if stats := provider.CacheStats(); stats.Items != 0 || stats.Bytes != 0 || stats.Evictions != 2 || provider.cacheTimer != nil {
			t.Errorf("idle cache did not release all entries: %+v", stats)
		}
		if snapshot := metrics.Snapshot(); snapshot.TestCacheItems != 0 || snapshot.TestCacheBytes != 0 || snapshot.TestCacheEvictions != 2 {
			t.Error("idle expiry did not update metrics")
		}
	})
}

func TestSuiteCacheReadDoesNotExtendTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := modeCacheConfig()
		cfg.CacheTTLMS = 1000
		provider := NewObjectStorageProvider(cfg, objectstore.NewMemoryStore("tests"))
		provider.putCached("a", validSuite(), "checksum")
		time.Sleep(500 * time.Millisecond)
		if _, ok, err := provider.getCached("a", "checksum"); !ok || err != nil {
			t.Errorf("read before expiry: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		if provider.CacheStats().Items != 0 {
			t.Error("cache hit extended TTL")
		}
	})
}

func TestSuiteCacheOversizedEntryExecutesWithoutCaching(t *testing.T) {
	store := &countingStore{
		inner: objectstore.NewMemoryStore("tests"),
	}
	suite := validSuite()
	payload, ok := putSuitePayload(t, store, "tests", "sandbox-tests", suite, suite.Version)
	if !ok {
		return
	}
	cfg := modeCacheConfig()
	cfg.CacheMaxBytes = 1
	provider := NewObjectStorageProvider(cfg, store)
	req := validObjectStorageRunRequest()
	req.Tests.ChecksumSHA256 = SHA256Hex(payload)
	for i := 0; i < 2; i++ {
		resolved, err := provider.Resolve(t.Context(), req)
		if err != nil || len(resolved.Tests.Files) != 1 || resolved.Tests.Mode != suite.Mode {
			t.Errorf("resolve suite above cache budget: %v", err)
		}
	}
	if stats := provider.CacheStats(); stats != (CacheStats{}) || store.getCalls != 2 || provider.cacheTimer != nil {
		t.Error("oversized entry used the cache")
	}
}

func TestSuiteCacheConcurrentResolve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := objectstore.NewMemoryStore("tests")
		requests := make([]contracts.RunRequest, 128)
		for i := range requests {
			suite := validSuite()
			suite.SuiteID = fmt.Sprintf("suite-%d", i)
			payload, ok := putSuitePayload(t, store, "tests", "sandbox-tests", suite, suite.Version)
			if !ok {
				return
			}
			requests[i] = validObjectStorageRunRequest()
			requests[i].Tests.SuiteID = suite.SuiteID
			requests[i].Tests.ChecksumSHA256 = SHA256Hex(payload)
		}
		cfg := modeCacheConfig()
		cfg.CacheMaxEntries = 8
		cfg.CacheTTLMS = 1
		provider := NewObjectStorageProvider(cfg, store)
		provider.SetCacheMetrics(observability.NewSchedulerMetrics())
		var wg sync.WaitGroup
		for worker := 0; worker < 8; worker++ {
			wg.Go(func() {
				for i := 0; i < 128; i++ {
					req := requests[(i+worker*13)%len(requests)]
					resolved, err := provider.Resolve(t.Context(), req)
					if err != nil || len(resolved.Tests.Files) != 1 {
						t.Errorf("concurrent resolve: %v", err)

						return
					}
					resolved.Tests.Files[0].Path = "changed.py"
					if stats := provider.CacheStats(); stats.Items > 8 || stats.Bytes > provider.CachePolicy().MaxBytes {
						t.Error("concurrent writes exceeded cache budget")
					}
					time.Sleep(time.Millisecond)
				}
			})
		}
		wg.Wait()
	})
}

func TestSuiteCacheIgnoresStoppedTimerCallback(t *testing.T) {
	cfg := modeCacheConfig()
	cfg.CacheMaxEntries = 1
	provider := NewObjectStorageProvider(cfg, objectstore.NewMemoryStore("tests"))
	var callbacks []func()
	provider.afterFunc = func(_ time.Duration, fn func()) cacheTimer {
		callbacks = append(callbacks, fn)

		return &stoppedCacheTimer{}
	}
	provider.putCached("a", validSuite(), "checksum")
	time.Sleep(time.Millisecond)
	provider.putCached("b", validSuite(), "checksum")
	if len(callbacks) != 2 {
		t.Errorf("expected timer replacement, got %d callbacks", len(callbacks))

		return
	}
	generation := provider.cacheTimerGeneration
	callbacks[0]()
	if provider.CacheStats().Items != 1 || provider.cacheTimerGeneration != generation {
		t.Error("stale timer changed the live cache")
	}
}

type stoppedCacheTimer struct{}

func (*stoppedCacheTimer) Stop() bool { return false }

func TestSuiteCacheDisabledAndPolicyBounds(t *testing.T) {
	for _, ttl := range []int{0, -1} {
		cfg := modeCacheConfig()
		cfg.CacheTTLMS = ttl
		provider := NewObjectStorageProvider(cfg, objectstore.NewMemoryStore("tests"))
		provider.putCached("a", validSuite(), "checksum")
		if _, ok, err := provider.getCached("a", "checksum"); ok || err != nil || provider.CacheStats() != (CacheStats{}) || provider.cacheTimer != nil {
			t.Error("disabled cache retained data or scheduled a timer")
		}
	}
	policy := CachePolicyFromConfig(config.ObjectStorageTestsConfig{
		CacheTTLMS:      int(^uint(0) >> 1),
		CacheMaxEntries: int(^uint(0) >> 1),
		CacheMaxBytes:   int(^uint(0) >> 1),
	})
	if !policy.Enabled || policy.TTL <= 0 || policy.MaxEntries != config.HardMaxTestsCacheEntries || policy.MaxBytes != config.HardMaxTestsCacheBytes {
		t.Error("direct constructor bypassed hard limits")
	}
}
