package testsources

import (
	"fmt"
	"strings"

	"overmindv/sandbox/internal/observability"
)

type cacheTimer interface {
	Stop() bool
}

type CacheStats struct {
	Items     int
	Bytes     int
	Evictions int64
}

func (p *ObjectStorageProvider) CacheStats() CacheStats {
	if p == nil {
		return CacheStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	return CacheStats{
		Items:     len(p.cache),
		Bytes:     p.cacheBytes,
		Evictions: p.cacheEvictions,
	}
}

func (p *ObjectStorageProvider) SetCacheMetrics(metrics *observability.SchedulerMetrics) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cacheMetrics = metrics
	p.observeCacheLocked()
}

func (p *ObjectStorageProvider) getCached(key string, expectedChecksum string) (Suite, bool, error) {
	if !p.CachePolicy().Enabled {
		return Suite{}, false, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.expireCacheLocked() {
		p.scheduleCacheExpiryLocked()
		p.observeCacheLocked()
	}
	element := p.cache[key]
	if element == nil {
		return Suite{}, false, nil
	}
	item := element.Value.(*cachedSuite)
	expectedChecksum = strings.ToLower(strings.TrimSpace(expectedChecksum))
	if expectedChecksum != "" && item.payloadSHA256 != expectedChecksum {
		return Suite{}, false, SourceError{
			Reason: "test_suite_checksum_mismatch",
			Err:    fmt.Errorf("%w: expected %s got %s", ErrChecksumMismatch, expectedChecksum, item.payloadSHA256),
		}
	}

	return cloneSuite(item.suite), true, nil
}

func (p *ObjectStorageProvider) putCached(key string, suite Suite, payloadSHA256 string) {
	policy := p.CachePolicy()
	if !policy.Enabled {
		return
	}
	size := cachedSuiteBytes(key, suite, payloadSHA256)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireCacheLocked()
	if size <= policy.MaxBytes {
		if previous := p.cache[key]; previous != nil {
			p.removeCachedLocked(previous.Value.(*cachedSuite), false)
		}
		for len(p.cache) >= policy.MaxEntries || p.cacheBytes > policy.MaxBytes-size {
			p.removeCachedLocked(p.cacheOrder.Front().Value.(*cachedSuite), true)
		}
		// Metadata не участвует в исполнении; не удерживаем произвольные вложенные объекты.
		suite.Metadata = nil
		item := &cachedSuite{
			key:           key,
			bytes:         size,
			suite:         cloneSuite(suite),
			payloadSHA256: payloadSHA256,
			expiresAt:     p.now().Add(policy.TTL),
		}
		p.cache[key] = p.cacheOrder.PushBack(item)
		p.cacheBytes += size
	}
	p.scheduleCacheExpiryLocked()
	p.observeCacheLocked()
}

func cachedSuiteBytes(key string, suite Suite, checksum string) int {
	// Запас покрывает заголовки строк, list/map и структуры; это учет кеша, не RSS.
	size := 512 + len(key) + len(checksum)
	size += len(suite.SchemaVersion) + len(suite.SuiteID) + len(suite.Version) + len(suite.Mode) + len(suite.Entrypoint)
	for _, file := range suite.Files {
		size += 64 + len(file.Path) + len(file.ContentB64) + len(file.ChecksumSHA256)
	}

	return size
}

func (p *ObjectStorageProvider) removeCachedLocked(item *cachedSuite, eviction bool) {
	p.cacheOrder.Remove(p.cache[item.key])
	delete(p.cache, item.key)
	p.cacheBytes -= item.bytes
	if eviction {
		p.cacheEvictions++
	}
}

func (p *ObjectStorageProvider) expireCacheLocked() bool {
	now := p.now()
	removed := false
	for front := p.cacheOrder.Front(); front != nil; front = p.cacheOrder.Front() {
		item := front.Value.(*cachedSuite)
		if item.expiresAt.After(now) {
			break
		}
		p.removeCachedLocked(item, true)
		removed = true
	}

	return removed
}

func (p *ObjectStorageProvider) scheduleCacheExpiryLocked() {
	front := p.cacheOrder.Front()
	if front != nil && p.cacheTimer != nil && p.cacheNextExpiry.Equal(front.Value.(*cachedSuite).expiresAt) {
		return
	}
	if p.cacheTimer != nil {
		p.cacheTimer.Stop()
		p.cacheTimer = nil
	}
	p.cacheTimerGeneration++
	if front == nil {
		return
	}
	p.cacheNextExpiry = front.Value.(*cachedSuite).expiresAt
	generation := p.cacheTimerGeneration
	p.cacheTimer = p.afterFunc(max(p.cacheNextExpiry.Sub(p.now()), 0), func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		// Stop не отменяет уже начавшийся callback прежнего таймера.
		if generation != p.cacheTimerGeneration {
			return
		}
		p.cacheTimer = nil
		p.expireCacheLocked()
		p.scheduleCacheExpiryLocked()
		p.observeCacheLocked()
	})
}

func (p *ObjectStorageProvider) observeCacheLocked() {
	p.cacheMetrics.ObserveTestCache(len(p.cache), p.cacheBytes, p.cacheEvictions)
}
