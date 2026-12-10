package testsources

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
)

type suiteLoadKey struct {
	bucket   string
	key      string
	checksum string
}

type suiteLoad struct {
	key       suiteLoadKey
	done      chan struct{}
	cancel    context.CancelFunc
	waiters   int
	completed bool
	suite     Suite
	checksum  string
	err       error
}

func (p *ObjectStorageProvider) resolveUncached(ctx context.Context, req contracts.RunRequest, key string) (contracts.RunRequest, error) {
	loadKey := suiteLoadKey{
		bucket:   p.cfg.Bucket,
		key:      key,
		checksum: normalizeSuiteChecksum(req.Tests.ChecksumSHA256),
	}
	share := false
	if len(loadKey.checksum) == 64 {
		_, checksumErr := hex.DecodeString(loadKey.checksum)
		share = checksumErr == nil
	}
	for {
		p.loadsMu.Lock()
		if err := ctx.Err(); err != nil {
			p.loadsMu.Unlock()

			return contracts.RunRequest{}, err
		}
		// Между первым cache miss и получением mutex другой запрос мог заполнить кеш.
		cached, found, cacheErr := p.getCached(key, req.Tests.ChecksumSHA256)
		if found || cacheErr != nil {
			p.loadsMu.Unlock()
			if cacheErr != nil {
				return contracts.RunRequest{}, cacheErr
			}

			return applySuite(req, cached)
		}
		if current := p.loads[loadKey]; share && current != nil {
			current.waiters++
			p.loadsMu.Unlock()

			return p.awaitSuite(ctx, req, current)
		}
		if p.loadCount >= p.concurrentFetchLimit() {
			changed := p.loadChanged
			p.loadsMu.Unlock()
			select {
			case <-ctx.Done():
				return contracts.RunRequest{}, ctx.Err()
			case <-changed:
				continue
			}
		}
		// Контекст первого ожидающего дает trace values, но не управляет остальными.
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.fetchTimeout())
		load := &suiteLoad{
			key:     loadKey,
			done:    make(chan struct{}),
			cancel:  cancel,
			waiters: 1,
		}
		if share {
			p.loads[loadKey] = load
		}
		p.loadCount++
		p.loadsMu.Unlock()
		go func() {
			defer cancel()
			p.runSuiteLoad(loadCtx, load)
		}()

		return p.awaitSuite(ctx, req, load)
	}
}

func (p *ObjectStorageProvider) runSuiteLoad(ctx context.Context, load *suiteLoad) {
	suite, checksum, err := p.fetchSuite(ctx, load.key.key, load.key.checksum)
	p.loadsMu.Lock()
	defer p.loadsMu.Unlock()
	load.suite, load.checksum, load.err = suite, checksum, err
	load.completed = true
	close(load.done)
	if load.waiters == 0 {
		p.finishSuiteLoadLocked()
	}
}

func (p *ObjectStorageProvider) awaitSuite(ctx context.Context, req contracts.RunRequest, load *suiteLoad) (contracts.RunRequest, error) {
	defer p.releaseSuiteLoad(load)
	select {
	case <-ctx.Done():
		return contracts.RunRequest{}, ctx.Err()
	case <-load.done:
	}
	if err := ctx.Err(); err != nil {
		return contracts.RunRequest{}, err
	}
	if load.err != nil {
		return contracts.RunRequest{}, load.err
	}
	if err := verifySuiteChecksum(load.checksum, req.Tests.ChecksumSHA256); err != nil {
		return contracts.RunRequest{}, err
	}
	resolved, err := applySuite(req, load.suite)
	if err != nil {
		return contracts.RunRequest{}, err
	}
	p.putCached(load.key.key, load.suite, load.checksum)

	return resolved, nil
}

func (p *ObjectStorageProvider) releaseSuiteLoad(load *suiteLoad) {
	p.loadsMu.Lock()
	defer p.loadsMu.Unlock()
	load.waiters--
	if load.waiters != 0 {
		return
	}
	if p.loads[load.key] == load {
		delete(p.loads, load.key)
	}
	load.cancel()
	// Не выдаем слот следующему Get, пока отмененный Reader действительно не вышел.
	if load.completed {
		p.finishSuiteLoadLocked()
	}
}

func (p *ObjectStorageProvider) finishSuiteLoadLocked() {
	p.loadCount--
	close(p.loadChanged)
	p.loadChanged = make(chan struct{})
}

func (p *ObjectStorageProvider) concurrentFetchLimit() int {
	limit := p.cfg.MaxConcurrentFetches
	if limit <= 0 {
		limit = config.DefaultTestsConcurrentFetches
	}

	return min(limit, config.HardMaxTestsConcurrentFetches)
}

func (p *ObjectStorageProvider) fetchTimeout() time.Duration {
	ms := p.cfg.RequestTimeoutMS
	if ms <= 0 {
		ms = 10000
	}

	return time.Duration(min(ms, 60000)) * time.Millisecond
}

func normalizeSuiteChecksum(checksum string) string {
	return strings.ToLower(strings.TrimSpace(checksum))
}

func verifySuiteChecksum(actual, expected string) error {
	expected = normalizeSuiteChecksum(expected)
	if expected != "" && expected != actual {
		return SourceError{
			Reason: "test_suite_checksum_mismatch",
			Err:    fmt.Errorf("%w: expected %s got %s", ErrChecksumMismatch, expected, actual),
		}
	}

	return nil
}
