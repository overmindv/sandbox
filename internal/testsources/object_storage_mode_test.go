package testsources

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/objectstore"
)

func TestObjectStorageProviderModeCompatibility(t *testing.T) {
	for _, mode := range []contracts.TestMode{contracts.TestModePytest, contracts.TestModeGoTest} {
		other := contracts.TestModePytest
		if mode == other {
			other = contracts.TestModeGoTest
		}
		for _, warm := range []bool{false, true} {
			for _, tc := range []struct {
				name        string
				requested   contracts.TestMode
				suiteID     string
				version     string
				badChecksum bool
				reason      string
			}{
				{
					name:      "matching",
					requested: mode,
				},
				{
					name: "empty",
				},
				{
					name:      "mismatch",
					requested: other,
					reason:    "test_suite_mode_mismatch",
				},
				{
					name:      "unknown",
					requested: "unknown",
					reason:    "test_suite_mode_mismatch",
				},
				{
					name:        "checksum",
					requested:   mode,
					badChecksum: true,
					reason:      "test_suite_checksum_mismatch",
				},
				{
					name:        "checksum_before_mode",
					requested:   other,
					badChecksum: true,
					reason:      "test_suite_checksum_mismatch",
				},
				{
					name:      "id_before_mode",
					requested: other,
					suiteID:   " suite-1 ",
					reason:    "test_suite_id_mismatch",
				},
				{
					name:      "version_before_mode",
					requested: other,
					version:   " v1 ",
					reason:    "test_suite_version_mismatch",
				},
			} {
				t.Run(fmt.Sprintf("%s/warm=%t/%s", mode, warm, tc.name), func(t *testing.T) {
					store := &countingStore{
						inner: objectstore.NewMemoryStore("tests"),
					}
					suite := suiteWithMode(mode)
					payload, ok := putSuitePayload(t, store, "tests", "sandbox-tests", suite, suite.Version)
					if !ok {
						return
					}
					provider := NewObjectStorageProvider(modeCacheConfig(), store)
					req := validObjectStorageRunRequest()
					req.Tests.Mode = mode
					req.Tests.ChecksumSHA256 = SHA256Hex(payload)
					if warm {
						if _, err := provider.Resolve(t.Context(), req); err != nil {
							t.Errorf("warm cache: %v", err)

							return
						}
					}
					req.Tests.Mode = tc.requested
					if tc.suiteID != "" {
						req.Tests.SuiteID = tc.suiteID
					}
					if tc.version != "" {
						req.Tests.Version = tc.version
					}
					if tc.badChecksum {
						req.Tests.ChecksumSHA256 = strings.Repeat("a", 64)
					}
					original := req.Tests
					resolved, err := provider.Resolve(t.Context(), req)
					if !reflect.DeepEqual(req.Tests, original) {
						t.Error("resolve changed the input reference")
					}
					if tc.reason != "" {
						checkModeSourceError(t, resolved, err, tc.reason)
					} else if err != nil {
						t.Errorf("resolve suite: %v", err)
					} else if resolved.Tests.Mode != mode || resolved.Tests.Source != contracts.TestSourceInline || !reflect.DeepEqual(resolved.Tests.Files, suite.Files) {
						t.Error("resolved suite differs from the stored suite")
					}
					if store.getCalls != 1 {
						t.Errorf("expected one storage fetch, got %d", store.getCalls)
					}
				})
			}
		}
	}
}

func TestObjectStorageProviderModeMismatchDoesNotFillCache(t *testing.T) {
	store := &countingStore{
		inner: objectstore.NewMemoryStore("tests"),
	}
	suite := validSuite()
	payload, ok := putSuitePayload(t, store, "tests", "sandbox-tests", suite, suite.Version)
	if !ok {
		return
	}
	provider := NewObjectStorageProvider(modeCacheConfig(), store)
	req := validObjectStorageRunRequest()
	req.Tests.ChecksumSHA256 = SHA256Hex(payload)
	req.Tests.Mode = contracts.TestModeGoTest
	resolved, err := provider.Resolve(t.Context(), req)
	checkModeSourceError(t, resolved, err, "test_suite_mode_mismatch")
	req.Tests.Mode = suite.Mode
	if _, err := provider.Resolve(t.Context(), req); err != nil {
		t.Errorf("resolve matching mode after rejection: %v", err)
	}
	if store.getCalls != 2 {
		t.Errorf("rejected request populated the cache: got %d fetches", store.getCalls)
	}
}

func TestObjectStorageProviderConcurrentModes(t *testing.T) {
	store := objectstore.NewMemoryStore("tests")
	suite := validSuite()
	payload, ok := putSuitePayload(t, store, "tests", "sandbox-tests", suite, suite.Version)
	if !ok {
		return
	}
	provider := NewObjectStorageProvider(modeCacheConfig(), store)
	req := validObjectStorageRunRequest()
	req.Tests.ChecksumSHA256 = SHA256Hex(payload)
	if _, err := provider.Resolve(t.Context(), req); err != nil {
		t.Errorf("warm cache: %v", err)

		return
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Go(func() {
			request := req
			if i%2 != 0 {
				request.Tests.Mode = contracts.TestModeGoTest
			}
			resolved, err := provider.Resolve(t.Context(), request)
			if i%2 != 0 {
				checkModeSourceError(t, resolved, err, "test_suite_mode_mismatch")

				return
			}
			if err != nil || len(resolved.Tests.Files) != 1 {
				t.Errorf("resolve matching mode: %v", err)

				return
			}
			resolved.Tests.Files[0].Path = "changed.py"
		})
	}
	wg.Wait()
	resolved, err := provider.Resolve(t.Context(), req)
	if err != nil || !reflect.DeepEqual(resolved.Tests.Files, suite.Files) {
		t.Error("concurrent requests changed the cached suite")
	}
}

func checkModeSourceError(t *testing.T, resolved contracts.RunRequest, err error, reason string) {
	t.Helper()
	var sourceErr SourceError
	if !errors.As(err, &sourceErr) || sourceErr.Retryable || sourceErr.Reason != reason {
		t.Errorf("expected terminal %s, got %v", reason, err)

		return
	}
	target := ErrInvalidSuite
	if reason == "test_suite_checksum_mismatch" {
		target = ErrChecksumMismatch
	}
	if !errors.Is(err, target) {
		t.Errorf("error does not wrap %v", target)
	}
	if !reflect.ValueOf(resolved).IsZero() {
		t.Error("rejected request returned execution data")
	}
}

func modeCacheConfig() config.ObjectStorageTestsConfig {
	return config.ObjectStorageTestsConfig{
		Enabled:    true,
		Provider:   "s3",
		Bucket:     "tests",
		KeyPrefix:  "sandbox-tests",
		CacheTTLMS: int(time.Hour.Milliseconds()),
		MaxBytes:   1024 * 1024,
	}
}

func suiteWithMode(mode contracts.TestMode) Suite {
	suite := validSuite()
	suite.Mode = mode
	if mode == contracts.TestModeGoTest {
		content := []byte("package solution\nimport \"testing\"\nfunc TestAdd(t *testing.T) { if Add(1, 2) != 3 { t.Error(\"sum\") } }\n")
		suite.Entrypoint = "solution_test.go"
		suite.Files = []contracts.SourceFile{{
			Path:           suite.Entrypoint,
			ContentB64:     base64.StdEncoding.EncodeToString(content),
			ChecksumSHA256: SHA256Hex(content),
		}}
	}

	return suite
}

func BenchmarkObjectStorageProviderMode(b *testing.B) {
	for _, count := range []int{1, 32} {
		for _, warm := range []bool{false, true} {
			b.Run(fmt.Sprintf("files=%d/warm=%t", count, warm), func(b *testing.B) {
				store := objectstore.NewMemoryStore("tests")
				suite := validSuite()
				content := []byte("#" + strings.Repeat("x", 4094) + "\n")
				suite.Files = nil
				for i := 0; i < count; i++ {
					suite.Files = append(suite.Files, contracts.SourceFile{
						Path:           fmt.Sprintf("test_%d.py", i),
						ContentB64:     base64.StdEncoding.EncodeToString(content),
						ChecksumSHA256: SHA256Hex(content),
					})
				}
				suite.Entrypoint = suite.Files[0].Path
				payload, ok := putSuitePayload(b, store, "tests", "sandbox-tests", suite, suite.Version)
				if !ok {
					return
				}
				cfg := modeCacheConfig()
				if !warm {
					cfg.CacheTTLMS = 0
				}
				provider := NewObjectStorageProvider(cfg, store)
				req := validObjectStorageRunRequest()
				req.Tests.ChecksumSHA256 = SHA256Hex(payload)
				ctx := context.Background()
				if _, err := provider.Resolve(ctx, req); err != nil {
					b.Errorf("prepare suite: %v", err)

					return
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := provider.Resolve(ctx, req); err != nil {
						b.Errorf("resolve suite: %v", err)

						return
					}
				}
			})
		}
	}
}
