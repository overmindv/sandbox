package testsources

import (
	"encoding/base64"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/objectstore"
)

func BenchmarkSuiteCacheChurn(b *testing.B) {
	provider := NewObjectStorageProvider(modeCacheConfig(), objectstore.NewMemoryStore("tests"))
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		suite := validSuite()
		suite.SuiteID = fmt.Sprintf("suite-%d", i)
		suite.Files = nil
		for j := 0; j < 32; j++ {
			content := []byte(fmt.Sprintf("# %d/%d ", i, j) + strings.Repeat("x", 4096))
			suite.Files = append(suite.Files, contracts.SourceFile{
				Path:           fmt.Sprintf("test_%d.py", j),
				ContentB64:     base64.StdEncoding.EncodeToString(content),
				ChecksumSHA256: SHA256Hex(content),
			})
		}
		provider.putCached(suite.SuiteID, suite, strings.Repeat("a", 64))
	}
	b.StopTimer()
	runtime.GC()
	runtime.ReadMemStats(&after)
	b.ReportMetric(float64(len(provider.cache)), "items")
	b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)), "retained-heap-B")
	runtime.KeepAlive(provider)
}
