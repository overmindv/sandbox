package testsources

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/contracts"
)

type suiteBurstReader struct {
	payload []byte
	calls   atomic.Int64
}

func (r *suiteBurstReader) Get(ctx context.Context, _, _ string) ([]byte, error) {
	r.calls.Add(1)
	timer := time.NewTimer(5 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return append([]byte(nil), r.payload...), nil
	}
}

func BenchmarkSuiteColdBurst(b *testing.B) {
	suite := validSuite()
	suite.Files = nil
	content := []byte("#" + strings.Repeat("x", 4094) + "\n")
	for i := 0; i < 4; i++ {
		suite.Files = append(suite.Files, contracts.SourceFile{
			Path:           fmt.Sprintf("test_%d.py", i),
			ContentB64:     base64.StdEncoding.EncodeToString(content),
			ChecksumSHA256: SHA256Hex(content),
		})
	}
	payload, err := json.Marshal(suite)
	if err != nil {
		b.Error(err)

		return
	}
	reader := &suiteBurstReader{
		payload: payload,
	}
	provider := NewObjectStorageProvider(config.ObjectStorageTestsConfig{
		Bucket:    "tests",
		KeyPrefix: "sandbox-tests",
		MaxBytes:  1 << 20,
	}, reader)
	req := validObjectStorageRunRequest()
	req.Tests.ChecksumSHA256 = SHA256Hex(payload)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var group sync.WaitGroup
		for j := 0; j < 32; j++ {
			group.Go(func() {
				if _, err := provider.Resolve(b.Context(), req); err != nil {
					b.Error(err)
				}
			})
		}
		group.Wait()
	}
	b.ReportMetric(float64(reader.calls.Load())/float64(b.N), "Get/batch")
}
