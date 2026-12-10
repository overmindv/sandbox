package storage_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"overmindv/sandbox/internal/contracts"
	"overmindv/sandbox/internal/security"
	"overmindv/sandbox/internal/storage"
)

func BenchmarkMemoryReserveHash(b *testing.B) {
	const newAttempt = "new"
	for _, large := range []bool{false, true} {
		req := hashContractRequest()
		name := "small"
		if large {
			name = "large"
			content := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("pass\n", 13107)))
			req.Code.Files = make([]contracts.SourceFile, 16)
			for i := range req.Code.Files {
				req.Code.Files[i] = contracts.SourceFile{
					Path:       fmt.Sprintf("part_%02d.py", i),
					ContentB64: content,
				}
			}
			req.Code.Files[0].Path = req.Code.Entrypoint
		}
		payload, err := json.Marshal(req)
		if err != nil {
			b.Fatal("encode benchmark request:", err)
		}
		guard := security.NewGuard(security.DefaultPolicy())
		if err := contracts.ValidateRunRequest(req); err != nil {
			b.Fatal("validate benchmark request:", err)
		}
		if err := guard.ValidatePayload(payload); err != nil {
			b.Fatal("validate benchmark payload:", err)
		}
		if err := guard.ValidateRunRequest(req); err != nil {
			b.Fatal("validate benchmark files:", err)
		}
		for _, state := range []string{newAttempt, "running", "completed"} {
			b.Run(name+"/"+state, func(b *testing.B) {
				ctx := b.Context()
				store := storage.NewMemoryRunStore()
				if state != newAttempt {
					if _, err := store.ReserveAttempt(ctx, req, hashOwner); err != nil {
						b.Fatal("reserve benchmark attempt:", err)
					}
					if state == "completed" {
						if err := store.CompleteAttempt(ctx, validStorageRunResult(req)); err != nil {
							b.Fatal("complete benchmark attempt:", err)
						}
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if state == newAttempt {
						store = storage.NewMemoryRunStore()
					}
					if _, err := store.ReserveAttempt(ctx, req, hashOwner); err != nil {
						b.Fatal("reserve benchmark duplicate:", err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(len(payload)), "input-B")
			})
		}
	}
}
