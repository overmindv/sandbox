//go:build component

package storage_test

import (
	"testing"

	"overmindv/sandbox/internal/config"
	"overmindv/sandbox/internal/storage"
	"overmindv/sandbox/internal/testutil"
)

func TestPostgresAttemptRequestHash(t *testing.T) {
	t.Parallel()
	checkAttemptRequestHash(t, func(t *testing.T) storage.RunStore {
		fixture := testutil.Postgres(t)
		store, err := storage.NewPostgresRunStore(t.Context(), config.PostgresStore{
			DSN:                fixture.DSN,
			MaxOpenConnections: 4,
		})
		if err != nil {
			t.Fatal("open hash contract store:", err)
		}
		t.Cleanup(func() {
			if closeErr := store.Close(); closeErr != nil {
				t.Error("close hash contract store:", closeErr)
			}
		})

		return store
	}, storage.AttemptDuplicateRunning)
}
