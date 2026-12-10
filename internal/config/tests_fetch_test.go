package config

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestTestsConcurrentFetchesConfig(t *testing.T) {
	clearSandboxEnv(t)
	t.Setenv("SANDBOX_TESTS_MAX_CONCURRENT_FETCHES", "7")
	cfg, err := Load(filepath.Join("..", "..", "configs", "local.yaml"))
	if err != nil {
		t.Error(err)

		return
	}
	if cfg.Tests.ObjectStorage.MaxConcurrentFetches != 7 {
		t.Error("fetch limit did not come from environment")
	}
	for _, value := range []string{"invalid", "-1", "33"} {
		t.Setenv("SANDBOX_TESTS_MAX_CONCURRENT_FETCHES", value)
		if _, err := Load(filepath.Join("..", "..", "configs", "local.yaml")); err == nil {
			t.Errorf("invalid fetch limit accepted: %s", value)
		}
	}
}

func TestTestsConcurrentFetchesValidation(t *testing.T) {
	for _, value := range []int{0, 1, DefaultTestsConcurrentFetches, HardMaxTestsConcurrentFetches, -1, HardMaxTestsConcurrentFetches + 1} {
		cfg := Default()
		cfg.Tests.ObjectStorage.MaxConcurrentFetches = value
		err := cfg.Validate()
		invalid := value < 0 || value > HardMaxTestsConcurrentFetches
		if invalid && (err == nil || !strings.Contains(err.Error(), "tests.object_storage.max_concurrent_fetches")) {
			t.Errorf("invalid fetch limit accepted: %d, %v", value, err)
		} else if !invalid && err != nil {
			t.Errorf("valid fetch limit rejected: %d, %v", value, err)
		}
	}
	if Default().Tests.ObjectStorage.MaxConcurrentFetches != DefaultTestsConcurrentFetches {
		t.Error("default fetch limit changed")
	}
}
