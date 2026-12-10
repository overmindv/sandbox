package contracts

import "testing"

func TestEvaluationContextOmitsInvalidVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		version any
	}{
		{
			name:    "пустая строка",
			version: "",
		},
		{
			name:    "некорректный UUID",
			version: "invalid",
		},
		{
			name:    "число",
			version: 42,
		},
		{
			name:    "массив",
			version: []any{"bad"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := validRunRequest()
			req.Execution = &ExecutionSpec{
				Mode:   ExecutionMode,
				Inputs: []string{"x"},
			}
			req.Metadata = map[string]any{
				"result_context_version": "1",
				"task_version_id":        tt.version,
			}
			if got := EvaluationContextForRequest(req); got != nil {
				t.Fatalf("invalid version generated context: %+v", got)
			}
		})
	}
}
