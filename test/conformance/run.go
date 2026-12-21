package conformance

import (
	"context"
	"testing"
)

// Run executes every check as a subtest.
func Run(t *testing.T, cfg Config) {
	t.Helper()
	ctx := context.Background()
	env, err := NewEnv(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range Checks() {
		t.Run(check.Name, func(t *testing.T) {
			t.Parallel()
			result := RunCheck(ctx, env, check)
			if result.Skipped != "" {
				t.Skip(result.Skipped)
			}
			if result.Err != nil {
				t.Fatal(result.Err)
			}
		})
	}
}
