//go:build livemodel

package planner

import (
	"os"
	"strconv"
	"testing"
)

// This helper belongs to the opt-in live suite, not the default test build.
func pressureCountFromEnv(t *testing.T) int {
	t.Helper()
	s := os.Getenv("PLANNER_EVAL_DISTRACTORS")
	if s == "" {
		return 96
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > 128 {
		t.Fatal("PLANNER_EVAL_DISTRACTORS must be 0..128")
	}
	return n
}
