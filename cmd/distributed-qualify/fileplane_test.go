package main

import (
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/tests/distributed"
)

func TestFileplaneEvidence(t *testing.T) {
	input := `log line
    soak_test.go:1: SOAK_EVIDENCE {"status":"passed","snapshot":9007199254740993}
PASS
`
	b, err := fileplaneEvidence([]byte(input))
	if err != nil || !strings.Contains(string(b), "9007199254740993") {
		t.Fatalf("report/int64 loss: %s %v", b, err)
	}
	for _, bad := range []string{"", input + input, "SOAK_EVIDENCE bad"} {
		if _, err := fileplaneEvidence([]byte(bad)); err == nil {
			t.Fatal("bad report accepted")
		}
	}
}

func TestFileplaneBoundedGateFailsRootReport(t *testing.T) {
	for _, tc := range []struct{ input, status string }{
		{`{"status":"passed","namespace":"fm_1","bounded_prepare_gate_passed":false}`, "failed"},
		{`{"status":"passed","bounded_prepare_gate_passed":true}`, "capabilities_passed"},
		{`{"status":"passed"}`, "capabilities_passed"},
		{`{"status":"failed"}`, "failed"},
	} {
		r := distributed.Report{}
		finishFileplaneReport(&r, json.RawMessage(tc.input))
		if r.Status != tc.status {
			t.Fatalf("%s: %s", tc.input, r.Status)
		}
		if r.Status == "failed" && r.Reason == "" {
			t.Fatal("missing failure reason")
		}
	}
}
