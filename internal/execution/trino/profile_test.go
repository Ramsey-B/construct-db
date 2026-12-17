package trino

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCheckedProfile(t *testing.T) {
	valid := `{"queryId":"q","state":"FINISHED","queryStats":{"planningTime":"12ms","physicalInputPositions":2048},"stages":{"outputStageId":"q.0","stages":[{"stageId":"q.0","stageStats":{"splitSourceMetrics":{"x":{"dataFiles":1}}}},{"stageId":"q.1"}]}}`
	for _, tc := range []struct {
		body string
		ok   bool
	}{
		{valid, true}, {`{"queryId":"q","state":"FINISHED"}`, false},
		{strings.Replace(valid, "FINISHED", "RUNNING", 1), false},
		{strings.Replace(valid, `"queryId":"q"`, `"queryId":"q","pruned":true`, 1), false},
		{strings.Replace(valid, `"stageId":"q.1"`, `"stageId":"q.0"`, 1), false},
		{strings.Replace(valid, `"outputStageId":"q.0"`, `"outputStageId":"q.5"`, 1), false},
		{strings.Replace(valid, `"stageId":"q.1"`, `"stageId":"other.1"`, 1), false},
	} {
		var info queryStateInfo
		if err := json.Unmarshal([]byte(tc.body), &info); err != nil {
			t.Fatal(err)
		}
		p, err := checkedProfile(info)
		if (err == nil) != tc.ok {
			t.Fatalf("ok=%v err=%v", tc.ok, err)
		}
		if tc.ok && (p.StageCount != 2 || p.Stats.PhysicalInputPositions != 2048 || len(p.SplitSourceMetrics) != 1) {
			t.Fatal(p)
		}
	}
}

func TestProfileRequestsUnprunedDiagnostics(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/v1/query/q" || r.URL.RawQuery != "pruned=false" || r.Header.Get("X-Trino-User") != "qualification" {
			t.Error("incorrect full-profile request")
		}
		fmt.Fprint(w, `{"queryId":"q","state":"FINISHED","pruned":false,"queryStats":{"planningTime":"1ms","totalCpuTime":"2s","spilledDataSize":"3MB"},"stages":{"outputStageId":"q.0","stages":[{"stageId":"q.0"},{"stageId":"q.1"}]}}`)
	}))
	defer s.Close()
	c, _ := New(s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	p, err := c.Profile(ctx, "q")
	if err != nil || p.StageCount != 2 || p.Stats.TotalCPUTime != "2s" || p.Stats.SpilledDataSize != "3MB" {
		t.Fatal(p, err)
	}
}
