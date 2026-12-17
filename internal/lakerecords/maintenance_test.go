package lakerecords

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"
)

func TestMaintenanceResultLayoutBinding(t *testing.T) {
	j := MaintenanceJob{Spec: MaintenanceSpec{Version: 2, Kind: "data", DataLayout: "larger-v1"}, Operation: "job", Base: MaintenanceBase{Snapshot: 8}}
	for _, replay := range []bool{false, true} {
		for _, layout := range []string{"", "other", "larger-v1"} {
			b, _ := json.Marshal(map[string]any{"Kind": "data", "Operation": "job", "Before": 8, "After": 9, "Replayed": replay, "DataLayout": layout})
			_, e := maintenanceResult(j, b, "")
			if (e == nil) != (layout == "larger-v1") {
				t.Fatal("layout result binding", replay, layout, e)
			}
		}
	}
}

func TestMaintenanceSpecification(t *testing.T) {
	for _, s := range []MaintenanceSpec{{1, "data", 0, 0, ""}, {1, "data", 2, 15, ""}, {1, "bucket-manifests", 0, 0, ""}, {2, "data", 0, 0, "larger-v1"}, {2, "manifests", 0, 0, ""}, {3, "data", 0, 0, "larger-v2"}, {4, "data", 0, 0, "postings-v1"}, {5, "data", 0, 0, "postings-sorted-v1"}, {6, "data", 0, 0, "postings-sorted-v2"}, {7, "data", 0, 0, "occurrences-v1"}} {
		if !s.valid() {
			t.Fatalf("valid spec rejected: %+v", s)
		}
	}
	for _, s := range []MaintenanceSpec{{7, "data", 1, 0, "occurrences-v1"}, {7, "data", 0, 0, "postings-v1"}, {7, "manifests", 0, 0, "occurrences-v1"}, {}, {2, "data", 0, 0, ""}, {1, "manifests", 0, 0, ""}, {1, "data", -1, 0, ""}, {1, "data", 0, -1, ""}, {1, "bucket-manifests", 1, 0, ""}, {1, "bucket-manifests", 0, 1, ""}, {1, "data", 0, 0, "larger-v1"}, {2, "data", 1, 0, "larger-v1"}, {2, "data", 0, 1, "larger-v1"}, {2, "data", 0, 0, "unknown"}, {2, "manifests", 0, 0, "larger-v1"}, {3, "data", 0, 0, "larger-v1"}, {3, "data", 1, 0, "larger-v2"}, {3, "manifests", 0, 0, ""}, {4, "data", 1, 0, "postings-v1"}, {4, "data", 0, 0, "larger-v2"}, {4, "manifests", 0, 0, "postings-v1"}} {
		if s.valid() {
			t.Fatalf("invalid spec accepted: %+v", s)
		}
	}
	op := maintenanceOperation("namespace", "scope", 9223372036854775807)
	if len(op) > 100 || op == maintenanceOperation("other", "scope", 9223372036854775807) || op == maintenanceOperation("namespace", "other", 9223372036854775807) || op == maintenanceOperation("namespace", "scope", 1) {
		t.Fatal("operation binding", op)
	}
}

func TestMaintenanceAttemptTimeoutIsReplayBound(t *testing.T) {
	if got := maintenanceAttemptTimeout(MaintenanceSpec{Version: 7, Kind: "data", DataLayout: "occurrences-v1"}); got != 2*time.Minute {
		t.Fatal(got)
	}
	if got := maintenanceAttemptTimeout(MaintenanceSpec{Version: 3, Kind: "data", DataLayout: "larger-v2"}); got != 30*time.Second {
		t.Fatal(got)
	}
	if got := maintenanceAttemptTimeout(MaintenanceSpec{Version: 4, Kind: "data", DataLayout: "postings-v1"}); got != 2*time.Minute {
		t.Fatal(got)
	}
	if got := maintenanceAttemptTimeout(MaintenanceSpec{Version: 5, Kind: "data", DataLayout: "postings-sorted-v1"}); got != 5*time.Minute {
		t.Fatal(got)
	}
	if got := maintenanceAttemptTimeout(MaintenanceSpec{Version: 6, Kind: "data", DataLayout: "postings-sorted-v2"}); got != 10*time.Minute {
		t.Fatal(got)
	}
	for _, spec := range []MaintenanceSpec{{Version: 1, Kind: "data"}, {Version: 2, Kind: "data", DataLayout: "larger-v1"}, {Version: 2, Kind: "manifests"}} {
		if got := maintenanceAttemptTimeout(spec); got != 10*time.Second {
			t.Fatal(spec, got)
		}
	}
}

func TestMaintenanceOutputBudget(t *testing.T) {
	b := maintenanceOutput{limit: 16}
	if n, e := b.Write([]byte(strings.Repeat("a", 16))); n != 16 || e != nil {
		t.Fatal(n, e)
	}
	if n, e := b.Write([]byte("b")); n != 0 || e == nil || b.Len() != 16 {
		t.Fatal("output overflow not refused", n, e)
	}
	c := maintenanceOutput{limit: 16}
	if _, e := io.Copy(&c, struct{ io.Reader }{strings.NewReader(strings.Repeat("x", 17))}); e == nil || c.Len() > 16 {
		t.Fatal("io.Copy bypassed output budget", e)
	}
}
