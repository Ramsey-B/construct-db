package distributed

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestNativeAccountTrapOracle(t *testing.T) {
	p := &probe{prefix: "lake.fixture"}
	v := map[string]int64{"raw": 1, "items": 2}
	// Independent small reference join: each source points at a hot-slice row.
	// Changing hot n=2 affects references from ALL cold slices, not just itself.
	type record struct{ account, owner string }
	for _, parts := range []int{1, 16} {
		rows := map[string]record{}
		for s := 0; s < parts; s++ {
			for n := 0; n < nativeSliceRows; n++ {
				row := record{"acct", fmt.Sprintf("r-0000-%04d", n)}
				if s == 0 && n == 2 {
					row = record{"wrong-account", "r-0000-0000"}
				}
				rows[fmt.Sprintf("r-%04d-%04d", s, n)] = row
			}
		}
		matched := 0
		for _, row := range rows {
			if target, ok := rows[row.owner]; ok && target.account == row.account {
				matched++
			}
		}
		for _, q := range p.nativeQueries(v, parts) {
			if q.name == "native_broad_owner_join" && q.want != fmt.Sprintf(`[["a",%d],["b",1]]`, matched) {
				t.Fatal("account-trap oracle disagrees", parts, matched, q.want)
			}
		}
	}
}

func TestNativeScanMetricEvidenceRequired(t *testing.T) {
	for _, tc := range []struct {
		raw string
		ok  bool
	}{
		{`{}`, false}, {`{"0":{"dataFiles":{"total":1}}}`, false},
		{`{"0":{"dataFiles":{"total":1},"dataManifests":{"total":1},"skippedDataManifests":{"total":5}}}`, true},
		{`{"0":{"dataFiles":{"total":-1},"dataManifests":{"total":1},"skippedDataManifests":{"total":5}}}`, false},
	} {
		e := NativeQueryEvidence{}
		e.Profile.SplitSourceMetrics = []json.RawMessage{json.RawMessage(tc.raw)}
		if err := nativeScanCounters(&e); (err == nil) != tc.ok {
			t.Fatal(tc, err)
		}
		if tc.ok && (e.ScanFiles != 1 || e.ScannedManifests != 1 || e.SkippedManifests != 5) {
			t.Fatal(e)
		}
	}
}
func TestNativeProjectionAvoidsIntermediateJSONSerialization(t *testing.T) {
	p := &probe{prefix: "lake.fixture"}
	v := map[string]int64{"raw": 1}
	for _, q := range []string{p.nativeProjection(v, "true"), p.projection(v)} {
		if !strings.Contains(q, "json_parse(r.body)") || strings.Contains(q, "json_extract(r.body,'$.items')") {
			t.Fatal("lossy intermediate array serialization restored")
		}
	}
}

func TestNativeSeedBounds(t *testing.T) {
	for _, pair := range [][2]int{{-1, 1}, {2, 1}, {0, 32}, {127, 128}} {
		if _, err := nativeSeed(pair[0], pair[1]); err == nil {
			t.Fatal("unbounded seed", pair)
		}
	}
	if q, err := nativeSeed(96, 127); err != nil || len(q) > 1800 {
		t.Fatal(err, len(q))
	}
}
func TestNativeQuerySizeAndExactOracle(t *testing.T) {
	p := &probe{prefix: "lake.dq_test"}
	v := map[string]int64{"raw": 1, "items": 2}
	first := p.nativeQueries(v, 1)
	for _, n := range []int{16, 128, 1000000} {
		for i, q := range p.nativeQueries(v, n) {
			if q.sql != first[i].sql || strings.Contains(q.sql, "UNION") {
				t.Fatal("SQL expanded with partition count")
			}
		}
	}
	if nativeMoney(1) != "18014398509481986.02" || nativeMoney(128) != "18014398509482144.77" {
		t.Fatal("inexact money oracle", nativeMoney(128))
	}
}
