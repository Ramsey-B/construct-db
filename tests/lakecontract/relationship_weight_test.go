package lakecontract

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
)

// No signatures, mappings or collection pairs are installed. All evidence is
// produced by background inference from HTTP writes to the real bucket path.
func TestLakeWeightedRelationships(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	doc := func(first, distinct, repeat int) string {
		values := []string{}
		for i := 0; i < distinct; i++ {
			for j := 0; j < repeat; j++ {
				values = append(values, fmt.Sprintf("token-%04d", first+i))
			}
		}
		b, _ := json.Marshal(map[string]any{"q": values, "status": "active", "enabled": true})
		return string(b)
	}
	var anchor collectionapi.Schema
	put := func(tenant, col, raw string, del bool) {
		t.Helper()
		m := h.write(tenant, col, "r", raw, del)
		g := h.ready(tenant, col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
		if tenant == "primary" && col == "anchor" {
			anchor = g
		}
	}
	// Insert a noisy field first. Its 80 shared values must not outrank the
	// 64/64 subset merely because it has more matches or an earlier catalog ID.
	put("primary", "scope_a", doc(48, 128, 1), false)
	put("primary", "scope_z", doc(0, 64, 1), false)
	put("primary", "scope_m", doc(0, 8, 1), false)
	put("primary", "scope_y", doc(0, 64, 20), false)
	put("primary", "anchor", doc(0, 128, 1), false)
	put("other", "invisible", doc(0, 128, 1), false)
	fields := map[string]string{}
	for _, f := range h.fields("primary", "anchor", anchor) {
		fields[f.Path] = f.ID
	}
	search := func(path string, limit int) schemacatalog.RelationshipPage {
		t.Helper()
		b := h.expect("primary", "anchor", "POST", "/fields/"+fields[path]+"/relationships/search", schemacatalog.RelationshipSearch{Generation: anchor.Generation, Limit: limit}, "", 200)
		var p schemacatalog.RelationshipPage
		if json.Unmarshal(b, &p) != nil || p.RankingScope != "retrieved_candidates_only" || p.DataFreshness != "not_checked_against_candidate_data" || p.Multiplicity != "not_measured" || strings.Contains(string(b), "token-") || strings.Contains(string(b), `"hashes"`) {
			t.Fatal("ranking scope, validation status or privacy", string(b))
		}
		return p
	}
	check := func() {
		t.Helper()
		p := search(`$["q"][]`, 32)
		if !p.Eligible || p.Truncated || len(p.Candidates) != 4 {
			t.Fatal(p)
		}
		// Independent set arithmetic, not a call to the production ranker.
		for i, want := range []struct {
			col     string
			score   float64
			matches int
		}{
			{"scope_y", .8, 64}, {"scope_z", .8, 64},
			{"scope_a", (80.0 / 128) * (80.0 / 96), 80}, {"scope_m", 1.0 / 3, 8},
		} {
			c := p.Candidates[i]
			if c.Right.Collection != want.col || c.State != "proposed" || c.Executable || c.Evidence.Matched != want.matches || c.Weight.Algorithm != schemacatalog.RelationshipWeightVersion || math.Abs(c.Weight.Score-want.score) > 1e-12 {
				t.Fatal("weighted ordering/oracle/authority", c, want)
			}
		}
		if p.Candidates[0].Right.Cardinality.EligibleOccurrences != 1280 || p.Candidates[1].Right.Cardinality.EligibleOccurrences != 64 {
			t.Fatal("repetition fixture not exercised", p)
		}
		p = search(`$["q"][]`, 1)
		if !p.Truncated || len(p.Candidates) != 1 || p.Candidates[0].Right.Collection != "scope_y" {
			t.Fatal("limit applied before ranking or hidden truncation", p)
		}
		for _, path := range []string{`$["status"]`, `$["enabled"]`} {
			if p := search(path, 32); p.Eligible || len(p.Candidates) != 0 {
				t.Fatal("global common-value trap", p)
			}
		}
	}
	check()
	h.close()
	h.open()
	check()
	put("primary", "scope_y", doc(1000, 64, 20), false)
	p := search(`$["q"][]`, 32)
	if len(p.Candidates) != 3 || p.Candidates[0].Right.Collection != "scope_z" {
		t.Fatal("old weight survived replacement", p)
	}
	put("primary", "scope_z", "", true)
	p = search(`$["q"][]`, 32)
	if len(p.Candidates) != 2 || p.Candidates[0].Right.Collection != "scope_a" {
		t.Fatal("old weight survived deletion", p)
	}
	t.Logf("weighted HTTP discovery: high-cardinality contained set beats lower-cardinality and noisier overlap; 20x repeats add no weight; deterministic ties, result limit, tenant isolation, restart, replace/delete pass; warehouse=%s", warehouse)
}
