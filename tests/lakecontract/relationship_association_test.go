package lakecontract

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
)

// Exercise discovery and full-population measurements through HTTP and actual
// bucket snapshots. This does not label the legacy automatic-use policy fixed.
func TestLakeNonIDRelationshipMeasurement(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	write := func(col, field string, values []string) collectionapi.Schema {
		var after []collectionapi.After
		for i, v := range values {
			raw, _ := json.Marshal(map[string]string{field: v})
			m := h.write("primary", col, fmt.Sprint(i), string(raw), false)
			after = append(after, collectionapi.After{RecordID: m.id, OperationID: m.op})
		}
		return h.ready("primary", col, after)
	}
	l := write("sites", "region", []string{"west", "west", "east", "east"})
	r := write("services", "deploymentZone", []string{"west", "west", "west", "east", "east", "east"})
	var lf string
	for _, f := range h.fields("primary", "sites", l) {
		if f.Path == `$["region"]` {
			lf = f.ID
		}
	}
	b := h.expect("primary", "sites", "POST", "/fields/"+lf+"/relationships/search", schemacatalog.RelationshipSearch{Generation: l.Generation, Limit: 32}, "", 200)
	var page schemacatalog.RelationshipPage
	if err := json.Unmarshal(b, &page); err != nil || len(page.Candidates) != 1 {
		t.Fatal(string(b), err)
	}
	p := page.Candidates[0]
	if p.Right.Collection != "services" {
		t.Fatal(p)
	}
	d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "sites", Generation: l.Generation}, Right: schemacatalog.RelationEndpoint{Collection: "services", Generation: r.Generation}, Pairs: []schemacatalog.RelationPair{{Left: p.Left.FieldID, Right: p.Right.FieldID, Type: "string"}}}
	validate := func(pairs, largest string, share, rightCoverage float64) collectionapi.RelationshipValidation {
		t.Helper()
		b := h.expect("primary", "sites", "POST", "/relationships/validate", collectionapi.RelationshipValidationRequest{Definition: d}, "", 200)
		var v collectionapi.RelationshipValidation
		if err := json.Unmarshal(b, &v); err != nil {
			t.Fatal(err)
		}
		m := v.Measurement
		if v.Evidence.JoinPairs != pairs || v.Evidence.MaxKeyJoinPairs != largest || m == nil || m.Version != "relationship-measurement-v2" || m.MatchedKeyMultiplicity != "many_to_many_or_mixed_per_key" || m.LargestKeyPairShare == nil || *m.LargestKeyPairShare != share || *m.RightKeyedRecordCoverage != rightCoverage || m.LeftSource != l.Source || m.RightSource != r.Source {
			t.Fatal(string(b))
		}
		return v
	}
	validate("12", "6", 0.5, 1)
	if v := validate("12", "6", 0.5, 1); v.Cache != "hit" {
		t.Fatal("did not reuse source-bound evidence", v)
	}
	// Replacing one key makes overlap partial; measurements must not reuse the
	// old source and must not require a unique target to describe the association.
	r = write("services", "deploymentZone", []string{"north", "west", "west", "east", "east", "east"})
	d.Right.Generation = r.Generation
	validate("10", "6", 0.6, 5.0/6)
	h.close()
	h.open()
	if v := validate("10", "6", 0.6, 5.0/6); v.Cache != "hit" {
		t.Fatal("lost restart evidence", v)
	}
	t.Log("non-ID differently named many-to-many candidate; exact HTTP measurements, source cache, partial-overlap replacement and restart pass")
}
