package lakecontract

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeArrayRelationships(t *testing.T)          { runArrayRelationships(t, false) }
func TestLakeArrayRelationshipsProjected(t *testing.T) { runArrayRelationships(t, true) }
func runArrayRelationships(t *testing.T, projected bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, store, a, _ := queueFixture(t)
	if projected {
		var e error
		store, e = store.WithScalarProjections(16)
		if e != nil {
			t.Fatal(e)
		}
		a, e = lakerecords.NewAdmission(db, store, warehouse)
		if e != nil {
			t.Fatal(e)
		}
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	docs := map[string]map[string]string{
		"bundles": {
			"a":       ` { "cost":10,"kind":"one","groups":[{"account":"x","items":[{"sku":"p","v":1,"enabled":false},{"sku":"q","v":2,"enabled":true},{"sku":"q","v":2,"enabled":true}],"other":[{"sku":"p"}]}] } `,
			"b":       `{"cost":20,"kind":"one","groups":[{"account":"x","items":[{"sku":"p","v":2,"enabled":true}]}]}`,
			"c":       `{"cost":30,"kind":"two","groups":[{"account":"y","items":[{"sku":"q","v":9007199254740993,"enabled":true}]}]}`,
			"empty":   `{"cost":40,"groups":[{"account":"x","items":[]}]}`,
			"null":    `{"cost":50,"groups":null}`,
			"missing": `{"cost":60}`,
			"no-key":  `{"cost":70,"groups":[{"account":"x","items":[{"sku":null,"v":2}]}]}`,
		},
		"catalog": {
			"r1": `{"account":"x","variants":[{"sku":"p","v":2,"enabled":true},{"sku":"q","v":1,"enabled":true}]}`,
			"r2": `{"account":"x","variants":[{"sku":"q","v":2,"enabled":false},{"sku":"q","v":2,"enabled":false}]}`,
			"r3": `{"account":"y","variants":[{"sku":"q","v":9007199254740993,"enabled":true}]}`,
			"r4": `{"account":"x","variants":[{"sku":"q","v":9007199254740993,"enabled":true}]}`,
		},
		"roots":   {"r": `[{"account":"x","sku":"q","v":2},{"account":"x","sku":"q","v":2}]`},
		"scalars": {"r": `{"account":"x","sku":"q","v":2}`},
	}
	gens := map[string]collectionapi.Schema{}
	fields := map[string]map[string]string{}
	for _, col := range []string{"bundles", "catalog", "roots", "scalars"} {
		after := []collectionapi.After{}
		for id, raw := range docs[col] {
			m := h.write("primary", col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		gens[col] = h.ready("primary", col, after)
		fields[col] = map[string]string{}
		for _, f := range h.fields("primary", col, gens[col]) {
			fields[col][f.Path] = f.ID
		}
	}
	leftPaths := []string{`$["groups"][]["account"]`, `$["groups"][]["items"][]["sku"]`, `$["groups"][]["items"][]["v"]`}
	makeDefinition := func(right string) schemacatalog.RelationDefinition {
		rp := []string{`$["account"]`, `$["variants"][]["sku"]`, `$["variants"][]["v"]`}
		if right == "roots" {
			rp = []string{`$[]["account"]`, `$[]["sku"]`, `$[]["v"]`}
		}
		if right == "scalars" {
			rp = []string{`$["account"]`, `$["sku"]`, `$["v"]`}
		}
		d := schemacatalog.RelationDefinition{KeyMode: schemacatalog.ElementTupleV1, Left: schemacatalog.RelationEndpoint{Collection: "bundles", Generation: gens["bundles"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: right, Generation: gens[right].Generation}}
		for i, p := range leftPaths {
			typ := "string"
			if i == 2 {
				typ = "integer"
			}
			d.Pairs = append(d.Pairs, schemacatalog.RelationPair{Left: fields["bundles"][p], Right: fields[right][rp[i]], Type: typ})
		}
		return d
	}
	query := func(q collectionapi.Query, ids []string, sum string) {
		t.Helper()
		b := h.expect("primary", "bundles", "POST", "/queries/execute", q, "", 200)
		var out collectionapi.Result
		if json.Unmarshal(b, &out) != nil || !out.Complete || out.Count != int64(len(ids)) {
			t.Fatal("parent count", string(b), ids)
		}
		if q.Plan.Mode == "records" {
			want, got := map[string]string{}, map[string]string{}
			col := "bundles"
			if q.Plan.Output == "right" {
				col = q.Plan.Relation
			}
			for _, id := range ids {
				want[id] = docs[col][id]
			}
			for _, r := range out.Records {
				got[r.ID] = r.Raw
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("raw oracle", got, want)
			}
		}
		if sum != "" && (out.Sum == nil || *out.Sum != sum) {
			t.Fatal("sum oracle", string(b), sum)
		}
	}
	var q collectionapi.Query
	for _, right := range []string{"catalog", "roots", "scalars"} {
		d := makeDefinition(right)
		h.metadata("primary", "PUT", "relationships/"+right, schemacatalog.RelationWrite{Definition: d}, 200)
		h.metadata("primary", "POST", "relationships/"+right+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
		current := collectionapi.Query{Generation: gens["bundles"].Generation, RightGeneration: gens[right].Generation, RelationshipRevision: 2, Plan: queryspec.Plan{Collection: "bundles", Relation: right, Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
		want := []string{"a"}
		if right == "catalog" {
			want = []string{"a", "b", "c"}
			q = current
		}
		query(current, want, "")
		current.Plan.Output = "right"
		rightIDs := []string{"r"}
		if right == "catalog" {
			rightIDs = []string{"r1", "r2", "r3"}
		}
		query(current, rightIDs, "")
		b := h.expect("primary", "bundles", "POST", "/relationships/validate", collectionapi.RelationshipValidationRequest{Definition: d}, "", 200)
		var evidence collectionapi.RelationshipValidation
		if json.Unmarshal(b, &evidence) != nil || evidence.Evidence.Algorithm != "exact_parent_key_memberships_v1" || evidence.Evidence.Left.Records != 7 || evidence.Evidence.Left.KeyedRecords != 3 || evidence.Evidence.Left.KeyMemberships != 4 {
			t.Fatal("compound array evidence", string(b))
		}
	}
	q.Plan.Mode = "sum"
	q.Plan.SumField = fields["bundles"][`$["cost"]`]
	query(q, []string{"a", "b", "c"}, "60")
	grouped := q
	grouped.Plan.GroupBy = []string{fields["bundles"][`$["kind"]`]}
	gb := h.expect("primary", "bundles", "POST", "/queries/execute", grouped, "", 200)
	var groupedResult collectionapi.Result
	var groups []lakerecords.QueryGroup
	if json.Unmarshal(gb, &groupedResult) != nil || json.Unmarshal(groupedResult.Groups, &groups) != nil || len(groups) != 2 || groupedResult.Count != 3 {
		t.Fatal("group oracle", string(gb))
	}
	for _, g := range groups {
		wantCount := int64(1)
		if string(g.Keys[0].Value) == `"one"` {
			wantCount = 2
		} else if string(g.Keys[0].Value) != `"two"` {
			t.Fatal(g)
		}
		if g.Count != wantCount || g.Sum == nil || *g.Sum != "30" {
			t.Fatal("grouped parent oracle", g)
		}
	}
	q.Plan.Predicates = []queryspec.Predicate{{Side: "left", Field: fields["bundles"][`$["groups"][]["items"][]["enabled"]`], Op: "eq", Value: json.RawMessage(`true`)}, {Side: "right", Field: fields["catalog"][`$["variants"][]["enabled"]`], Op: "eq", Value: json.RawMessage(`true`)}}
	query(q, []string{"b", "c"}, "50") // a has individually matching values, but no matching tuple with these filters
	q.Plan.Mode = "records"
	q.Plan.SumField = ""
	query(q, []string{"b", "c"}, "")
	q.Plan.Predicates = append(q.Plan.Predicates, queryspec.Predicate{Side: "left", Field: fields["bundles"][`$["groups"][]["other"][]["sku"]`], Op: "eq", Value: json.RawMessage(`"p"`)})
	h.expect("primary", "bundles", "POST", "/queries/execute", q, "", 422)
	q.Plan.Predicates = q.Plan.Predicates[:2]
	h.close()
	h.open()
	query(q, []string{"b", "c"}, "")
	m := h.write("primary", "bundles", "b", `{"cost":20,"kind":"one","groups":[{"account":"x","items":[{"sku":"p","v":1,"enabled":true}]}]}`, false)
	gens["bundles"] = h.ready("primary", "bundles", []collectionapi.After{{RecordID: "b", OperationID: m.op}})
	h.expect("primary", "bundles", "POST", "/queries/execute", q, "", 409)
	q.Generation = gens["bundles"].Generation
	query(q, []string{"c"}, "")
	m = h.write("primary", "bundles", "b", `{"cost":20,"groups":[{"account":"x","items":[{"sku":"p","v":"wrong-type","enabled":true}]}]}`, false)
	gens["bundles"] = h.ready("primary", "bundles", []collectionapi.After{{RecordID: "b", OperationID: m.op}})
	q.Generation = gens["bundles"].Generation
	h.expect("primary", "bundles", "POST", "/queries/execute", q, "", 422)
	m = h.write("primary", "bundles", "b", "", true)
	gens["bundles"] = h.ready("primary", "bundles", []collectionapi.After{{RecordID: "b", OperationID: m.op}})
	q.Generation = gens["bundles"].Generation
	query(q, []string{"c"}, "")
	m = h.write("primary", "catalog", "r3", "", true)
	gens["catalog"] = h.ready("primary", "catalog", []collectionapi.After{{RecordID: "r3", OperationID: m.op}})
	q.RightGeneration = gens["catalog"].Generation
	query(q, []string{}, "")
	h.metadata("primary", "POST", "relationships/catalog/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 200)
	h.expect("primary", "bundles", "POST", "/queries/execute", q, "", 409)
	t.Log("nested/ancestor compound keys, root and scalar endpoints, duplicate/null/empty handling, tuple-correlated filters, parent raw/count/sum, sibling refusal, mutation/delete/restart/revocation pass")
}
