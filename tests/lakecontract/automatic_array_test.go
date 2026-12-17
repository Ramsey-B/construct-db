package lakecontract

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeAutomaticArray(t *testing.T)          { runAutomaticArray(t, false, false) }
func TestLakeAutomaticArrayProjected(t *testing.T) { runAutomaticArray(t, true, true) }
func runAutomaticArray(t *testing.T, projected, arrayTarget bool) {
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
	member := schemacatalog.IdentityMember{Collection: "users", Path: []string{"id"}, Type: "string"}
	if arrayTarget {
		member.ArrayPaths = [][]string{{"aliases"}}
	}
	scopes := []schemacatalog.IdentityScope{{Tenant: "acceptance-primary", ID: "people", Members: []schemacatalog.IdentityMember{{Collection: "devices", ArrayPaths: [][]string{{"Device", "Users"}}, Path: []string{"id"}, Type: "string"}, member}}}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, automaticScopes: scopes}
	h.open()
	defer h.close()
	want := map[string]string{}
	user := func(i int) string {
		if arrayTarget {
			return fmt.Sprintf(`{"aliases":[{"id":"u%d"},{"id":"u%d"}]}`, i, i)
		}
		return fmt.Sprintf(`{"id":"u%d"}`, i)
	}
	gens := map[string]collectionapi.Schema{}
	fields := map[string]map[string]string{}
	for _, col := range []string{"devices", "users"} {
		after := []collectionapi.After{}
		for i := 0; i < 8; i++ {
			id := fmt.Sprint(i)
			raw := user(i)
			if col == "devices" {
				raw = fmt.Sprintf(` { "cost":%d,"Device":{"Users":[{"id":"u%d","active":false},{"id":"u%d","active":true},{"id":"u%d","active":true}]}} `, i+1, i, (i+1)%8, (i+1)%8)
				want[id] = raw
			}
			m := h.write("primary", col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		if col == "devices" {
			for id, raw := range map[string]string{"empty": `{"Device":{"Users":[]}}`, "null": `{"Device":{"Users":null}}`, "missing": `{}`} {
				m := h.write("primary", col, id, raw, false)
				after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
			}
		}
		gens[col] = h.ready("primary", col, after)
		fields[col] = map[string]string{}
		for _, f := range h.fields("primary", col, gens[col]) {
			fields[col][f.Path] = f.ID
		}
	}
	userPath := `$["id"]`
	if arrayTarget {
		userPath = `$["aliases"][]["id"]`
	}
	d := schemacatalog.RelationDefinition{KeyMode: schemacatalog.ElementTupleV1, Left: schemacatalog.RelationEndpoint{Collection: "devices", Generation: gens["devices"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "users", Generation: gens["users"].Generation}, Pairs: []schemacatalog.RelationPair{{Left: fields["devices"][`$["Device"]["Users"][]["id"]`], Right: fields["users"][userPath], Type: "string"}}}
	q := collectionapi.AutomaticQuery{Definition: d, Plan: queryspec.Plan{Collection: "devices", Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	call := func(q collectionapi.AutomaticQuery, status int) collectionapi.AutomaticResult {
		t.Helper()
		b := h.expect("primary", "devices", "POST", "/queries/automatic", q, "", status)
		var out collectionapi.AutomaticResult
		if status == 200 && (json.Unmarshal(b, &out) != nil || out.Policy != "host_identity_scope_exact_membership_reference_v1" || out.Scope != "people" || !out.Result.Complete || out.Result.Source != out.Validation.LeftSource || out.Result.RightSource != out.Validation.RightSource) {
			t.Fatal(string(b))
		}
		return out
	}
	out := call(q, 200)
	e := out.Validation.Evidence
	if out.Result.Count != 8 || e.Left.Records != 11 || e.Left.KeyedRecords != 8 || e.Left.KeyMemberships != 16 || e.Left.MatchedKeyMemberships != 16 || e.Left.DuplicateKeys != 8 || e.Left.MaxMultiplicity != 2 || e.Right.KeyMemberships != 8 || e.Right.DuplicateKeys != 0 || e.JoinPairs != "16" || !out.Validation.Assessment.LeftToRight {
		t.Fatal("membership oracle", out)
	}
	got := map[string]string{}
	for _, r := range out.Result.Records {
		got[r.ID] = r.Raw
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("raw oracle", got, want)
	}
	if call(q, 200).Validation.Cache != "hit" {
		t.Fatal("array evidence not cached")
	}
	sum := q
	sum.Plan.Mode = "sum"
	sum.Plan.SumField = fields["devices"][`$["cost"]`]
	out = call(sum, 200)
	if out.Result.Sum == nil || *out.Result.Sum != "36" {
		t.Fatal(out)
	}
	right := q
	right.Plan.Output = "right"
	if call(right, 200).Result.Count != 8 {
		t.Fatal("users multiplied")
	}
	filtered := q
	filtered.Plan.Predicates = []queryspec.Predicate{{Side: "left", Field: d.Pairs[0].Left, Op: "eq", Value: json.RawMessage(`"u0"`)}, {Side: "left", Field: fields["devices"][`$["Device"]["Users"][]["active"]`], Op: "eq", Value: json.RawMessage(`true`)}}
	out = call(filtered, 200)
	if out.Result.Count != 1 || out.Result.Records[0].ID != "7" {
		t.Fatal("element correlation", out)
	}
	change := func(col, id, raw string, deleted bool) {
		m := h.write("primary", col, id, raw, deleted)
		g := h.ready("primary", col, []collectionapi.After{{RecordID: id, OperationID: m.op}})
		if col == "devices" {
			q.Definition.Left.Generation = g.Generation
		} else {
			q.Definition.Right.Generation = g.Generation
		}
		gens[col] = g
	}
	old := q
	change("devices", "0", `{"cost":1,"Device":{"Users":[{"id":"u0"},{"id":"unknown"}]}}`, false)
	call(old, 409)
	call(q, 409)
	b := h.expect("primary", "devices", "POST", "/relationships/validate", collectionapi.RelationshipValidationRequest{Definition: q.Definition}, "", 200)
	var v collectionapi.RelationshipValidation
	if json.Unmarshal(b, &v) != nil || v.Evidence.Left.MatchedRecords != 8 || v.Evidence.Left.KeyMemberships != 16 || v.Evidence.Left.MatchedKeyMemberships != 15 || v.Assessment.LeftToRight {
		t.Fatal("partial membership hidden by matched parent", string(b))
	}
	change("devices", "0", want["0"], false)
	// Successful initial demand automatically refreshes the new source. Poll
	// persistence only, not the validation/query API that could compute it.
	deadline := time.Now().Add(16 * time.Second)
	for {
		var found bool
		err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM json_schema.validation_cache WHERE namespace=$1 AND tenant=$2 AND convert_from(identity,'UTF8')::jsonb->'Identity'->>'left_source'=$3 AND convert_from(identity,'UTF8')::jsonb->'Identity'->>'key_mode'=$4)`, warehouse, "acceptance-primary", gens["devices"].Source, schemacatalog.ElementTupleV1).Scan(&found)
		if err != nil {
			t.Fatal(err)
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("array prewarming failed")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if call(q, 200).Validation.Cache != "hit" {
		t.Fatal("background evidence not reused")
	}
	change("users", "duplicate", user(0), false)
	call(q, 409)
	change("users", "duplicate", "", true)
	call(q, 200)
	change("users", "1", "", true)
	call(q, 409)
	change("users", "1", user(1), false)
	call(q, 200)
	h.close()
	h.open()
	if call(q, 200).Validation.Cache != "hit" {
		t.Fatal("restart evidence lost")
	}
	// Scalar grants with the same leaf name must not cover an array field.
	h.close()
	h.automaticScopes[0].Members[0].ArrayPaths = nil
	h.open()
	call(q, 422)
	h.close()
	h.automaticScopes[0].Members[0].ArrayPaths = [][]string{{"Device", "Users"}}
	h.open()
	call(q, 200)
	h.expect("other", "devices", "POST", "/queries/automatic", q, "", 404)
	h.metadata("primary", "PUT", "relationships/explicit", schemacatalog.RelationWrite{Definition: q.Definition}, 200)
	call(q, 409)
	// Primitive [userA,userB] arrays are fields too: path is empty relative to
	// each element. The device/user pair fence must not affect this new pair.
	h.close()
	h.automaticScopes[0].Members = append(h.automaticScopes[0].Members, schemacatalog.IdentityMember{Collection: "sets", ArrayPaths: [][]string{{"Users"}}, Path: []string{}, Type: "string"})
	h.open()
	primitiveRaw := `{"Users":["u0","u0","u1","u2","u3","u4","u5","u6","u7"]}`
	m := h.write("primary", "sets", "one", primitiveRaw, false)
	g := h.ready("primary", "sets", []collectionapi.After{{RecordID: "one", OperationID: m.op}})
	var primitiveID string
	for _, f := range h.fields("primary", "sets", g) {
		if f.Path == `$["Users"][]` {
			primitiveID = f.ID
		}
	}
	pq := q
	pq.Definition.Left = schemacatalog.RelationEndpoint{Collection: "sets", Generation: g.Generation}
	pq.Definition.Pairs = []schemacatalog.RelationPair{{Left: primitiveID, Right: d.Pairs[0].Right, Type: "string"}}
	pq.Plan.Collection = "sets"
	pb := h.expect("primary", "sets", "POST", "/queries/automatic", pq, "", 200)
	var po collectionapi.AutomaticResult
	if json.Unmarshal(pb, &po) != nil || po.Result.Count != 1 || len(po.Result.Records) != 1 || po.Result.Records[0].Raw != primitiveRaw || po.Validation.Evidence.Left.KeyMemberships != 8 || po.Validation.Evidence.Left.DuplicateKeys != 0 {
		t.Fatal("primitive array oracle", string(pb))
	}
	t.Log("multiple users/device: exact parent versus membership oracles, partial coverage refusal, duplicate target refusal, filtering, mutation/delete, scope isolation, restart and automatic prewarming pass")
}
