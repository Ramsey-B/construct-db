package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func subtreeSummary(t *testing.T, raw string) jsonprofile.Summary {
	t.Helper()
	p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "id", Snapshot: "1"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Observe([]byte(raw))
	return p.Summary()
}

func subtreeLayout(t *testing.T) scalarProjection {
	t.Helper()
	return scalarProjection{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, {Path: []string{"n"}, Type: "integer"}}}
}

func TestSubtreeRegistryAndSelection(t *testing.T) {
	p := subtreeLayout(t)
	wire, _ := json.Marshal([]scalarProjection{p})
	layout, err := decodeProjections(string(wire))
	if err != nil || len(layout) != 1 {
		t.Fatal(layout, err)
	}
	// The pre-extension decoder disallowed unknown fields. Its exact struct
	// shape must reject this entry before a legacy writer reaches MERGE.
	var legacy []struct {
		Alias string   `json:"alias"`
		Path  []string `json:"path"`
		Type  string   `json:"type"`
	}
	decoder := json.NewDecoder(strings.NewReader(string(wire)))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&legacy) == nil {
		t.Fatal("legacy writer fence absent")
	}
	f := p.Fields[0]
	f.Nested = [][]string{}
	if !p.CoversSubtree([]QueryField{f}) {
		t.Fatal("nil/empty nested ancestry differs")
	}
	f.Array = []string{}
	if p.CoversSubtree([]QueryField{f}) {
		t.Fatal("root array confused with named array")
	}
	copy := queryspec.CloneProjectionLayout(layout)
	copy[0].Fields[0].Array[0] = "changed"
	copy[0].Fields[0].Path[0] = "changed"
	if layout[0].Fields[0].Array[0] != "a" || layout[0].Fields[0].Path[0] != "x" {
		t.Fatal("mutable fields escaped")
	}
	for _, mutate := range []func(*scalarProjection){
		func(p *scalarProjection) { p.Fields = nil },
		func(p *scalarProjection) { p.Path = []string{"bad"} },
		func(p *scalarProjection) { p.Fields = append(p.Fields, p.Fields[0]) },
		func(p *scalarProjection) { p.Fields[0].Type = "number" },
		func(p *scalarProjection) { p.Type = "string" },
	} {
		p := subtreeLayout(t)
		mutate(&p)
		b, _ := json.Marshal([]scalarProjection{p})
		if _, err := decodeProjections(string(b)); err == nil {
			t.Fatal("invalid registry accepted", string(b))
		}
	}
	raw := `{"n":9007199254740993,"a":[{"x":"yes","payload":"` + strings.Repeat("z", 65536) + `"}]}`
	selected := selectSubtreeFields([]jsonprofile.Summary{subtreeSummary(t, raw)})
	if len(selected) != 2 {
		t.Fatal("large payload selected or useful leaves missing", selected)
	}
	for _, raw := range []string{`{"a":[{"x":"no","x":"yes"}]}`, `{"a":true}`, `{"n":1.0}`, `{"a":[{"x":"` + strings.Repeat("z", maxSubtreeBytes+1) + `"}]}`} {
		state, value := projectSubtree([]byte(raw), p, subtreeSummary(t, raw))
		if state != 0 || value != nil {
			t.Fatal("unsafe/oversized evidence promoted", state)
		}
	}
}

func subtreeInput(t *testing.T, db *sql.DB, p scalarProjection) (Mutation, jsonprofile.Summary) {
	t.Helper()
	raw := ` {"n":9007199254740993,"a":[{"x":"yes","payload":"discard"},{"x":"yes"}]} `
	summary := subtreeSummary(t, raw)
	state, value := projectSubtree([]byte(raw), p, summary)
	if state != 4 {
		t.Fatal("missing proof", state)
	}
	profile, _ := json.Marshal(summary)
	_, err := db.Exec(`DELETE FROM input; INSERT INTO input(tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete,p_0001,p_0001_s) VALUES ('t','c','id',1,'op',false,encode(?),sha256(encode(?)),?,false,?,?)`, raw, raw, profile, value, state)
	if err != nil {
		t.Fatal(err)
	}
	q := querySQL{}
	proof := q.projectionProof(p, "")
	if _, err = db.Exec("UPDATE input SET p_0001_h="+proof, q.args...); err != nil {
		t.Fatal(err)
	}
	return Mutation{Key: jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, RecordID: "id"}, OperationID: "op", Raw: []byte(raw)}, summary
}

func subtreeCompiled(t *testing.T, p scalarProjection, ready bool, mode string, prepared ...string) (querySQL, QueryCut, QueryPlan) {
	t.Helper()
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: map[string]QueryField{"x": p.Fields[0], "n": p.Fields[1]}}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {projections: []scalarProjection{p}}}, projectedReady: map[string]bool{"left": ready}}
	if len(prepared) != 0 {
		cut.projectionStages = map[string]string{"left": prepared[0]}
	}
	plan := QueryPlan{Collection: "c", Output: "left", Mode: mode, Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}}}
	if mode == "sum" {
		plan.SumField = "n"
	}
	q, err := compileLakeQuery(cut, cat, plan, QueryLimits{10, 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	q.text = strings.ReplaceAll(q.text, emptyQueryTable, "input")
	for i := range q.checks {
		q.checks[i].text = strings.ReplaceAll(q.checks[i].text, emptyQueryTable, "input")
	}
	return q, cut, plan
}

func TestSubtreeExecutionAndProofs(t *testing.T) {
	db := stageTestDB(t)
	if _, err := db.Exec("ALTER TABLE input ADD COLUMN p_0001 VARCHAR; ALTER TABLE input ADD COLUMN p_0001_s INTEGER; ALTER TABLE input ADD COLUMN p_0001_h VARCHAR"); err != nil {
		t.Fatal(err)
	}
	p := subtreeLayout(t)
	m, summary := subtreeInput(t, db, p)
	if err := verifyProjections(context.Background(), db, "input", []scalarProjection{p}, []Mutation{m}, map[string]jsonprofile.Summary{"id": summary}); err != nil {
		t.Fatal("Go/SQL proof disagreement", err)
	}
	for _, mode := range []string{"count", "sum", "records"} {
		q, cut, plan := subtreeCompiled(t, p, true, mode)
		out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20})
		if err != nil || !out.Complete || out.Count != 1 || out.Strategy != "pinned_compact_subtree" {
			t.Fatal(out, err)
		}
		if mode == "sum" && (out.Sum == nil || *out.Sum != "9007199254740993") {
			t.Fatal("multiplied/rounded sum", out.Sum)
		}
		if mode == "records" && (len(out.Records) != 1 || out.Records[0].Raw != string(m.Raw)) {
			t.Fatal("projection returned instead of original", out)
		}
	}
	for _, mutation := range []string{
		"UPDATE input SET p_0001_h='bad'", "UPDATE input SET revision=2", "UPDATE input SET operation_id='new'", "UPDATE input SET content_hash=repeat('a',64)",
		"UPDATE input SET tenant_id='wrong'", "UPDATE input SET collection_id='wrong'", "UPDATE input SET p_0001='{}'", "UPDATE input SET p_0001_s=0", "UPDATE input SET p_0001_s=NULL", "UPDATE input SET deleted=true", "INSERT INTO input SELECT * FROM input",
	} {
		subtreeInput(t, db, p)
		if _, err := db.Exec(mutation); err != nil {
			t.Fatal(err)
		}
		q, cut, plan := subtreeCompiled(t, p, true, "count")
		out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20})
		if !errors.Is(err, ErrQueryCoverage) || out.Complete {
			t.Fatalf("%s: %+v %v", mutation, out, err)
		}
	}
	// An uncovered source uses the original path rather than an empty subset.
	subtreeInput(t, db, p)
	if _, err := db.Exec("UPDATE input SET p_0001=NULL,p_0001_s=NULL,p_0001_h=NULL"); err != nil {
		t.Fatal(err)
	}
	q, cut, plan := subtreeCompiled(t, p, false, "count")
	if out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20}); err != nil || out.Count != 1 || out.Strategy != "pinned_raw_json" {
		t.Fatal(out, err)
	}
	// A covered aggregate cannot reference original payload/profile columns.
	subtreeInput(t, db, p)
	if _, err := db.Exec("ALTER TABLE input DROP COLUMN raw_bytes; ALTER TABLE input DROP COLUMN profile_json"); err != nil {
		t.Fatal(err)
	}
	q, cut, plan = subtreeCompiled(t, p, true, "sum")
	if out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 1 << 20}); err != nil || out.Count != 1 {
		t.Fatal("hidden original scan", out, err)
	}
}

func TestSubtreeProofEncoding(t *testing.T) {
	db := stageTestDB(t)
	parts := []string{"", "a:b", "é", "東京", "000", "\x00"}
	var encoded string
	for _, p := range parts {
		encoded += fmt.Sprintf("%d:%s", len(p), p)
	}
	var got string
	if err := db.QueryRow("SELECT sha256(encode(?))", encoded).Scan(&got); err != nil || got != subtreeProof(parts...) {
		t.Fatal(got, err)
	}
	if subtreeProof("a", "bc") == subtreeProof("ab", "c") {
		t.Fatal("ambiguous encoding")
	}
}
