package trinoapplication

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
	"jsonstorage/internal/schemacatalog"
)

// The exact same independently specified plans/answers used by both native
// adapters now go through HTTP writes, inferred fields, approved mappings and
// the public application query port. No physical tables or field IDs are seeded.
func TestApplicationQueryMatrix(t *testing.T) {
	f := applicationFixture(t)
	cat, records, cases := querytest.PlanFixture()
	names, fields, generations := map[string]string{}, map[string]map[string]string{}, map[string]collectionapi.Schema{}
	for _, name := range sortedKeys(records) {
		col := f.prefix + "_matrix_" + name
		names[name] = col
		var after []collectionapi.After
		for _, id := range sortedKeys(records[name]) {
			after = append(after, f.write(col, id, records[name][id]))
		}
		g, discovered := f.schema(col, after, records[name])
		if layout := os.Getenv("TRINO_APPLICATION_EXPECT_LAYOUT"); layout != "" {
			if layout != "raw" && layout != "projected" {
				t.Fatal("invalid expected layout", layout)
			}
			identity, _ := json.Marshal([]string{f.tenant, col})
			hash := sha256.Sum256(identity)
			// Read-only physical assertion, separate from the logical answer oracle.
			columns, err := f.engine.Query(f.ctx, fmt.Sprintf("SELECT column_name FROM lake.information_schema.columns WHERE table_schema='generic' AND table_name='c_%x' AND starts_with(column_name,'p_')", hash[:28]))
			if err != nil || (layout == "raw" && len(columns.Rows) != 0) || (layout == "projected" && len(columns.Rows) == 0) {
				t.Fatalf("%s layout %s: projection columns=%d err=%v", col, layout, len(columns.Rows), err)
			}
			t.Logf("%s: %s layout, %d derived scalar columns", col, layout, len(columns.Rows))
		}
		generations[name], fields[name] = g, map[string]string{}
		for logical, field := range cat.Collections[name].Fields {
			path := "$"
			appendPath := func(parts []string) {
				for _, key := range parts {
					b, _ := json.Marshal(key)
					path += "[" + string(b) + "]"
				}
			}
			chain, err := field.ArrayChain()
			if err != nil {
				t.Fatal(err)
			}
			for _, part := range chain {
				appendPath(part)
				path += "[]"
			}
			appendPath(field.Path)
			id := discovered[path]
			if id == "" {
				t.Fatalf("missing inferred field %s %s", name, path)
			}
			fields[name][logical] = id
		}
	}
	transform := func(col string, input *schemacatalog.KeyTransform) *schemacatalog.KeyTransform {
		if input == nil {
			return nil
		}
		out := *input
		out.Fields = append([]string(nil), input.Fields...)
		for i, id := range out.Fields {
			out.Fields[i] = fields[col][id]
		}
		return &out
	}
	for _, id := range sortedKeys(cat.Relations) {
		r := cat.Relations[id]
		d := schemacatalog.RelationDefinition{KeyMode: r.KeyMode, Left: schemacatalog.RelationEndpoint{Collection: names[r.Left], Generation: generations[r.Left].Generation}, Right: schemacatalog.RelationEndpoint{Collection: names[r.Right], Generation: generations[r.Right].Generation}}
		for _, pair := range r.Pairs {
			d.Pairs = append(d.Pairs, schemacatalog.RelationPair{Left: fields[r.Left][pair.Left], Right: fields[r.Right][pair.Right], LeftTransform: transform(r.Left, pair.LeftTransform), RightTransform: transform(r.Right, pair.RightTransform), Type: "string"})
		}
		path := "/relationships/" + f.prefix + "_" + id
		f.expect("", "PUT", path, schemacatalog.RelationWrite{Definition: d}, "", 200)
		f.expect("", "POST", path+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, "", 200)
	}
	bind := func(plan queryspec.Plan) (string, collectionapi.Query) {
		wire, _ := json.Marshal(plan)
		var p queryspec.Plan
		_ = json.Unmarshal(wire, &p)
		root, output := p.Collection, p.Collection
		sides := map[string]string{}
		q := collectionapi.Query{Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
		if p.Version == queryspec.JoinTreeV1 {
			cols := map[string]bool{root: true}
			for i, id := range p.Relations {
				r := cat.Relations[id]
				cols[r.Left], cols[r.Right] = true, true
				p.Relations[i] = f.prefix + "_" + id
				q.Relationships = append(q.Relationships, collectionapi.RelationshipVersion{ID: p.Relations[i], Revision: 2})
			}
			for _, name := range sortedKeys(cols) {
				sides[name] = name
				q.Collections = append(q.Collections, collectionapi.CollectionVersion{Collection: names[name], Generation: generations[name].Generation})
			}
			p.Collection, p.Output = names[root], names[p.Output]
		} else {
			if p.Relation != "" {
				r := cat.Relations[p.Relation]
				root = r.Left
				sides["left"], sides["right"] = r.Left, r.Right
				output = sides[p.Output]
				p.Relation = f.prefix + "_" + p.Relation
				q.RightGeneration = generations[r.Right].Generation
				q.RelationshipRevision = 2
			} else {
				sides["left"] = root
				p.Collection = names[root]
			}
			q.Generation = generations[root].Generation
			p.Collection = names[root]
		}
		translate := func(preds []queryspec.Predicate) {
			for i := range preds {
				name := sides[preds[i].Side]
				preds[i].Field = fields[name][preds[i].Field]
				if p.Version == queryspec.JoinTreeV1 {
					preds[i].Side = names[name]
				}
			}
		}
		translate(p.Predicates)
		for i := range p.AnyOf {
			translate(p.AnyOf[i].Predicates)
		}
		if p.SumField != "" {
			p.SumField = fields[output][p.SumField]
		}
		for i, id := range p.GroupBy {
			p.GroupBy[i] = fields[output][id]
		}
		q.Plan = p
		return names[root], q
	}
	var snapshotQuery collectionapi.Query
	var snapshot collectionapi.Result
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			f := f
			f.t = t
			var before map[string]struct{}
			if os.Getenv("TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR") == "trino" {
				before = f.remoteReads()
			}
			col, q := bind(tc.Plan)
			var out collectionapi.Result
			if json.Unmarshal(f.expect(col, "POST", "/queries/execute", q, "", 200), &out) != nil || !out.Complete || out.Count != tc.Count || len(out.ExecutedQueries) != 1 {
				t.Fatal("answer/trace", out)
			}
			if os.Getenv("TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR") == "trino" && !hasNewRemoteRead(before, f.remoteReads()) {
				t.Fatal("query bypassed selected Trino executor")
			}
			if tc.Sum != "" && (out.Sum == nil || *out.Sum != tc.Sum) || tc.Sum == "" && out.Sum != nil {
				t.Fatal("exact sum", out.Sum, tc.Sum)
			}
			var ids []string
			for _, r := range out.Records {
				ids = append(ids, r.ID)
				if r.Raw != records[tc.Plan.Output][r.ID] {
					t.Fatal("original bytes changed", r.ID)
				}
			}
			if !reflect.DeepEqual(ids, tc.IDs) {
				t.Fatal("identities", ids, tc.IDs)
			}
			if tc.Name == "missing-null-value-groups" {
				var groups []queryspec.Group
				if json.Unmarshal(out.Groups, &groups) != nil || len(groups) != 3 {
					t.Fatal("typed groups", string(out.Groups))
				}
				got := map[string]string{}
				for _, g := range groups {
					if len(g.Keys) != 1 || g.Count != 1 || g.Sum == nil {
						t.Fatal(g)
					}
					got[g.Keys[0].State] = *g.Sum
				}
				if !reflect.DeepEqual(got, map[string]string{"value": "9007199254740993", "null": "7", "missing": "9"}) {
					t.Fatal("group identities", got)
				}
			}
			var replay collectionapi.Result
			if json.Unmarshal(f.expect(col, "POST", "/queries/execute", out.ExecutedQueries[0], "", 200), &replay) != nil || !reflect.DeepEqual(out, replay) {
				t.Fatal("public query replay differs", out, replay)
			}
			if tc.Plan.Mode == "records" {
				pageQuery := q
				pageQuery.Limits.Rows = 1
				var page collectionapi.RecordPage
				if json.Unmarshal(f.expect(col, "POST", "/queries/pages/start", pageQuery, "", 200), &page) != nil {
					t.Fatal("page")
				}
				var paged []string
				firstToken := page.NextCursor
				for turn := 0; ; turn++ {
					if turn > len(tc.IDs) || !page.PageComplete {
						t.Fatal("page completeness")
					}
					for _, r := range page.Records {
						if r.Raw != records[tc.Plan.Output][r.ID] {
							t.Fatal("page raw")
						}
						paged = append(paged, r.ID)
					}
					if !page.HasMore {
						break
					}
					var next collectionapi.RecordPage
					if json.Unmarshal(f.expect(col, "POST", "/queries/pages/continue", map[string]string{"cursor": page.NextCursor}, "", 200), &next) != nil {
						t.Fatal("continuation")
					}
					page = next
				}
				if !reflect.DeepEqual(paged, tc.IDs) {
					t.Fatal("page union", paged, tc.IDs)
				}
				if firstToken != "" {
					f.expect(col, "POST", "/queries/pages/close", map[string]string{"cursor": firstToken}, "", 204)
				}
			}
			if tc.Name == "compound-multihop-raw" {
				snapshotQuery = q
				if json.Unmarshal(f.expect(col, "POST", "/queries/snapshots/start", q, "", 200), &snapshot) != nil || snapshot.Snapshot == nil {
					t.Fatal("snapshot start")
				}
			}
		})
	}
	if snapshot.Snapshot == nil {
		t.Fatal("missing snapshot")
	}
	// Mutate the selected population and a referenced type. Old metadata/data
	// must remain coherent for retained reads; stale current queries must fail.
	records["assets"]["a1"] = strings.Replace(records["assets"]["a1"], "9007199254740993", `"changed-type"`, 1)
	after := []collectionapi.After{f.write(names["assets"], "a1", records["assets"]["a1"]), f.write(names["assets"], "a5", "")}
	delete(records["assets"], "a5")
	f.schema(names["assets"], after, records["assets"])
	var historical collectionapi.Result
	ref := snapshot.Snapshot
	if json.Unmarshal(f.expect(ref.Collection, "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": snapshotQuery}, "", 200), &historical) != nil {
		t.Fatal("historical decode")
	}
	// Snapshot start and execution may differ only in the exposed trace wrapper.
	snapshot.ExecutedQueries, historical.ExecutedQueries = nil, nil
	if !reflect.DeepEqual(snapshot, historical) {
		t.Fatal("historical data/metadata changed", snapshot, historical)
	}
	f.expect(names["assets"], "POST", "/queries/execute", snapshotQuery, "", 409)
	f.expect(ref.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": ref.Token}, "", 204)
	t.Log(fmt.Sprintf("%d shared API plans + exact replay, record pages and historical type-change/deletion checks passed", len(cases)))
}

func (f fixture) remoteReads() map[string]struct{} {
	f.t.Helper()
	// Closed journal entries expire. Total row counts can decrease during a
	// successful request, so require a new execution identity with an actual
	// registered remote query, not growth of this retention-bounded table.
	rows, err := f.db.QueryContext(f.ctx, `SELECT DISTINCT e.id FROM lake_admission.trino_query_executions e
JOIN lake_admission.trino_query_operations o ON o.namespace=e.namespace AND o.execution=e.id
WHERE e.namespace=$1 AND o.query_id<>''`, f.namespace)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	ids := map[string]struct{}{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			f.t.Fatal(err)
		}
		ids[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return ids
}

func hasNewRemoteRead(before, after map[string]struct{}) bool {
	for id := range after {
		if _, existed := before[id]; !existed {
			return true
		}
	}
	return false
}

func TestRemoteReadEvidenceSurvivesJournalCleanup(t *testing.T) {
	ids := func(values ...string) map[string]struct{} {
		out := map[string]struct{}{}
		for _, id := range values {
			out[id] = struct{}{}
		}
		return out
	}
	before := ids("old1", "old2", "retained")
	for _, tc := range []struct {
		name  string
		after map[string]struct{}
		want  bool
	}{
		{"growing", ids("old1", "old2", "retained", "new"), true},
		{"same-size-with-cleanup", ids("old2", "retained", "new"), true},
		{"shrinking-with-cleanup", ids("retained", "new"), true},
		{"unchanged", before, false},
		{"cleanup-only", ids("retained"), false},
		{"all-expired", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasNewRemoteRead(before, tc.after); got != tc.want {
				t.Fatalf("new remote execution=%v, want %v", got, tc.want)
			}
		})
	}
}
