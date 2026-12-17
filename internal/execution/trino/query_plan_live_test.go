package trino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
	"jsonstorage/internal/schemacatalog"
)

func TestQueryPlanTrinoIceberg(t *testing.T) {
	testQueryPlanTrinoIceberg(t, false)
}

func TestQueryRecoveredPlanTrinoIceberg(t *testing.T) {
	testQueryPlanTrinoIceberg(t, true)
}

func testQueryPlanTrinoIceberg(t *testing.T, recoverProfiles bool) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires capped local Trino/MinIO stack")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	bootstrapSummaryLake(t, ctx)
	c, err := New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(t *testing.T, sql string) Result {
		t.Helper()
		r, e := c.Query(ctx, sql)
		if e != nil {
			t.Fatalf("native: %v (statement bytes=%d)", e, len(sql))
		}
		return r
	}
	cat, records, cases := querytest.PlanFixture()
	if recoverProfiles {
		querytest.RecoverPlanRecords(records)
	}
	schema := fmt.Sprintf("query_plan_%d", time.Now().UnixNano())
	query(t, "CREATE SCHEMA lake."+schema)
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
	var created []string
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("retained failed fixture", schema)
			return
		}
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		for _, name := range created {
			if _, e := c.Query(cleanup, "DROP TABLE "+name); e != nil {
				t.Error(e)
			}
		}
		if _, e := c.Query(cleanup, "DROP SCHEMA lake."+schema); e != nil {
			t.Error(e)
		}
	})
	create := func(collection string) string {
		table := TableName{"lake", schema, collection}
		name, _ := table.sql()
		query(t, "CREATE TABLE "+name+" (tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,operation_id VARCHAR,deleted BOOLEAN,raw_bytes VARBINARY,content_hash VARCHAR,profile_json VARBINARY,projection_complete BOOLEAN) WITH (format='PARQUET',format_version=2)")
		created = append(created, name)
		return name
	}
	profile := func(collection, id string) string {
		doc := map[string]any{"version": "json-record-evidence-v1", "source": map[string]string{"tenant_id": "tenant", "collection_id": collection, "slice": id, "snapshot": "1"}, "coverage_complete": !recoverProfiles}
		if recoverProfiles {
			doc["incomplete_reasons"] = []string{"duplicate_object_keys"}
		}
		b, _ := json.Marshal(doc)
		return string(b)
	}
	for _, collection := range []string{"assets", "people", "teams"} {
		name := create(collection)
		var tuples []string
		var ids []string
		for id := range records[collection] {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			raw := literal(records[collection][id])
			tuples = append(tuples, "('tenant',"+literal(collection)+","+literal(id)+",1,'op',false,to_utf8("+raw+"),lower(to_hex(sha256(to_utf8("+raw+")))),to_utf8("+literal(profile(collection, id))+"),false)")
		}
		query(t, "INSERT INTO "+name+" VALUES "+strings.Join(tuples, ","))
		snap, e := singleInt(query(t, `SELECT snapshot_id FROM "lake"."`+schema+`"."`+collection+`$history" ORDER BY made_current_at DESC LIMIT 1`))
		if e != nil {
			t.Fatal(e)
		}
		in.Sources[collection] = QuerySource{Table: TableName{"lake", schema, collection}, SnapshotID: snap}
	}
	// New head would change every nonempty answer. The compiled programs must
	// still use the explicit source vector, not a current-table read.
	query(t, "DELETE FROM "+created[0]+" WHERE record_id='a1'")
	limits := queryspec.Limits{Rows: 100, Bytes: 1 << 20}
	plansRun := 0
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			plansRun++
			program, e := CompileQuery(in, tc.Plan, limits)
			if e != nil {
				t.Fatal(e)
			}
			for _, sql := range append(append(append(append([]string{}, program.Integrity...), program.Coverage...), program.Contracts...), program.Transforms...) {
				n, e := singleInt(query(t, sql))
				if e != nil || n != 0 {
					t.Fatal("source guard", n, e)
				}
			}
			status := query(t, program.Summary)
			payloadSQL, e := program.PayloadSQL(status)
			if e != nil {
				t.Fatal(e)
			}
			row := status.Rows[0]
			if string(row[0]) != strconv.FormatInt(tc.Count, 10) {
				t.Fatal("wrong count", string(row[0]), tc.Count)
			}
			var sum *string
			if json.Unmarshal(row[1], &sum) != nil {
				t.Fatal("bad sum")
			}
			if tc.Sum == "" && sum != nil || tc.Sum != "" && (sum == nil || *sum != tc.Sum) {
				t.Fatal("wrong exact sum", sum, tc.Sum)
			}
			var payload *Result
			if payloadSQL != "" {
				r := query(t, payloadSQL)
				payload = &r
			}
			decoded, e := program.DecodeOutput(status, payload)
			if e != nil || decoded.Count != tc.Count || !reflect.DeepEqual(decoded.Sum, sum) {
				t.Fatal("verified output", decoded, e)
			}
			var gotIDs []string
			states := map[string]string{}
			for _, group := range decoded.Groups {
				if len(group.Keys) != 1 || group.Count != 1 || group.Keys[0].Type != "string" || group.Sum == nil {
					t.Fatal(group)
				}
				key := group.Keys[0]
				if key.State == "value" && string(key.Value) != `"A"` || key.State != "value" && string(key.Value) != "null" {
					t.Fatal(group)
				}
				states[key.State] = *group.Sum
			}
			for _, record := range decoded.Records {
				if record.Raw != records[tc.Plan.Output][record.ID] {
					t.Fatal("raw bytes changed", record.ID)
				}
				gotIDs = append(gotIDs, record.ID)
			}
			if !reflect.DeepEqual(gotIDs, tc.IDs) {
				t.Fatal("record identities", gotIDs, tc.IDs)
			}
			if tc.Plan.Mode == "records" {
				var paged []string
				window := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: limits.Bytes}}
				for turn := 0; ; turn++ {
					if turn > len(tc.IDs) {
						t.Fatal("pagination did not terminate")
					}
					page, e := CompileRecordPage(in, tc.Plan, window)
					if e != nil {
						t.Fatal(e)
					}
					// Guards are byte-identical to the regular program checked
					// above; both use the same immutable fixture snapshots.
					if !reflect.DeepEqual(page.Integrity, program.Integrity) || !reflect.DeepEqual(page.Contracts, program.Contracts) || !reflect.DeepEqual(page.Coverage, program.Coverage) || !reflect.DeepEqual(page.Transforms, program.Transforms) {
						t.Fatal("page guards drifted")
					}
					summary := query(t, page.Summary)
					sql, e := page.PayloadSQL(summary)
					if e != nil {
						t.Fatal(e)
					}
					payload := query(t, sql)
					out, e := page.DecodeRecordPage(summary, &payload)
					if e != nil || !out.PageComplete {
						t.Fatal(out, e)
					}
					for _, record := range out.Records {
						if record.Raw != records[tc.Plan.Output][record.ID] {
							t.Fatal("page raw bytes changed")
						}
						paged = append(paged, record.ID)
					}
					if !out.HasMore {
						break
					}
					window.AfterID = out.NextAfterID
				}
				if !reflect.DeepEqual(paged, tc.IDs) {
					t.Fatal("paged identities", paged, tc.IDs)
				}
			}
			if len(tc.Plan.GroupBy) > 0 && tc.Count > 0 && !reflect.DeepEqual(states, map[string]string{"value": "9007199254740993", "null": "7", "missing": "9"}) {
				t.Fatal("group states merged", states)
			}
		})
	}
	t.Run("duplicate-child-keys-do-not-multiply-parents", func(t *testing.T) {
		fanout := QueryInput{Catalog: in.Catalog, Sources: map[string]QuerySource{}}
		for name, source := range in.Sources {
			fanout.Sources[name] = source
		}
		for _, child := range []struct{ collection, original, id string }{{"people", "p1", "p_duplicate"}, {"teams", "t1", "t_duplicate"}} {
			source := fanout.Sources[child.collection]
			name, _ := source.Table.sql()
			raw := literal(records[child.collection][child.original])
			query(t, "INSERT INTO "+name+" VALUES ('tenant',"+literal(child.collection)+","+literal(child.id)+",1,'op',false,to_utf8("+raw+"),lower(to_hex(sha256(to_utf8("+raw+")))),to_utf8("+literal(profile(child.collection, child.id))+"),false)")
			snapshot, e := singleInt(query(t, `SELECT snapshot_id FROM "lake"."`+schema+`"."`+child.collection+`$history" ORDER BY made_current_at DESC LIMIT 1`))
			if e != nil {
				t.Fatal(e)
			}
			source.SnapshotID = snapshot
			fanout.Sources[child.collection] = source
		}
		// The root still contains repeated array witnesses; now two child
		// levels also have distinct records with identical relationship keys.
		// Counts, sums, raw bytes, groups and overlapping OR must stay unchanged.
		for _, tc := range cases[:5] {
			program, e := CompileQuery(fanout, tc.Plan, limits)
			if e != nil {
				t.Fatal(e)
			}
			for _, sql := range append(append(append(append([]string{}, program.Integrity...), program.Coverage...), program.Contracts...), program.Transforms...) {
				if n, e := singleInt(query(t, sql)); e != nil || n != 0 {
					t.Fatal("fanout guard", n, e)
				}
			}
			status := query(t, program.Summary)
			sql, e := program.PayloadSQL(status)
			if e != nil {
				t.Fatal(e)
			}
			var payload *Result
			if sql != "" {
				r := query(t, sql)
				payload = &r
			}
			out, e := program.DecodeOutput(status, payload)
			if e != nil || out.Count != tc.Count || (tc.Sum == "") != (out.Sum == nil) || out.Sum != nil && *out.Sum != tc.Sum {
				t.Fatal(tc.Name, out, e)
			}
			var ids []string
			for _, record := range out.Records {
				ids = append(ids, record.ID)
				if record.Raw != records["assets"][record.ID] {
					t.Fatal("fanout changed original bytes")
				}
			}
			if !reflect.DeepEqual(ids, tc.IDs) {
				t.Fatal("fanout changed record identities", ids, tc.IDs)
			}
			for _, group := range out.Groups {
				if group.Count != 1 {
					t.Fatal("fanout multiplied group", group)
				}
			}
		}
	})
	for _, tc := range []struct {
		name, collection string
		fields           []string
		want             map[string]string
	}{
		{"typed-integer-string-count", "assets", []string{"cost", "label"}, map[string]string{"9007199254740993": `"A"`, "100": `"B"`, "200": `"C"`, "300": `"D"`, "7": "null", "9": "missing"}},
		{"typed-boolean-string-count", "teams", []string{"active", "code"}, map[string]string{"true": `"g1"`, "false": `"g2"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, e := CompileQuery(in, queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: tc.collection, Output: tc.collection, Mode: "count", GroupBy: tc.fields}, limits)
			if e != nil {
				t.Fatal(e)
			}
			for _, sql := range append(append(append(append([]string{}, p.Integrity...), p.Coverage...), p.Contracts...), p.Transforms...) {
				if n, e := singleInt(query(t, sql)); e != nil || n != 0 {
					t.Fatal("guard", n, e)
				}
			}
			s := query(t, p.Summary)
			sql, e := p.PayloadSQL(s)
			if e != nil {
				t.Fatal(e)
			}
			if sql != "" {
				t.Fatal("grouped output unexpectedly requires a second statement")
			}
			out, e := p.DecodeOutput(s, nil)
			if e != nil || out.Count != int64(len(tc.want)) || out.Sum != nil {
				t.Fatal(out, e)
			}
			got := map[string]string{}
			for _, g := range out.Groups {
				if len(g.Keys) != 2 || g.Count != 1 || g.Sum != nil {
					t.Fatal(g)
				}
				value := string(g.Keys[1].Value)
				if g.Keys[1].State == "missing" {
					value = "missing"
				}
				got[string(g.Keys[0].Value)] = value
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatal(got, tc.want)
			}
		})
	}
	if recoverProfiles {
		if !t.Failed() {
			t.Logf("%d full plans preserve exact results and raw bytes with incomplete profiles and unrelated duplicates", plansRun)
		}
		return
	}
	for _, tc := range []struct {
		name   string
		plan   queryspec.Plan
		limits queryspec.Limits
	}{
		{"record-row-budget", cases[2].Plan, queryspec.Limits{Rows: 2, Bytes: 1 << 20}},
		{"record-byte-budget", cases[2].Plan, queryspec.Limits{Rows: 100, Bytes: 1}},
		{"group-row-budget", cases[3].Plan, queryspec.Limits{Rows: 2, Bytes: 1 << 20}},
		{"group-byte-budget", cases[3].Plan, queryspec.Limits{Rows: 100, Bytes: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			program, e := CompileQuery(in, tc.plan, tc.limits)
			if e != nil {
				t.Fatal(e)
			}
			r := query(t, program.Summary)
			sql, e := program.PayloadSQL(r)
			if sql != "" || !errors.Is(e, ErrQueryOutputBudget) {
				t.Fatal("budget allowed payload", e)
			}
			if len(r.Rows) == 0 || len(r.Rows) > tc.limits.Rows+1 || string(r.Rows[0][0]) != "3" {
				t.Fatal("bad count", r.Rows)
			}
			if len(tc.plan.GroupBy) > 0 {
				for _, row := range r.Rows {
					if string(row[5]) != "null" || string(row[6]) != "null" {
						t.Fatal("over-budget group payload escaped", row)
					}
				}
			}
			size, _ := strconv.ParseInt(string(r.Rows[0][3]), 10, 64)
			if tc.limits.Bytes == 1 && size <= 1 {
				t.Fatal("byte overflow not reported")
			}
		})
	}
	// Fault table lets each negative control use a separate immutable scope;
	// no production compiler accepts these test-owned SQL subqueries.
	faultName := create("faults")
	var faultTuples []string
	for _, tc := range []struct{ id, raw, hash, prof string }{
		{"bad_hash", `{"v":"ok"}`, "'bad'", profile("faults", "bad_hash")},
		{"bad_syntax", `{"v":`, "", profile("faults", "bad_syntax")},
		{"bad_tail", `{"v":"ok"} false`, "", profile("faults", "bad_tail")},
		{"wrong_type", `{"v":17}`, "", profile("faults", "wrong_type")},
		{"wrong_parent", `{"a":17}`, "", profile("faults", "wrong_parent")},
		{"bad_array_member", `{"a":[{"v":"ok"},{"v":17}]}`, "", profile("faults", "bad_array_member")},
		{"bad_array_container", `{"a":{"v":"ok"}}`, "", profile("faults", "bad_array_container")},
		{"null", `{"v":null}`, "", profile("faults", "null")},
		{"missing", `{}`, "", profile("faults", "missing")},
		{"incomplete", `{"v":"ok"}`, "", strings.Replace(profile("faults", "incomplete"), `"coverage_complete":true`, `"coverage_complete":false`, 1)},
		{"ambiguous", `{"v":"one","v":"two"}`, "", strings.Replace(profile("faults", "ambiguous"), `"coverage_complete":true`, `"coverage_complete":false`, 1)},
		{"wrong_profile", `{"v":"ok"}`, "", profile("faults", "different")},
	} {
		raw := literal(tc.raw)
		hash := tc.hash
		if hash == "" {
			hash = "lower(to_hex(sha256(to_utf8(" + raw + "))))"
		}
		faultTuples = append(faultTuples, "('tenant','faults',"+literal(tc.id)+",1,'op',false,to_utf8("+raw+"),"+hash+",to_utf8("+literal(tc.prof)+"),false)")
	}
	query(t, "INSERT INTO "+faultName+" VALUES "+strings.Join(faultTuples, ","))
	for _, tc := range []struct {
		id                  string
		field               queryspec.Field
		integrity, contract int64
	}{
		{"bad_hash", queryspec.Field{Path: []string{"v"}, Type: "string"}, 1, 0},
		{"bad_syntax", queryspec.Field{Path: []string{"v"}, Type: "string"}, 1, 0},
		{"bad_tail", queryspec.Field{Path: []string{"v"}, Type: "string"}, 1, 0},
		{"wrong_type", queryspec.Field{Path: []string{"v"}, Type: "string"}, 0, 1},
		{"wrong_parent", queryspec.Field{Path: []string{"a", "v"}, Type: "string"}, 0, 1},
		{"bad_array_member", queryspec.Field{Array: []string{"a"}, Path: []string{"v"}, Type: "string"}, 0, 1},
		{"bad_array_container", queryspec.Field{Array: []string{"a"}, Path: []string{"v"}, Type: "string"}, 0, 1},
		{"null", queryspec.Field{Path: []string{"v"}, Type: "string"}, 0, 0},
		{"missing", queryspec.Field{Path: []string{"v"}, Type: "string"}, 0, 0},
		{"incomplete", queryspec.Field{Path: []string{"v"}, Type: "string"}, 0, 0},
		{"ambiguous", queryspec.Field{Path: []string{"v"}, Type: "string"}, 0, 0},
		{"wrong_profile", queryspec.Field{Path: []string{"v"}, Type: "string"}, 1, 0},
	} {
		t.Run("guard-"+tc.id, func(t *testing.T) {
			col := queryspec.Collection{Fields: map[string]queryspec.Field{"v": tc.field}, ValidateTypes: true}
			i, s, _, e := querySourceGuards("tenant", &queryNode{name: "faults", required: []string{"v"}}, col, "(SELECT * FROM "+faultName+" WHERE record_id="+literal(tc.id)+")")
			if e != nil {
				t.Fatal(e)
			}
			n, e := singleInt(query(t, i))
			if e != nil || n != tc.integrity {
				t.Fatal("integrity", n, e)
			}
			if n != 0 {
				return
			}
			coverage, e := queryCoverageGuard(&queryNode{name: "faults", required: []string{"v"}}, col, "(SELECT * FROM "+faultName+" WHERE record_id="+literal(tc.id)+")")
			if e != nil {
				t.Fatal(e)
			}
			n, e = singleInt(query(t, coverage))
			want := int64(0)
			if tc.id == "incomplete" || tc.id == "ambiguous" {
				want = 1
			}
			if e != nil || n != want {
				t.Fatal("coverage classification", n, e)
			}
			if n != 0 {
				return
			}
			n, e = singleInt(query(t, s))
			if e != nil || n != tc.contract {
				t.Fatal("contract", n, e)
			}
		})
	}
	for _, tc := range []struct {
		name         string
		replacements map[string]string
		duplicate    bool
		want         int64
	}{
		{"duplicate-record", nil, true, 1},
		{"wrong-tenant", map[string]string{"tenant_id": "'other'"}, false, 1},
		{"invalid-utf8", map[string]string{"raw_bytes": "X'FF'", "content_hash": "lower(to_hex(sha256(X'FF')))"}, false, 1},
		{"missing-profile", map[string]string{"profile_json": "CAST(NULL AS VARBINARY)"}, false, 1},
		{"unknown-profile", map[string]string{"profile_json": "to_utf8(" + literal(strings.Replace(profile("faults", "missing"), "json-record-evidence-v1", "unknown", 1)) + ")"}, false, 1},
		{"stale-profile", map[string]string{"revision": "CAST(2 AS BIGINT)"}, false, 1},
		{"valid-tombstone", map[string]string{"deleted": "true", "raw_bytes": "X''", "content_hash": "lower(to_hex(sha256(X'')))", "profile_json": "X''"}, false, 0},
		{"invalid-tombstone", map[string]string{"deleted": "true"}, false, 1},
	} {
		t.Run("guard-"+tc.name, func(t *testing.T) {
			var cols []string
			for _, name := range []string{"tenant_id", "collection_id", "record_id", "revision", "operation_id", "deleted", "raw_bytes", "content_hash", "profile_json", "projection_complete"} {
				v := name
				if replacement := tc.replacements[name]; replacement != "" {
					v = replacement
				}
				cols = append(cols, v+" "+name)
			}
			source := "SELECT " + strings.Join(cols, ",") + " FROM " + faultName + " WHERE record_id='missing'"
			if tc.duplicate {
				source += " UNION ALL " + source
			}
			col := queryspec.Collection{Fields: map[string]queryspec.Field{"v": {Path: []string{"v"}, Type: "string"}}, ValidateTypes: true}
			i, _, _, e := querySourceGuards("tenant", &queryNode{name: "faults", required: []string{"v"}}, col, "("+source+")")
			if e != nil {
				t.Fatal(e)
			}
			n, e := singleInt(query(t, i))
			if e != nil || n != tc.want {
				t.Fatal(n, e)
			}
		})
	}
	// The predicate would produce an exact zero. The all-source guard must
	// nevertheless detect a changed type before that answer can be released.
	t.Run("filter-cannot-hide-type-drift", func(t *testing.T) {
		table := TableName{"lake", schema, "filtered_faults"}
		name, _ := table.sql()
		query(t, "CREATE TABLE "+name+" WITH (format='PARQUET',format_version=2) AS SELECT * FROM "+faultName+" WHERE record_id IN ('wrong_type','null')")
		created = append(created, name)
		snapshot, e := singleInt(query(t, `SELECT snapshot_id FROM "lake"."`+schema+`"."filtered_faults$history" ORDER BY made_current_at DESC LIMIT 1`))
		if e != nil {
			t.Fatal(e)
		}
		col := queryspec.Collection{Fields: map[string]queryspec.Field{"v": {Path: []string{"v"}, Type: "string"}}, ValidateTypes: true}
		in := QueryInput{Catalog: queryspec.Catalog{Tenant: "tenant", Collections: map[string]queryspec.Collection{"faults": col}}, Sources: map[string]QuerySource{"faults": {Table: table, SnapshotID: snapshot}}}
		plan := queryspec.Plan{Collection: "faults", Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: "v", Op: "eq", Value: []byte(`"absent"`)}}}
		program, e := CompileQuery(in, plan, limits)
		if e != nil {
			t.Fatal(e)
		}
		for _, sql := range program.Integrity {
			n, e := singleInt(query(t, sql))
			if e != nil || n != 0 {
				t.Fatal(n, e)
			}
		}
		n, e := singleInt(query(t, program.Contracts[0]))
		if e != nil || n != 1 {
			t.Fatal("hidden drift not detected", n, e)
		}
		// Intentionally bypass the failed check only in this negative control.
		r := query(t, program.Summary)
		if len(r.Rows) != 1 || string(r.Rows[0][0]) != "0" {
			t.Fatal(r.Rows)
		}
		_, _, transform, e := querySourceGuards("tenant", &queryNode{name: "faults", required: []string{"v"}, transforms: []*schemacatalog.KeyTransform{{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"v"}, Separator: "-"}}}, col, name)
		if e != nil || transform == "" {
			t.Fatal(e)
		}
		n, e = singleInt(query(t, transform))
		if e != nil || n != 1 {
			t.Fatal("transform failure classification", n, e)
		}
		refresh := func(t *testing.T) QueryProgram {
			snapshot, e := singleInt(query(t, `SELECT snapshot_id FROM "lake"."`+schema+`"."filtered_faults$history" ORDER BY made_current_at DESC LIMIT 1`))
			if e != nil {
				t.Fatal(e)
			}
			in.Sources["faults"] = QuerySource{Table: table, SnapshotID: snapshot}
			program, e := CompileQuery(in, plan, limits)
			if e != nil {
				t.Fatal(e)
			}
			return program
		}
		t.Run("ambiguous-even-when-filter-misses", func(t *testing.T) {
			prof := strings.Replace(profile("faults", "wrong_type"), `"coverage_complete":true`, `"coverage_complete":false,"incomplete_reasons":["duplicate_object_keys"]`, 1)
			raw := literal(`{"v":"no","v":"also-no"}`)
			query(t, "UPDATE "+name+" SET raw_bytes=to_utf8("+raw+"),content_hash=lower(to_hex(sha256(to_utf8("+raw+")))),profile_json=to_utf8("+literal(prof)+") WHERE record_id='wrong_type'")
			program := refresh(t)
			for _, sql := range program.Integrity {
				n, e := singleInt(query(t, sql))
				if e != nil || n != 0 {
					t.Fatal(n, e)
				}
			}
			n, e := singleInt(query(t, program.Coverage[0]))
			if e != nil || n != 1 {
				t.Fatal("ambiguity not classified", n, e)
			}
			r := query(t, program.Summary) // test-only bypass, demonstrating the hidden error
			if len(r.Rows) != 1 || string(r.Rows[0][0]) != "0" {
				t.Fatal(r.Rows)
			}
		})
		for _, tc := range querytest.CoverageCases() {
			if tc.Name != "late-wide" && tc.Name != "deep-unrelated-duplicates" {
				continue
			}
			t.Run("full-query-"+tc.Name, func(t *testing.T) {
				col.Fields["v"] = tc.Field
				plan.Predicates[0].Value = []byte(`"yes"`)
				raw := literal(tc.Raw)
				// Both rows are known, test-owned sources with matching identity.
				query(t, "UPDATE "+name+" SET raw_bytes=to_utf8("+raw+"),content_hash=lower(to_hex(sha256(to_utf8("+raw+"))))")
				for _, id := range []string{"wrong_type", "null"} {
					prof := strings.Replace(profile("faults", id), `"coverage_complete":true`, `"coverage_complete":false,"incomplete_reasons":["record_field_budget","duplicate_object_keys"]`, 1)
					query(t, "UPDATE "+name+" SET profile_json=to_utf8("+literal(prof)+") WHERE record_id="+literal(id))
				}
				program := refresh(t)
				for _, phase := range [][]string{program.Integrity, program.Coverage, program.Contracts, program.Transforms} {
					for _, sql := range phase {
						n, e := singleInt(query(t, sql))
						if e != nil || n != 0 {
							t.Fatal(n, e)
						}
					}
				}
				r := query(t, program.Summary)
				if _, e := program.PayloadSQL(r); e != nil {
					t.Fatal(e)
				}
				if len(r.Rows) != 1 || string(r.Rows[0][0]) != "2" {
					t.Fatal(r.Rows)
				}
			})
		}
	})
	if !t.Failed() {
		t.Logf("%d full logical plans executed; selected source/budget/hidden-error/wide/deep controls passed on native Trino/Iceberg", plansRun)
	}
}
