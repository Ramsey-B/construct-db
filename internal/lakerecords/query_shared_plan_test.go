package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"regexp"
	"strconv"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

// Reuse the same independent full-plan oracle as the Trino native gate. Only
// the test replaces captured Iceberg scan expressions with local fixture tables;
// production compilation, source checks, matching and output decoding are intact.
func TestSharedLogicalPlanOracle(t *testing.T) {
	testSharedLogicalPlanOracle(t, false, false)
}

func TestSharedRecoveredLogicalPlanOracle(t *testing.T) {
	testSharedLogicalPlanOracle(t, true, false)
}

func TestSharedDuplicateChildLogicalPlanOracle(t *testing.T) {
	testSharedLogicalPlanOracle(t, false, true)
}

func testSharedLogicalPlanOracle(t *testing.T, recoverProfiles, duplicateChildren bool) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cat, records, cases := querytest.PlanFixture()
	// a1 has two matching positions, a5 and a6 have one each. Child
	// duplication changes neither the number of positions nor the sum.
	for _, test := range []struct {
		n, count int64
		sum      string
	}{{1, 2, "16"}, {2, 1, "9007199254740993"}, {3, 0, ""}} {
		p := cases[1].Plan
		p.ArrayMatches = queryspec.MatchCount(test.n)
		if test.n == 3 {
			p.GroupBy = []string{"label"}
		}
		cases = append(cases, querytest.PlanCase{Name: "exact-positions-" + strconv.FormatInt(test.n, 10), Plan: p, Count: test.count, Sum: test.sum})
	}
	if duplicateChildren {
		// Distinct records with the same join keys must not multiply parents,
		// including sums, overlapping OR branches and same-member fan-out.
		records["people"]["p_duplicate"] = records["people"]["p1"]
		records["teams"]["t_duplicate"] = records["teams"]["t1"]
	}
	if recoverProfiles {
		querytest.RecoverPlanRecords(records)
	}
	cut := QueryCut{tenant: cat.Tenant, tables: map[string]TableSnapshot{}}
	for _, collection := range []string{"assets", "people", "teams"} {
		_, err = db.Exec("CREATE TABLE fixture_" + collection + " (tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,operation_id VARCHAR,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR,profile_json BLOB,projection_complete BOOLEAN)")
		if err != nil {
			t.Fatal(err)
		}
		for id, raw := range records[collection] {
			doc := map[string]any{"version": "json-record-evidence-v1", "source": map[string]string{"tenant_id": cat.Tenant, "collection_id": collection, "slice": id, "snapshot": "1"}, "coverage_complete": !recoverProfiles}
			if recoverProfiles {
				doc["incomplete_reasons"] = []string{"duplicate_object_keys"}
			}
			profile, _ := json.Marshal(doc)
			if _, err = db.Exec("INSERT INTO fixture_"+collection+" SELECT ?,?,?,1,'op',false,?,sha256(?),?,false", cat.Tenant, collection, id, []byte(raw), []byte(raw), profile); err != nil {
				t.Fatal(err)
			}
		}
		cut.tables[collection] = TableSnapshot{MetadataLocation: collection, SnapshotID: 17}
	}
	scan := regexp.MustCompile(`iceberg_scan\(\$([0-9]+),snapshot_from_id:=\$[0-9]+\)`)
	rewrite := func(text string, args []any) string {
		return scan.ReplaceAllStringFunc(text, func(s string) string {
			m := scan.FindStringSubmatch(s)
			index, _ := strconv.Atoi(m[1])
			name, ok := args[index-1].(string)
			if !ok || records[name] == nil {
				t.Fatal("unexpected fixture source", s)
			}
			return "fixture_" + name
		})
	}
	for _, tc := range cases {
		if duplicateChildren && tc.Plan.Version != queryspec.JoinTreeV1 {
			continue // Legacy right-output intentionally counts the new child.
		}
		t.Run(tc.Name, func(t *testing.T) {
			limits := QueryLimits{Rows: 100, Bytes: 1 << 20}
			q, e := compileLakeQuery(cut, cat, tc.Plan, limits)
			if e != nil {
				t.Fatal(e)
			}
			defer q.cleanupStages(db)
			q.text = rewrite(q.text, q.args)
			for i := range q.checks {
				check := &q.checks[i]
				bound, e := bindQueryStatement(rewrite(check.text, check.args), check.args)
				if e != nil {
					t.Fatal(e)
				}
				check.text, check.args = bound.text, bound.args
			}
			got, e := executeLakeQuery(context.Background(), db, q, cut, tc.Plan, limits)
			if e != nil {
				t.Fatal(e)
			}
			if !got.Complete || got.Count != tc.Count || tc.Sum != "" && (got.Sum == nil || *got.Sum != tc.Sum) || tc.Sum == "" && got.Sum != nil {
				t.Fatalf("unexpected result %+v", got)
			}
			var ids []string
			for _, r := range got.Records {
				ids = append(ids, r.ID)
				if r.Raw != records[tc.Plan.Output][r.ID] {
					t.Fatal("raw bytes changed", r.ID)
				}
			}
			if !reflect.DeepEqual(ids, tc.IDs) {
				t.Fatal(ids, tc.IDs)
			}
			if len(tc.Plan.GroupBy) > 0 && tc.Count > 0 {
				states := map[string]string{}
				for _, g := range got.Groups {
					if len(g.Keys) != 1 || g.Count != 1 || g.Sum == nil {
						t.Fatal(g)
					}
					states[g.Keys[0].State] = *g.Sum
				}
				if !reflect.DeepEqual(states, map[string]string{"value": "9007199254740993", "null": "7", "missing": "9"}) {
					t.Fatal(states)
				}
			}
		})
	}
}
