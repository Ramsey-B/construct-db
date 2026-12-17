package trino

import (
	"regexp"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestWitnessDeduplicationAtOutputBoundary(t *testing.T) {
	cat, _, cases := querytest.PlanFixture()
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
	for name := range cat.Collections {
		in.Sources[name] = QuerySource{Table: TableName{"lake", "test", name}, SnapshotID: 17}
	}
	keyed := regexp.MustCompile(`b[0-9]+_n[0-9]+_keyed AS \(SELECT DISTINCT`)
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			program, err := CompileQuery(in, tc.Plan, queryspec.Limits{Rows: 100, Bytes: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			if keyed.MatchString(program.Summary) || !strings.Contains(program.Summary, "_keyed AS (SELECT b.id") {
				t.Fatal("witnesses must not deduplicate before relationship filtering")
			}
			if (len(tc.Plan.Relations) > 0 || tc.Plan.Relation != "") && !strings.Contains(program.Summary, "EXISTS (SELECT 1 FROM") {
				t.Fatal("relationships must retain duplicate-insensitive existence semantics")
			}
			boundary := "matched AS (SELECT DISTINCT * FROM matching_ids)"
			if tc.Plan.Mode == "records" {
				boundary = "SELECT DISTINCT id FROM matching_ids"
			}
			if !strings.Contains(program.Summary, boundary) {
				t.Fatal("lost final parent identity deduplication")
			}
		})
	}
}
