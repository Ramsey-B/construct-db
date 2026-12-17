package lakerecords

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

// The result order is independent of record IDs. Filters match rows beyond the
// first ID page; equal values and missing/null cross page boundaries.
func TestTableRecordPagesTypedOrdering(t *testing.T) {
	db := stageTestDB(t)
	docs := []string{`{"n":10,"name":"z","active":true}`, `{"n":2,"name":"é","active":false}`, `{"n":9007199254740993,"name":"A","active":true}`, `{"n":2,"name":"a","active":true}`, `{"n":null,"name":null}`, `{}`}
	for i, raw := range docs {
		_, err := db.Exec(`INSERT INTO input SELECT 't','c',?,1,'op',false,encode(?),sha256(encode(?)),encode(?),false`, fmt.Sprint(i), raw, raw, fmt.Sprintf(`{"version":"json-profile-v4","source":{"tenant_id":"t","collection_id":"c","slice":"%d","snapshot":"1"},"coverage_complete":true}`, i))
		if err != nil {
			t.Fatal(err)
		}
	}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{"n": {Path: []string{"n"}, Type: "integer"}, "name": {Path: []string{"name"}, Type: "string"}, "active": {Path: []string{"active"}, Type: "boolean"}}}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	for _, tc := range []struct {
		field  string
		desc   bool
		filter bool
		want   []string
	}{
		{"n", false, false, []string{"1", "3", "0", "2", "4", "5"}},
		{"n", true, false, []string{"2", "0", "1", "3", "4", "5"}},
		{"name", false, false, []string{"2", "3", "0", "1", "4", "5"}},
		{"active", true, false, []string{"0", "2", "3", "1", "4", "5"}},
		{"n", false, true, []string{"3", "0", "2"}},
		{"", true, false, []string{"5", "4", "3", "2", "1", "0"}},
	} {
		t.Run(fmt.Sprintf("%s-%t-%t", tc.field, tc.desc, tc.filter), func(t *testing.T) {
			p := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "records", OrderBy: &queryspec.RecordOrder{Field: tc.field, Desc: tc.desc}}
			if tc.filter {
				p.Predicates = []QueryPredicate{{Side: "c", Field: "active", Op: "eq", Value: []byte(`true`)}}
			}
			w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 2, Bytes: 4096}}
			var got []string
			for step := 0; step < 5; step++ {
				q, err := compileLakeQuery(cut, cat, p, QueryLimits(w.Limits))
				if err != nil {
					t.Fatal(err)
				}
				for i := range q.recordCTEs {
					q.recordCTEs[i] = strings.ReplaceAll(q.recordCTEs[i], emptyQueryTable, "input")
				}
				for i := range q.checks {
					q.checks[i].text = strings.ReplaceAll(q.checks[i].text, emptyQueryTable, "input")
				}
				if err = q.recordPageQuery(w); err != nil {
					t.Fatal(err)
				}
				page, err := executeRecordPage(context.Background(), db, q, cut, w)
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range page.Records {
					got = append(got, r.ID)
				}
				if !page.HasMore {
					break
				}
				w.AfterID = page.NextAfterID
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatal(got, tc.want)
			}
		})
	}
}
