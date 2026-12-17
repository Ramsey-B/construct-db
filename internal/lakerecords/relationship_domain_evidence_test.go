package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestExactDomainRelationshipAgainstSQL(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		name, typ                    string
		left, right                  []string
		leftArray, rightArray, exact bool
	}{
		{"constant", "string", []string{`"x"`, `"x"`, `null`}, []string{`"x"`, `"x"`}, false, false, true},
		{"unique-partial", "string", []string{`"x"`, `"y"`, `null`}, []string{`"y"`, `"z"`}, false, false, true},
		{"disjoint", "string", []string{`"x"`}, []string{`"z"`}, false, false, true},
		{"noise", "string", []string{`" UNKNOWN "`, `" UNKNOWN "`}, []string{`" UNKNOWN "`, `"other"`}, false, false, true},
		{"large-int", "integer", []string{`9007199254740993`, `9007199254740992`}, []string{`9007199254740993`}, false, false, true},
		{"int-boundary", "integer", []string{`9223372036854775807`, `-9223372036854775808`}, []string{`-9223372036854775808`}, false, false, true},
		{"array-singleton", "string", []string{`["x","x"]`, `["x"]`, `[]`}, []string{`"x"`, `"x"`}, true, false, true},
		{"array-one-parent", "string", []string{`["x","y","y",null]`, `[]`}, []string{`"y"`, `"z"`}, true, false, true},
		{"both-one-parent", "string", []string{`["x","y","y"]`}, []string{`["y","z","z"]`}, true, true, true},
		{"scalar-unknown-frequency", "string", []string{`"x"`, `"x"`, `"y"`}, []string{`"x"`}, false, false, false},
		{"array-unknown-parent-union", "string", []string{`["x","y"]`, `["x"]`}, []string{`"x"`, `"y"`}, true, false, false},
		{"array-null-parent-ambiguous", "string", []string{`["x"]`, `[null]`}, []string{`"x"`}, true, false, false},
		{"mixed-types", "string", []string{`"x"`, `1`}, []string{`"x"`}, false, false, false},
		{"oversized-key", "string", []string{`"x"`, `"` + strings.Repeat("z", jsonprofile.ExampleBytes+1) + `"`}, []string{`"x"`}, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gens := []schemacatalog.Generation{}
			ids := []string{}
			ctes := []string{}
			q := querySQL{validationArray: tc.leftArray || tc.rightArray, validationNoise: tc.typ == "string"}
			for i, rows := range [][]string{tc.left, tc.right} {
				side := []string{"left", "right"}[i]
				array := []bool{tc.leftArray, tc.rightArray}[i]
				p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: side}, Slice: "s", Snapshot: side}, jsonprofile.DefaultLimits())
				values := []string{}
				for id, v := range rows {
					raw := `{"v":` + v + `}`
					if err := p.Observe([]byte(raw)); err != nil {
						t.Fatal(err)
					}
					q.args = append(q.args, raw)
					values = append(values, fmt.Sprintf("(%d,$%d::JSON)", id, len(q.args)))
				}
				g := schemacatalog.Generation{Revision: 1, Profile: p.SummaryWithExamples()}
				gens = append(gens, g)
				path := `$["v"]`
				if array {
					path += "[]"
				}
				for _, f := range g.Profile.Fields {
					if f.Path == path {
						ids = append(ids, f.ID)
					}
				}
				ctes = append(ctes, side+"_base AS (SELECT * FROM (VALUES "+strings.Join(values, ",")+") v(id,j))")
				value := "json_extract_string(j,'$.v')"
				from := side + "_base"
				if array {
					value = "json_extract_string(e.value,'$')"
					from += " b,json_each(b.j,'$.v') e"
				}
				if tc.typ == "integer" {
					value = "CAST(" + value + " AS BIGINT)"
				}
				idcol := "id"
				if array {
					idcol = "b.id"
				}
				ctes = append(ctes, side+"_keyed AS (SELECT "+idcol+" id,"+value+" key_0 FROM "+from+")")
			}
			d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "left", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: "right", Generation: 1}, Pairs: []schemacatalog.RelationPair{{Left: ids[0], Right: ids[1], Type: tc.typ}}}
			if q.validationArray {
				d.KeyMode = schemacatalog.ElementTupleV1
			}
			got, ok := schemacatalog.ExactRelationshipFromDomains(d, gens[0], gens[1])
			if ok != tc.exact {
				t.Fatalf("exact=%v want=%v; profiles=%+v", ok, tc.exact, gens)
			}
			if !ok {
				return
			}
			q.validationText = relationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1, q.validationNoise)
			if q.validationArray {
				q.validationText = arrayRelationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1, q.validationNoise)
			}
			want, err := executeRelationshipEvidence(context.Background(), db, q)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("metadata=%+v SQL=%+v err=%v", got, want, err)
			}
			// Removing complete-domain provenance must always restore scanning.
			for _, mutate := range []func(*schemacatalog.Generation){
				func(g *schemacatalog.Generation) { g.Profile.Complete = false },
				func(g *schemacatalog.Generation) { g.Profile.RecordsProfiled-- },
				func(g *schemacatalog.Generation) {
					for i := range g.Profile.Fields {
						g.Profile.Fields[i].Domain = nil
					}
				},
				func(g *schemacatalog.Generation) {
					for i := range g.Profile.Fields {
						g.Profile.Fields[i].ValueCoverageComplete = false
					}
				},
				func(g *schemacatalog.Generation) {
					for i := range g.Profile.Fields {
						if g.Profile.Fields[i].Examples != nil {
							g.Profile.Fields[i].Examples.InspectedOccurrences--
						}
					}
				},
			} {
				raw, _ := json.Marshal(gens[0])
				var changed schemacatalog.Generation
				json.Unmarshal(raw, &changed)
				mutate(&changed)
				if _, ok := schemacatalog.ExactRelationshipFromDomains(d, changed, gens[1]); ok {
					t.Fatal("incomplete metadata became exact")
				}
			}
		})
	}
}
