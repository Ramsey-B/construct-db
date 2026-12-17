package lakecontract

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeRelationshipRefinement(t *testing.T) {
	for _, projected := range []bool{false, true} {
		t.Run(fmt.Sprintf("projected_%t", projected), func(t *testing.T) {
			if os.Getenv("LAKE_INTEGRATION") != "1" {
				t.Skip("isolated Compose only")
			}
			warehouse, db, store, a, _ := queueFixture(t)
			if projected {
				var err error
				store, err = store.WithScalarProjections(16)
				if err != nil {
					t.Fatal(err)
				}
				a, err = lakerecords.NewAdmission(db, store, warehouse)
				if err != nil {
					t.Fatal(err)
				}
			}
			h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
			h.open()
			defer h.close()
			f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
			raw := map[string]map[string]string{}
			for side, col := range []string{"shipments", "orders"} {
				docs := map[string]string{}
				for i := 0; i < 8; i++ {
					for _, account := range []string{"A", "B"} {
						for _, region := range []string{"X", "Y"} {
							doc := map[string]any{"number": fmt.Sprintf("k%d", i), "account": account, "region": region, "state": "active", "decoy": fmt.Sprintf("v%d", (i+side)%8), "cost": i + 1}
							if i > 0 {
								doc["sparse"] = account
							} else if region == "X" {
								doc["sparse"] = nil
							}
							b, _ := json.Marshal(doc)
							docs[fmt.Sprintf("%s%s%d", account, region, i)] = string(b)
						}
					}
				}
				raw[col] = docs
				f.seed(col, docs)
			}
			pair := func(path string) schemacatalog.RelationPair {
				return schemacatalog.RelationPair{Left: f.fields["shipments"][path], Right: f.fields["orders"][path], Type: "string"}
			}
			in := collectionapi.RelationshipRefinementRequest{Base: collectionapi.RelationshipValidationRequest{Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "shipments", Generation: f.generations["shipments"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "orders", Generation: f.generations["orders"].Generation}, Pairs: []schemacatalog.RelationPair{pair(`$["number"]`)}}}, Extensions: [][]schemacatalog.RelationPair{{pair(`$["account"]`)}, {pair(`$["account"]`), pair(`$["region"]`)}, {pair(`$["state"]`)}, {pair(`$["decoy"]`)}, {pair(`$["sparse"]`)}}}
			check := func() collectionapi.RelationshipRefinement {
				t.Helper()
				b := h.expect("primary", "shipments", "POST", "/relationships/refine", in, "", 200)
				var out collectionapi.RelationshipRefinement
				if json.Unmarshal(b, &out) != nil || len(out.Candidates) != 5 || out.Coverage != "supplied_hypotheses_only_not_exhaustive" {
					t.Fatal(string(b))
				}
				columns := [][]string{{"number"}, {"number", "account"}, {"number", "account", "region"}, {"number", "state"}, {"number", "decoy"}, {"number", "sparse"}}
				validations := []collectionapi.RelationshipValidation{out.Baseline}
				for _, candidate := range out.Candidates {
					validations = append(validations, candidate.Validation)
				}
				for i, v := range validations {
					want := refinementOracle(raw["shipments"], raw["orders"], columns[i])
					if !reflect.DeepEqual(v.Evidence, want) || v.LeftSource != f.generations["shipments"].Source || v.RightSource != f.generations["orders"].Source || v.Assessment.Executable {
						t.Fatalf("oracle %d: %+v want %+v", i, v, want)
					}
				}
				for i, c := range out.Candidates {
					if c.Comparison.Executable || c.Comparison.LeftImproved != (i < 2) || c.Comparison.RightImproved != (i < 2) {
						t.Fatalf("candidate %d: %+v", i, c.Comparison)
					}
				}
				if !slices.Contains(out.Candidates[3].Comparison.LeftReasons, "source_matches_changed") || !slices.Contains(out.Candidates[4].Comparison.LeftReasons, "keyed_population_changed") {
					t.Fatal("false gain accepted", string(b))
				}
				return out
			}
			out := check()
			h.expect("other", "shipments", "POST", "/relationships/refine", in, "", 404)
			h.close()
			h.open()
			check()
			// Statistical improvement never creates authority. The caller explicitly
			// chooses and approves the three-component business mapping.
			h.metadata("primary", "GET", "relationships/order-key", nil, 404)
			h.metadata("primary", "PUT", "relationships/order-key", schemacatalog.RelationWrite{Definition: out.Candidates[1].Validation.Definition}, 200)
			h.metadata("primary", "POST", "relationships/order-key/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
			q := f.query("shipments", []string{"shipments", "orders"}, []string{"order-key"})
			q.Plan.Predicates = append(q.Plan.Predicates, f.pred("orders", `$["account"]`, "eq", `"A"`), f.pred("orders", `$["region"]`, "eq", `"X"`))
			ids := []string{"AX0", "AX1", "AX2", "AX3", "AX4", "AX5", "AX6", "AX7"}
			result := treeAnswer(t, h, q, 8, "", ids...)
			for _, r := range result.Records {
				if r.Raw != raw["shipments"][r.ID] {
					t.Fatal("raw fidelity", r)
				}
			}
			q.Plan.Mode = "sum"
			q.Plan.SumField = f.fields["shipments"][`$["cost"]`]
			treeAnswer(t, h, q, 8, "36")
			m := h.write("primary", "orders", "AX0", "", true)
			g := h.ready("primary", "orders", []collectionapi.After{{RecordID: "AX0", OperationID: m.op}})
			h.expect("primary", "shipments", "POST", "/relationships/refine", in, "", 409)
			in.Base.Definition.Right.Generation = g.Generation
			b := h.expect("primary", "shipments", "POST", "/relationships/refine", in, "", 200)
			if json.Unmarshal(b, &out) != nil || out.Candidates[1].Comparison.LeftImproved || !slices.Contains(out.Candidates[1].Comparison.LeftReasons, "source_matches_changed") {
				t.Fatal("deleted membership hidden", string(b))
			}
			t.Log("two/three-field refinements: exact tuple oracle, constant/marginal/null traps, manual approval -> raw/sum, restart/delete/isolation")
		})
	}
}

// Independent full-tree oracle: no profiler, compiler, SQL or schema IDs.
func refinementOracle(left, right map[string]string, fields []string) schemacatalog.ExactRelationshipEvidence {
	keys := func(docs map[string]string) (map[string]int64, schemacatalog.ExactKeyPopulation) {
		counts := map[string]int64{}
		p := schemacatalog.ExactKeyPopulation{Records: int64(len(docs))}
		for _, raw := range docs {
			var doc map[string]any
			if err := json.Unmarshal([]byte(raw), &doc); err != nil {
				panic(err)
			}
			values := []string{}
			for _, field := range fields {
				v, ok := doc[field].(string)
				if !ok {
					break
				}
				values = append(values, v)
			}
			if len(values) != len(fields) {
				continue
			}
			b, _ := json.Marshal(values)
			counts[string(b)]++
			p.KeyedRecords++
		}
		p.DistinctKeys = int64(len(counts))
		for _, n := range counts {
			if n > 1 {
				p.DuplicateKeys++
			}
			if n > p.MaxMultiplicity {
				p.MaxMultiplicity = n
			}
		}
		return counts, p
	}
	l, lp := keys(left)
	r, rp := keys(right)
	e := schemacatalog.ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: lp, Right: rp}
	if len(fields) == 1 {
		e.KnownNoise = &schemacatalog.RelationshipNoiseCounts{Version: schemacatalog.RelationshipNoiseVersion, JoinPairs: "0"}
	}
	var pairs, largest int64
	var noisePairs int64
	for k, n := range l {
		if m := r[k]; m > 0 {
			e.MatchedDistinctKeys++
			e.Left.MatchedRecords += n
			e.Right.MatchedRecords += m
			pairs += n * m
			if e.KnownNoise != nil {
				var values []string
				if err := json.Unmarshal([]byte(k), &values); err != nil {
					panic(err)
				}
				if schemacatalog.KnownRelationshipNoise(values[0]) {
					e.KnownNoise.DistinctKeys++
					e.KnownNoise.LeftMemberships += n
					e.KnownNoise.RightMemberships += m
					noisePairs += n * m
				}
			}
			if n*m > largest {
				largest = n * m
			}
			if m > e.MaxMatchesPerLeft {
				e.MaxMatchesPerLeft = m
			}
			if n > e.MaxMatchesPerRight {
				e.MaxMatchesPerRight = n
			}
		}
	}
	e.JoinPairs = fmt.Sprint(pairs)
	e.MaxKeyJoinPairs = fmt.Sprint(largest)
	if e.KnownNoise != nil {
		e.KnownNoise.JoinPairs = fmt.Sprint(noisePairs)
	}
	return e
}
