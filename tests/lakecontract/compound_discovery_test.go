package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeCompoundDiscovery(t *testing.T) {
	for _, projected := range []bool{false, true} {
		t.Run(fmt.Sprint("projected_", projected), func(t *testing.T) {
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
			cols := []string{"ledger_q", "register_z"}
			names := [][]string{{"x17", "z31", "m22", "n61", "p51"}, {"k81", "r12", "s54", "t39", "v42"}}
			raw := [2]map[string]string{}
			for side, col := range cols {
				raw[side] = map[string]string{}
				for i := 0; i < 8; i++ {
					for _, account := range []string{"A", "B"} {
						for _, region := range []string{"X", "Y"} {
							n := names[side]
							doc := map[string]any{n[0]: fmt.Sprint("key", i), n[1]: account, n[2]: region, n[3]: fmt.Sprint("status", (i+side)%2), n[4]: fmt.Sprint("decoy", (i+side)%8), "constant": "active", "boolean": i%2 == 0}
							b, _ := json.Marshal(doc)
							raw[side][fmt.Sprintf("%s%s%d", account, region, i)] = string(b)
						}
					}
				}
				f.seed(col, raw[side])
			}
			id := func(side, i int) string { return f.fields[cols[side]][fmt.Sprintf(`$["%s"]`, names[side][i])] }
			// Discover the scalar anchor from value evidence. No extension mappings,
			// names, samples, descriptions or approval are supplied to the generator.
			b := h.expect("primary", cols[0], "POST", "/fields/"+id(0, 0)+"/relationships/search", schemacatalog.RelationshipSearch{Generation: f.generations[cols[0]].Generation, Limit: 32}, "", 200)
			var scalar schemacatalog.RelationshipPage
			if json.Unmarshal(b, &scalar) != nil {
				t.Fatal(string(b))
			}
			found := false
			for _, c := range scalar.Candidates {
				if c.Right.Collection == cols[1] && c.Right.FieldID == id(1, 0) {
					found = true
				}
			}
			if !found {
				t.Fatal("anchor not discovered", string(b))
			}
			d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: cols[0], Generation: f.generations[cols[0]].Generation}, Right: schemacatalog.RelationEndpoint{Collection: cols[1], Generation: f.generations[cols[1]].Generation}, Pairs: []schemacatalog.RelationPair{{Left: id(0, 0), Right: id(1, 0), Type: "string"}}}
			for side, col := range cols {
				b = h.expect("primary", col, "POST", "/fields/"+id(side, 1)+"/relationships/search", schemacatalog.RelationshipSearch{Generation: f.generations[col].Generation, Limit: 32}, "", 200)
				var low schemacatalog.RelationshipPage
				// Discovery v5 intentionally admits small non-ID string domains.
				// A scope/category association is a useful candidate, not identity
				// authority. The later compound oracle still rejects status traps.
				if json.Unmarshal(b, &low) != nil || !low.Eligible || len(low.Candidates) != 1 {
					t.Fatal("small string association not discovered", string(b))
				}
				c := low.Candidates[0]
				if c.Right.Collection != cols[1-side] || c.Right.FieldID != id(1-side, 1) || c.Executable || c.Evidence.Matched != 2 {
					t.Fatal("candidate changed scope or gained execution authority", string(b))
				}
			}
			check := func() schemacatalog.RelationDefinition {
				t.Helper()
				b := h.expect("primary", cols[0], "POST", "/relationships/suggest", map[string]any{"definition": d}, "", 200)
				var page schemacatalog.CompoundSuggestions
				if json.Unmarshal(b, &page) != nil || len(page.Extensions) != 7 || len(page.Components) != 3 || !page.Truncated || page.EligibleComponents != 4 || page.LeftSource != f.generations[cols[0]].Source || page.RightSource != f.generations[cols[1]].Source || strings.Contains(string(b), `"hashes"`) {
					t.Fatal(string(b))
				}
				in := collectionapi.RelationshipRefinementRequest{Base: collectionapi.RelationshipValidationRequest{Definition: d}, Discover: true}
				b = h.expect("primary", cols[0], "POST", "/relationships/refine", in, "", 200)
				var out collectionapi.RelationshipRefinement
				if json.Unmarshal(b, &out) != nil || out.Discovery == nil || len(out.Candidates) != 7 || out.Coverage != "metadata_generated_hypotheses_not_exhaustive" {
					t.Fatal(string(b))
				}
				var chosen schemacatalog.RelationDefinition
				for _, candidate := range out.Candidates {
					mapping := candidate.Validation.Definition
					// Normalize only field names for the independent full-tree oracle.
					normalized := [2]map[string]string{{}, {}}
					columns := []string{}
					for i := range mapping.Pairs {
						columns = append(columns, fmt.Sprint("c", i))
					}
					for side := 0; side < 2; side++ {
						for record, bytes := range raw[side] {
							var doc map[string]string
							if json.Unmarshal([]byte(bytes), &doc) != nil { // bool field isn't part of keys
								var anyDoc map[string]any
								json.Unmarshal([]byte(bytes), &anyDoc)
								doc = map[string]string{}
								for k, v := range anyDoc {
									if s, ok := v.(string); ok {
										doc[k] = s
									}
								}
							}
							next := map[string]string{}
							for i, p := range mapping.Pairs {
								fieldID := p.Left
								if side == 1 {
									fieldID = p.Right
								}
								for j, name := range names[side] {
									if id(side, j) == fieldID {
										next[columns[i]] = doc[name]
									}
								}
							}
							bb, _ := json.Marshal(next)
							normalized[side][record] = string(bb)
						}
					}
					want := refinementOracle(normalized[0], normalized[1], columns)
					if !reflect.DeepEqual(want, candidate.Validation.Evidence) || candidate.Comparison.Executable {
						t.Fatal("tuple oracle", candidate, want)
					}
					trap := false
					account, region := false, false
					for _, p := range mapping.Pairs {
						trap = trap || p.Left == id(0, 3)
						account = account || p.Left == id(0, 1)
						region = region || p.Left == id(0, 2)
					}
					if trap && candidate.Comparison.LeftImproved {
						t.Fatal("status trap promoted", candidate)
					}
					if account && region && !trap && candidate.Comparison.LeftImproved && candidate.Validation.Assessment.LeftToRight {
						chosen = mapping
					}
				}
				if len(chosen.Pairs) != 3 {
					t.Fatal("useful three-field key not generated", string(b))
				}
				return chosen
			}
			chosen := check()
			h.close()
			h.open()
			check()
			h.expect("other", cols[0], "POST", "/relationships/suggest", map[string]any{"definition": d}, "", 404)
			h.metadata("primary", "GET", "relationships/generated", nil, 404)
			h.metadata("primary", "PUT", "relationships/generated", schemacatalog.RelationWrite{Definition: chosen}, 200)
			h.metadata("primary", "POST", "relationships/generated/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
			q := f.query(cols[0], cols, []string{"generated"})
			q.Plan.Mode = "count"
			q.Plan.Predicates = append(q.Plan.Predicates, f.pred(cols[1], fmt.Sprintf(`$["%s"]`, names[1][1]), "eq", `"A"`), f.pred(cols[1], fmt.Sprintf(`$["%s"]`, names[1][2]), "eq", `"X"`))
			treeAnswer(t, h, q, 8, "")
			m := h.write("primary", cols[1], "AX0", "", true)
			h.ready("primary", cols[1], []collectionapi.After{{RecordID: "AX0", OperationID: m.op}})
			h.expect("primary", cols[0], "POST", "/relationships/suggest", map[string]any{"definition": d}, "", 409)
			t.Log("inferred opaque-name compound generation, low-cardinality scopes, status trap, bounded/truncated metadata, exact oracle, explicit approval/count, restart/delete/isolation pass")
		})
	}
}

func TestLakeCompoundMetadataBounds(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	db := queueControl(t)
	namespace := fmt.Sprint("compound-bounds-", time.Now().UnixNano())
	repo, _ := schemapg.New(db, namespace)
	if err := repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	d := schemacatalog.RelationDefinition{}
	var ownerIDs, differentlyNamedIDs [2]string
	differentlyNamed := [2]string{"TenantScope", "BillingAccount"}
	for side, col := range []string{"left", "right"} {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: col}, Slice: "current", Snapshot: "fixture"}, jsonprofile.DefaultLimits())
		for i := 0; i < 32; i++ {
			doc := map[string]any{"id": fmt.Sprint("key", i%8), "OwnerId": i % 3, differentlyNamed[side]: fmt.Sprint("shared-scope-", i%4)}
			// More than the retrieval budget of same-role sparse matches must
			// not crowd the complete OwnerId component out before hydration.
			// Small integer domains are valid private probes but remain below
			// the separate global integer-posting enrollment floor.
			if i < 2 {
				for j := 0; j < 70; j++ {
					doc[fmt.Sprint("scope", j)] = map[string]int{"OwnerId": j*10 + i}
				}
			}
			b, _ := json.Marshal(doc)
			if err := p.Observe(b); err != nil {
				t.Fatal(err)
			}
		}
		g, err := repo.ReplaceDiscovery(ctx, 0, p.SummaryWithExamples(), p.DiscoverySignatures())
		if err != nil {
			t.Fatal(err)
		}
		endpoint := schemacatalog.RelationEndpoint{Collection: col, Generation: g.Revision}
		for _, f := range g.Profile.Fields {
			if f.Path == `$["OwnerId"]` {
				ownerIDs[side] = f.ID
			}
			if f.Path == fmt.Sprintf(`$["%s"]`, differentlyNamed[side]) {
				differentlyNamedIDs[side] = f.ID
			}
			if f.Path == `$["id"]` {
				if side == 0 {
					d.Left = endpoint
					d.Pairs = []schemacatalog.RelationPair{{Left: f.ID, Type: "string"}}
				} else {
					d.Right = endpoint
					d.Pairs[0].Right = f.ID
				}
			}
		}
	}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "left"}
	out, err := repo.CompoundSuggestions(ctx, c, d)
	if err != nil || !out.Truncated || out.EligibleComponents < 1 || out.EligibleComponents > 4096 || len(out.Components) != 3 || len(out.Extensions) > 7 {
		t.Fatal(out, err)
	}
	ownerFound, differentlyNamedFound := false, false
	for _, component := range out.Components {
		ownerFound = ownerFound || component.Pair.Left == ownerIDs[0] && component.Pair.Right == ownerIDs[1]
		differentlyNamedFound = differentlyNamedFound || component.Pair.Left == differentlyNamedIDs[0] && component.Pair.Right == differentlyNamedIDs[1]
	}
	if ownerIDs[0] == "" || ownerIDs[1] == "" || !ownerFound || differentlyNamedIDs[0] == "" || differentlyNamedIDs[1] == "" || !differentlyNamedFound {
		t.Fatal("pair-aware compound retrieval hid a complete late component", ownerIDs, differentlyNamedIDs, out)
	}
	var postings int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.discovery_postings p JOIN json_schema.current c USING(catalog_id) WHERE c.namespace=$1`, namespace).Scan(&postings); err != nil || postings < 16 || postings > 32 {
		t.Fatal("low-cardinality posting explosion", postings, err)
	}
	other, _ := schemapg.New(db, namespace+"-other")
	if _, err = other.CompoundSuggestions(ctx, c, d); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("namespace leaked", err)
	}
	c.TenantID = "other"
	if _, err = repo.CompoundSuggestions(ctx, c, d); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("tenant leaked", err)
	}
	c.TenantID = "tenant"
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET discovery_version=1 WHERE namespace=$1 AND collection='right'`, namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.CompoundSuggestions(ctx, c, d); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("v1 evidence used for scope discovery", err)
	}
	t.Log("70 sparse same-role fields per endpoint: diversified bounded retrieval finds complete same-role and differently named late scope fields, explicit truncation, no posting explosion, namespace/tenant isolation and old-version refusal pass")
}
