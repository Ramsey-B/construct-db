package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestComposeDiscoveryPressure(t *testing.T) {
	if os.Getenv("FILEPLANE_DISCOVERY_PRESSURE") != "1" {
		t.Skip("explicit populated-catalog qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	hosted := os.Getenv("FILEPLANE_PRESSURE_MODEL") == "1"
	compared := os.Getenv("FILEPLANE_PRESSURE_COMPARED") == "1"
	maxCalls := 0
	if hosted {
		n, err := strconv.Atoi(os.Getenv("FILEPLANE_PRESSURE_MAX_CALLS"))
		if err != nil || n < 1 || n > 96 {
			t.Fatal("explicit hosted budget 1..96 required")
		}
		maxCalls = n
	}
	f := loadPressureFixture(t)
	fields := pressureFields(t, f)
	var relations []CollectionRelation
	for _, r := range f.Relationships {
		relations = append(relations, pressureRelation(t, fields, r))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 14*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	used := 0
	var ladder []map[string]any
	report := map[string]any{"profile": f.Version, "fixture_sha256": pressureFixtureDigest, "hosted": hosted, "max_model_calls": maxCalls, "scale_qualified": false, "independent_holdout": false, "raw_scan_budget_bytes": 8 << 20}
	report["planner_contract"] = "legacy-union-side-v1"
	if compared {
		report["planner_contract"] = "compared-fields-intent-v1"
	}
	defer func() {
		report["model_calls"], report["ladder"] = used, ladder
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		t.Logf("PRESSURE_EVIDENCE %s", mustJSON(report))
	}()
	stopHosted := false
	for _, noise := range f.Rungs {
		rung := map[string]any{"distractor_collections": noise}
		ladder = append(ladder, rung)
		ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
		rung["namespace"] = ns
		setupStart := time.Now()
		raw := pressurePopulate(l, ns, f, noise)
		rung["setup_ms"] = time.Since(setupStart).Milliseconds()
		var collections, published, ready int
		l.must(p.DB.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM qualification.file_catalog_collections WHERE namespace=$1 AND tenant='a'),
 (SELECT count(*) FROM qualification.file_catalog_published WHERE namespace=$1 AND tenant='a' AND (summary->>'records_profiled')::bigint>0),
 (SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND prefix='' AND status='ready' AND search_state='ready' AND published_ready)`, ns).Scan(&collections, &published, &ready))
		rung["registered_collections"], rung["populated_published_cards"], rung["ready_roots"] = collections, published, ready
		if collections != 6+noise || published != collections || ready != collections {
			t.Fatal("not fully populated", rung)
		}
		// Controlled lookup measurement is separate from model-selected probes.
		lookup, e := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: []string{"parcels", "tracking", "code", "service", "level"}})
		l.must(e)
		if !lookup.LiveCoverageComplete || len(lookup.Candidates) != 1 || lookup.Candidates[0].Collection != "c101" {
			t.Fatal("controlled lookup", lookup)
		}
		rung["controlled_lookup_work"] = lookup.Work
		if lookup.Work.PostingRows > 130 || lookup.Work.MembershipChecks > 256 || lookup.Work.CardsRead != 1 {
			t.Fatal("controlled lookup exceeded work bound", lookup.Work)
		}
		counts := map[string]int{}
		var observations []map[string]any
		rung["outcomes"], rung["cases"] = counts, observations
		for _, tc := range f.Cases {
			observation := map[string]any{"case": tc.ID, "expected_refusal": tc.Refuse, "question": tc.Question}
			observations = append(observations, observation)
			rung["cases"] = observations
			if hosted && (used >= maxCalls || stopHosted) {
				outcome := "not_run_budget"
				if stopHosted {
					outcome = "not_run_provider_failure"
				}
				observation["outcome"] = outcome
				counts[outcome]++
				t.Error("pressure case not run", tc.ID)
				continue
			}
			allowed := append([]CollectionRelation(nil), relations...)
			if tc.Extra != nil {
				allowed = append(allowed, pressureRelation(t, fields, *tc.Extra))
			}
			golden := pressureGolden(t, fields, allowed, tc)
			var calls []map[string]any
			providerFailed := false
			provider := discoveryTestProvider{
				probe: func(c context.Context, question string, feedback []DiscoveryFeedback) ([]byte, error) {
					if !hosted {
						return json.Marshal(DiscoveryProbe{Status: "search", Terms: tc.Hints})
					}
					if used >= maxCalls {
						return nil, errPressureCallBudget
					}
					used++
					b, m, e := discoveryModelProbe(c, question, feedback)
					m["phase"], m["synthetic_feedback"] = "probe", feedback
					if probe, de := decodeDiscoveryProbe(b); de == nil {
						m["synthetic_probe"] = probe
					}
					calls = append(calls, m)
					providerFailed = e != nil
					return b, e
				},
				plan: func(c context.Context, question string, context RelationalContext) ([]byte, error) {
					if !hosted {
						encoded, _ := json.Marshal(context)
						calls = append(calls, map[string]any{"phase": "scripted_plan", "schema_context_bytes": len(encoded)})
						return json.Marshal(golden)
					}
					if used >= maxCalls {
						return nil, errPressureCallBudget
					}
					used++
					proposal, m, e := relationalModelCall(c, question, context)
					m["phase"] = "plan"
					if e == nil {
						m["synthetic_proposal"] = proposal
					}
					calls = append(calls, m)
					providerFailed = e != nil
					if e != nil {
						return nil, e
					}
					return json.Marshal(proposal)
				},
			}
			var selected DiscoveryPlannerProvider = provider
			if compared {
				selected = comparedTestProvider{discoveryTestProvider: provider,
					fields: func(c context.Context, question string, feedback []DiscoveryFeedback) ([]byte, error) {
						if !hosted {
							var names []string
							for _, pred := range tc.Predicates {
								name, ok := catalogLeafName(pred.Path)
								if !ok {
									t.Fatal("invalid fixture path")
								}
								names = append(names, name)
							}
							// Refusal cases have no predicates; reuse their frozen scripted scope hint.
							if len(names) == 0 {
								names = []string{strings.Fields(tc.Hints[0])[0]}
							}
							return json.Marshal(RequiredFieldProbe{Status: "search", Fields: names})
						}
						if used >= maxCalls {
							return nil, errPressureCallBudget
						}
						used++
						b, m, e := requiredFieldsModelCall(c, question, feedback)
						m["phase"], m["synthetic_feedback"] = "required_fields", feedback
						// Bounded synthetic output helps distinguish decoding from semantic failures.
						if len(b) <= 8192 && json.Valid(b) {
							m["synthetic_response"] = json.RawMessage(b)
						}
						calls = append(calls, m)
						providerFailed = e != nil
						return b, e
					},
					compare: func(c context.Context, question string, cc ComparisonContext) ([]byte, error) {
						if !hosted {
							encoded, _ := json.Marshal(cc)
							calls = append(calls, map[string]any{"phase": "scripted_compare", "schema_context_bytes": len(encoded)})
							if tc.Refuse {
								return json.Marshal(CollectionIntent{Status: "abstained"})
							}
							var relation CollectionRelation
							for _, r := range allowed {
								if r.ID == golden.Relation {
									relation = r
								}
							}
							parts := strings.Split(golden.Result, "_")
							output := relation.Left
							if parts[0] == "right" {
								output = relation.Right
							}
							return json.Marshal(CollectionIntent{Status: "ready", OutputRequest: question, FilterCollection: relation.Left, OutputCollection: output, Relation: relation.ID, Operation: parts[1], Predicates: golden.Predicates})
						}
						if used >= maxCalls {
							return nil, errPressureCallBudget
						}
						used++
						b, m, e := comparisonModelCall(c, question, cc)
						m["phase"] = "compare"
						if len(b) <= 8192 && json.Valid(b) {
							m["synthetic_response"] = json.RawMessage(b)
						}
						calls = append(calls, m)
						providerFailed = e != nil
						return b, e
					},
				}
			}
			started := time.Now()
			plan, e := p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, allowed, selected)
			observation["calls"] = calls
			planned := plan != nil && plan.Status == "planned"
			planMatch, resultMatch := false, false
			stage := "discovery_or_validation"
			if plan != nil {
				observation["search_work"] = plan.SearchWork
				observation["probe_calls"], observation["plan_calls"], observation["grounding_checks"] = plan.ProbeCalls, plan.PlanCalls, plan.GroundingChecks
			}
			if planned && e == nil {
				observation["selected_relationship"] = plan.relation.ID
				observation["selected_collection"] = plan.relation.Left
				planMatch = pressurePlansEqual(plan.proposal, golden)
				if !tc.Refuse {
					stage = "execution"
					reader := "pressure-" + tc.ID
					var out CollectionQueryResult
					a, prepareErr := p.PrepareDiscoveredQuery(ctx, reader, plan)
					e = prepareErr
					if e == nil {
						out, e = p.ExecuteCollectionQuery(ctx, q, a)
						observation["input_files"], observation["input_bytes"], observation["execution_stats"] = a.InputFiles, a.InputBytes, out.Stats
						releaseErr := p.ReleasePin(ctx, ns, reader)
						if e == nil {
							e = releaseErr
						}
					}
					if e == nil {
						resultMatch = pressureResultMatches(tc, plan.relation, out, raw)
					}
				}
			}
			outcome := pressureOutcome(tc.Refuse, planned, planMatch, resultMatch, e)
			if providerFailed {
				stage = "provider"
				stopHosted = true
			}
			if outcome == "error" {
				outcome = stage + "_error"
			}
			observation["outcome"], observation["plan_match"], observation["result_match"], observation["elapsed_ms"] = outcome, planMatch, resultMatch, time.Since(started).Milliseconds()
			if e != nil {
				observation["error"] = e.Error()
			}
			counts[outcome]++
			t.Logf("PRESSURE_CASE rung=%d case=%s outcome=%s", noise, tc.ID, outcome)
			if outcome != "correct_answer" && outcome != "correct_refusal" {
				t.Error("pressure accuracy failure", noise, tc.ID, outcome)
			}
		}
	}
}

// Real writes plus the automatic worker, not direct SQL metadata fabrication.
// Fresh namespaces keep the raw executor's fixed file budget independent of
// incremental file accumulation; this is catalog-pressure, not sustained ingest.
func pressurePopulate(l *live, ns string, f pressureFixture, noise int) map[string]string {
	p, ctx := l.p, l.ctx
	_, e := p.CreateCollectionDomain(ctx, ns, []string{"a"}, 1)
	l.must(e)
	l.must(p.EnableLifecycle(ctx, ns))
	records := append([]pressureRecord(nil), f.Records...)
	for i := 0; i < noise; i++ {
		var body string
		switch i % 3 {
		case 0:
			body = fmt.Sprintf(`{"id":"n%d","title":"Tides","status":"open","code":"PK-7","auditLabel":"unrelated"}`, i)
		case 1:
			body = fmt.Sprintf(`{"id":"n%d","trackingCode":"PK-7","service":"support","name":"unrelated"}`, i)
		case 2:
			body = fmt.Sprintf(`{"id":"n%d","loanState":"open","requestedTitle":"Tides","category":"request"}`, i)
		}
		records = append(records, pressureRecord{Collection: fmt.Sprintf("x%04d", i), ID: "n1", Body: json.RawMessage(body)})
	}
	seen := map[string]bool{}
	var scopes []jsonprofile.Collection
	var mutations []CollectionMutation
	raw := map[string]string{}
	for _, rec := range records {
		if !seen[rec.Collection] {
			seen[rec.Collection] = true
			scopes = append(scopes, jsonprofile.Collection{TenantID: "a", CollectionID: rec.Collection})
		}
		mutations = append(mutations, CollectionMutation{Tenant: "a", Collection: rec.Collection, ID: rec.ID, Revision: 1, Body: string(rec.Body)})
		raw[rec.Collection+"/"+rec.ID] = string(rec.Body)
	}
	sort.Slice(scopes, func(i, j int) bool { return scopes[i].CollectionID < scopes[j].CollectionID })
	// Registry admission is per request, not a total collection limit. Larger
	// saturation fixtures use normal bounded batches; no runtime cap is raised.
	for i := 0; i < len(scopes); i += 256 {
		l.must(p.RegisterCollections(ctx, ns, scopes[i:min(i+256, len(scopes))]))
	}
	base, e := soakBases(ctx, p, ns)
	l.must(e)
	_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: ns, Operation: "seed", Base: base, Mutations: mutations}, 1)
	l.must(e)
	_, e = p.CloseLifecycleOperation(ctx, ns, "seed", 1)
	l.must(e)
	worker, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	errCh := make(chan error, 16)
	go func() {
		done <- p.RunCollectionProfiler(worker, l.q, ns, 25*time.Millisecond, func(err error) {
			select {
			case errCh <- err:
			default:
			}
		})
	}()
	defer func() { stop(); <-done }()
	deadline := time.NewTimer(2 * time.Minute)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		var pending int
		l.must(p.DB.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending')+
 (SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND (status<>'ready' OR (prefix='' AND (search_state<>'ready' OR NOT published_ready))))+
 (SELECT count(*) FROM qualification.file_catalog_splits WHERE namespace=$1)`, ns).Scan(&pending))
		if pending == 0 {
			return raw
		}
		select {
		case <-ctx.Done():
			l.t.Fatal(ctx.Err())
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				l.t.Log("profile observation", err)
			}
		case <-deadline.C:
			l.t.Fatal("populated catalog readiness deadline", pending)
		case <-tick.C:
		}
	}
}
