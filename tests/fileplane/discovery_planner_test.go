package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strconv"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type discoveryTestProvider struct {
	probe func(context.Context, string, []DiscoveryFeedback) ([]byte, error)
	plan  func(context.Context, string, RelationalContext) ([]byte, error)
}

func (p discoveryTestProvider) Probe(c context.Context, q string, f []DiscoveryFeedback) ([]byte, error) {
	return p.probe(c, q, f)
}
func (p discoveryTestProvider) Propose(c context.Context, q string, r RelationalContext) ([]byte, error) {
	return p.plan(c, q, r)
}

func TestDiscoveryProbeContract(t *testing.T) {
	for _, b := range []string{`{"status":"search","terms":["id"],"tenant":"other"}`, `{"status":"search","status":"abstained","terms":[]}`, `{"status":"search","terms":[]}`, `{} {}`, `{"status":"abstained","terms":["x"]}`} {
		if _, err := decodeDiscoveryProbe([]byte(b)); err == nil {
			t.Fatal("accepted unsafe probe", b)
		}
	}
	for _, b := range []string{`{"status":"search","terms":["software","version"]}`, `{"status":"abstained","terms":[]}`} {
		if _, err := decodeDiscoveryProbe([]byte(b)); err != nil {
			t.Fatal(err)
		}
	}
	s := jsonprofile.Summary{Fields: []jsonprofile.Field{{ID: "f", Path: `$["x"]`, Types: map[string]int64{"string": 1}, Documents: 1}}}
	fingerprint := catalogStructure(s)
	s.Fields[0].Documents = 100
	s.Fields[0].Types["string"] = 100
	if catalogStructure(s) != fingerprint {
		t.Fatal("observation counts change structural version")
	}
	s.Fields[0].Types["number"] = 1
	if catalogStructure(s) == fingerprint {
		t.Fatal("type drift omitted from version")
	}
}

func qualifyDiscoveredQueries(l *live, ns string, report map[string]any, cases []relationalCase, check func(relationalCase, CollectionQueryResult)) {
	p, ctx := l.p, l.ctx
	relations := []CollectionRelation{cases[0].Context.Relation, cases[4].Context.Relation}
	providerFor := func(tc relationalCase) discoveryTestProvider {
		terms := []string{"software", "version"}
		if tc.Context.Relation.Left == "orders" {
			terms = []string{"lines", "sku"}
		}
		return discoveryTestProvider{
			probe: func(context.Context, string, []DiscoveryFeedback) ([]byte, error) {
				return json.Marshal(DiscoveryProbe{Status: "search", Terms: terms})
			},
			plan: func(_ context.Context, _ string, c RelationalContext) ([]byte, error) {
				if c.Relation != tc.Context.Relation {
					l.t.Fatal("wrong declared relation exposed")
				}
				return json.Marshal(tc.Proposal)
			},
		}
	}
	execute := func(name string, plan *DiscoveredCollectionPlan, tc relationalCase) {
		a, e := p.PrepareDiscoveredQuery(ctx, name, plan)
		l.must(e)
		out, e := p.ExecuteCollectionQuery(ctx, l.q, a)
		l.must(e)
		check(tc, out)
		l.must(p.ReleasePin(ctx, ns, name))
	}
	for i, tc := range cases {
		plan, e := p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, relations, providerFor(tc))
		l.must(e)
		if plan.Status != "planned" || plan.ProbeCalls != 1 || plan.PlanCalls != 1 || !plan.LiveCoverageComplete {
			l.t.Fatal("unexpected discovered plan", plan)
		}
		execute(fmt.Sprintf("discovered-%d", i), plan, tc)
	}
	l.check("discovery_to_declared_relationship_to_exact_execution_six_generic_cases_no_model")
	// Replay the observed model hints: entity nouns can miss and camelCase can
	// differ from field storage. Alternative probes retain all candidates rather
	// than treating every guessed noun as a required structural conjunction.
	replayed := providerFor(cases[0])
	replayed.probe = func(context.Context, string, []DiscoveryFeedback) ([]byte, error) {
		return []byte(`{"status":"search","terms":["device","owner","user","softwareVersion"]}`), nil
	}
	replayPlan, e := p.PlanDiscoveredCollection(ctx, ns, "a", cases[0].Question, relations, replayed)
	l.must(e)
	execute("discovery-observed-hints", replayPlan, cases[0])
	l.check("replayed_model_hints_normalize_camel_case_and_union_complete_candidates")
	qualifyGroundedDiscovery(l, ns, cases, relations, execute)
	// Multiple roles are not resolved by first-match ordering.
	duplicate := relations[0]
	duplicate.ID = "another-role"
	duplicate.Description = "A different relationship role"
	if _, e := p.PlanDiscoveredCollection(ctx, ns, "a", cases[0].Question, append(append([]CollectionRelation{}, relations...), duplicate), providerFor(cases[0])); !errors.Is(e, ErrDiscoveryAmbiguous) {
		l.t.Fatal("ambiguous relation admitted", e)
	}
	bad := providerFor(cases[0])
	bad.plan = func(context.Context, string, RelationalContext) ([]byte, error) {
		q := cases[0].Proposal
		q.Relation = "invented"
		return json.Marshal(q)
	}
	if _, e := p.PlanDiscoveredCollection(ctx, ns, "a", cases[0].Question, relations, bad); !errors.Is(e, ErrRelational) {
		l.t.Fatal("invented relationship admitted", e)
	}
	bad = providerFor(cases[0])
	bad.probe = func(context.Context, string, []DiscoveryFeedback) ([]byte, error) {
		return []byte(`{"status":"search","terms":["definitelymissing"]}`), nil
	}
	if _, e := p.PlanDiscoveredCollection(ctx, ns, "a", cases[0].Question, relations, bad); !errors.Is(e, ErrDiscoveryBudget) {
		l.t.Fatal("zero metadata matches became data zero or unbounded retry", e)
	}
	// Pending live evidence leaves discovery/planning available, but cannot
	// authorize an exact answer. Restore only this fixture flag afterward.
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state='pending' WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, catalogHash("a", "devices"))
	l.must(e)
	plan, e := p.PlanDiscoveredCollection(ctx, ns, "a", cases[0].Question, relations, providerFor(cases[0]))
	l.must(e)
	if plan.LiveCoverageComplete {
		l.t.Fatal("pending metadata labeled current")
	}
	if _, e = p.PrepareDiscoveredQuery(ctx, "discovered-pending", plan); !errors.Is(e, ErrCatalogSearchIncomplete) {
		l.t.Fatal("pending discovery authorized execution", e)
	}
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state='ready' WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, catalogHash("a", "devices"))
	l.must(e)
	// Simulate an intervening metadata publication after inference. Current
	// selected fields still compile, but the discovery view must be fenced.
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_heads SET revision=revision+1 WHERE namespace=$1 AND tenant_key=$2`, ns, catalogHash("a"))
	l.must(e)
	if _, e = p.PrepareDiscoveredQuery(ctx, "discovered-stale", plan); !errors.Is(e, ErrCatalogView) {
		l.t.Fatal("stale discovery authorized execution", e)
	}
	l.check("discovery_rejects_ambiguous_invented_relationships_budget_exhaustion_pending_and_stale_admission")
	report["discovery_deterministic_cases"] = 6
	if os.Getenv("FILEPLANE_DISCOVERY_MODEL") != "1" {
		return
	}
	// Two independently scored development cases, maximum eight hosted calls
	// including any bounded probe refinements. No model retries on API errors.
	used := 0
	maxCalls := 8
	if s := os.Getenv("FILEPLANE_DISCOVERY_MAX_CALLS"); s != "" {
		n, e := strconv.Atoi(s)
		if e != nil || n < 1 || n > 8 {
			l.t.Fatal("discovery maximum calls must be 1..8")
		}
		maxCalls = n
	}
	var observations []map[string]any
	defer func() {
		report["discovery_max_calls"] = maxCalls
		report["discovery_model_calls"] = used
		report["model_calls"] = used
		report["discovery_model_cases"] = observations
	}()
	for _, i := range []int{2, 5} {
		tc := cases[i]
		observation := map[string]any{"case": tc.Name, "passed": false}
		observations = append(observations, observation)
		var calls []map[string]any
		provider := discoveryTestProvider{
			probe: func(c context.Context, q string, f []DiscoveryFeedback) ([]byte, error) {
				if used >= maxCalls {
					return nil, ErrDiscoveryBudget
				}
				used++
				b, m, e := discoveryModelProbe(c, q, f)
				// Synthetic fixture evidence only. Retain the actual feedback so
				// a pass can be distinguished from one that never exercised it.
				m["synthetic_feedback"] = f
				if probe, decodeErr := decodeDiscoveryProbe(b); decodeErr == nil {
					m["synthetic_probe"] = probe
				}
				m["phase"] = "probe"
				calls = append(calls, m)
				return b, e
			},
			plan: func(c context.Context, q string, r RelationalContext) ([]byte, error) {
				if used >= maxCalls {
					return nil, ErrDiscoveryBudget
				}
				used++
				proposal, m, e := relationalModelCall(c, q, r)
				m["phase"] = "plan"
				if e == nil {
					m["synthetic_proposal"] = proposal
				}
				calls = append(calls, m)
				if e != nil {
					return nil, e
				}
				return json.Marshal(proposal)
			},
		}
		plan, e := p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, relations, provider)
		observation["calls"] = calls
		if e != nil {
			observation["error"] = e.Error()
			l.t.Error("discovery model case failed", tc.Name)
			break
		}
		observation["probe_calls"] = plan.ProbeCalls
		observation["plan_calls"] = plan.PlanCalls
		observation["grounding_checks"] = plan.GroundingChecks
		normalize := func(q CollectionQueryProposal) CollectionQueryProposal {
			q.Predicates = append([]CollectionPredicate(nil), q.Predicates...)
			sort.Slice(q.Predicates, func(i, j int) bool { return q.Predicates[i].Field < q.Predicates[j].Field })
			return q
		}
		if plan.Status != "planned" || !reflect.DeepEqual(normalize(plan.proposal), normalize(tc.Proposal)) {
			observation["error"] = "proposal differs from independent golden"
			l.t.Error("discovery model semantic mismatch", tc.Name)
			continue
		}
		execute("model-discovered-"+tc.Name, plan, tc)
		observation["passed"] = true
	}
}
