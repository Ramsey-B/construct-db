package fileplane

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

var ErrDiscoveryAmbiguous = errors.New("discovered collections do not identify one declared relationship; clarify scope or relationship")
var ErrDiscoveryBudget = errors.New("discovery model/tool budget exhausted")

type DiscoveryFeedback struct {
	Reason       string   `json:"reason"`
	AbsentTerm   string   `json:"absent_term,omitempty"`
	IndexedTerms []string `json:"indexed_terms,omitempty"` // observed components, not synonyms or query authority
}
type DiscoveryProbe struct {
	Status string   `json:"status"`
	Terms  []string `json:"terms"`
}

// Provider cannot choose tenant, namespace, physical SQL or grant relationships.
// These methods perform inference only. No record body enters this boundary.
type DiscoveryPlannerProvider interface {
	Probe(context.Context, string, []DiscoveryFeedback) ([]byte, error)
	Propose(context.Context, string, RelationalContext) ([]byte, error)
}

type DiscoveredCollectionPlan struct {
	Status               string            `json:"status"`
	PublishedView        string            `json:"published_view"`
	LiveCoverageComplete bool              `json:"live_coverage_complete"`
	ProbeCalls           int               `json:"probe_calls"`
	PlanCalls            int               `json:"plan_calls"`
	GroundingChecks      int               `json:"grounding_checks"`
	SearchWork           CatalogSearchWork `json:"search_work"`
	namespace, tenant    string
	relation             CollectionRelation
	proposal             CollectionQueryProposal
}

func decodeDiscoveryProbe(b []byte) (DiscoveryProbe, error) {
	var out DiscoveryProbe
	if len(b) > 2048 || !utf8.Valid(b) {
		return out, ErrCatalogPage
	}
	prof, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "decode", CollectionID: "probe"}, Slice: "one", Snapshot: "one"}, jsonprofile.DefaultLimits())
	if prof.Observe(b) != nil {
		return out, ErrCatalogPage
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(&out) != nil {
		return out, ErrCatalogPage
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return out, ErrCatalogPage
	}
	if out.Status == "abstained" && len(out.Terms) == 0 {
		return out, nil
	}
	if out.Status != "search" || len(out.Terms) == 0 || len(out.Terms) > 8 {
		return out, ErrCatalogPage
	}
	return out, nil
}

// The model offers alternative structural hints, not an AND data predicate.
// Union complete lexical probe results; never ignore an overflowing hint. Camel
// case is normalized with the SAME tokenizer as indexed field names. A compound
// hint uses its components conjunctively; separate hints are alternatives.
func (p *Plane) discoverHints(ctx context.Context, ns, tenant, view string, hints []string) (*CatalogSearchResult, error) {
	if len(hints) == 0 || len(hints) > 8 {
		return nil, ErrCatalogPage
	}
	out := &CatalogSearchResult{PublishedView: view, LiveCoverageComplete: true, LexicalComplete: true, Candidates: []CatalogDiscoveryCard{}}
	seen := map[string]bool{}
	groups, _, err := discoveryHintTerms(hints)
	if err != nil {
		return nil, err
	}
	for _, terms := range groups {
		found, err := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: tenant, Terms: terms, PublishedView: out.PublishedView})
		if err != nil {
			return nil, err
		}
		out.PublishedView = found.PublishedView
		out.LiveCoverageComplete = out.LiveCoverageComplete && found.LiveCoverageComplete
		if found.AbsentTerm != "" {
			out.AbsentTerm = found.AbsentTerm
		}
		for _, card := range found.Candidates {
			if !seen[card.CollectionKey] {
				seen[card.CollectionKey] = true
				out.Candidates = append(out.Candidates, card)
			}
		}
		if len(out.Candidates) > 16 {
			return nil, ErrCatalogSearchBroad
		}
	}
	sort.Slice(out.Candidates, func(i, j int) bool { return out.Candidates[i].CollectionKey < out.Candidates[j].CollectionKey })
	out.NeedsSelection = len(out.Candidates) > 1
	return out, nil
}

// At most three lexical probes and one relational proposal. Declared relations
// are supplied by trusted server policy (max16), NOT inferred from lexical hits.
// This first planner slice refuses multiple candidate collections/roles rather
// than silently narrowing a question that may require a union.
func (p *Plane) PlanDiscoveredCollection(ctx context.Context, ns, tenant, question string, relations []CollectionRelation, provider DiscoveryPlannerProvider) (*DiscoveredCollectionPlan, error) {
	if provider == nil || len(question) == 0 || len(question) > 2048 || !utf8.ValidString(question) || len(relations) > 16 || !namespacePattern.MatchString(ns) || (jsonprofile.Collection{TenantID: tenant, CollectionID: "validation"}).Validate() != nil {
		return nil, ErrCatalogPage
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	relations = append([]CollectionRelation(nil), relations...)
	seen := map[string]bool{}
	for _, r := range relations {
		if !relationValid(tenant, r) || seen[r.ID] {
			return nil, ErrRelational
		}
		seen[r.ID] = true
	}
	if compared, ok := provider.(ComparedDiscoveryProvider); ok {
		return p.planComparedCollection(ctx, ns, tenant, question, relations, compared)
	}
	out := &DiscoveredCollectionPlan{Status: "abstained", namespace: ns, tenant: tenant}
	var feedback []DiscoveryFeedback
	for out.ProbeCalls < 3 {
		out.ProbeCalls++
		providerFeedback := append([]DiscoveryFeedback(nil), feedback...)
		for i := range providerFeedback {
			providerFeedback[i].IndexedTerms = append([]string(nil), feedback[i].IndexedTerms...)
		}
		b, err := provider.Probe(ctx, question, providerFeedback)
		if err != nil {
			return nil, err
		}
		probe, err := decodeDiscoveryProbe(b)
		if err != nil {
			return nil, err
		}
		if probe.Status == "abstained" {
			return out, nil
		}
		found, err := p.discoverHints(ctx, ns, tenant, out.PublishedView, probe.Terms)
		if errors.Is(err, ErrCatalogSearchBroad) {
			feedback = append(feedback, DiscoveryFeedback{Reason: "structural probe too broad; refine terms"})
			continue
		}
		if err != nil {
			return nil, err
		}
		out.PublishedView = found.PublishedView
		out.LiveCoverageComplete = found.LiveCoverageComplete
		if len(found.Candidates) == 0 {
			// Do not silently weaken conjunctions or authorize a query from
			// components. Give the next bounded probe actual index vocabulary.
			if out.ProbeCalls < 3 {
				evidence, err := p.groundDiscoveryHints(ctx, ns, tenant, out.PublishedView, probe.Terms)
				if err != nil {
					return nil, err
				}
				out.GroundingChecks += evidence.Checks
				feedback = append(feedback, DiscoveryFeedback{Reason: "no compound matches; indexed_terms are existing components of your hints, not proof of meaning, co-occurrence, a relationship, or current data coverage; use relevant indexed terms to refine the next probe", AbsentTerm: found.AbsentTerm, IndexedTerms: evidence.Terms})
			}
			continue
		}
		if len(found.Candidates) != 1 {
			return nil, ErrDiscoveryAmbiguous
		}
		var eligible []CollectionRelation
		for _, r := range relations {
			if r.Left == found.Candidates[0].Collection {
				eligible = append(eligible, r)
			}
		}
		if len(eligible) != 1 {
			return nil, ErrDiscoveryAmbiguous
		}
		r := eligible[0]
		fields, err := p.ReadPublishedFields(ctx, ns, tenant, out.PublishedView, []string{r.Left, r.Right})
		if err != nil {
			return nil, err
		}
		c := RelationalContext{Evidence: "published-schema-not-execution-authority", View: out.PublishedView, Relation: r, Fields: fields.Fields}
		out.LiveCoverageComplete = out.LiveCoverageComplete && fields.LiveCoverageComplete
		// Copy mutable fields before invoking a provider implementation.
		encoded, _ := json.Marshal(c)
		var providerContext RelationalContext
		_ = json.Unmarshal(encoded, &providerContext)
		out.PlanCalls++
		b, err = provider.Propose(ctx, question, providerContext)
		if err != nil {
			return nil, err
		}
		proposal, err := DecodeCollectionQuery(b)
		if err != nil {
			return nil, err
		}
		if proposal.Status == "abstained" {
			return out, nil
		}
		if _, _, err = relationalSQL(ns, tenant, 1, []string{"validation"}, c, proposal); err != nil {
			return nil, err
		}
		out.Status = "planned"
		out.relation = r
		out.proposal = proposal
		return out, nil
	}
	return nil, ErrDiscoveryBudget
}

// Validate catalog version/coverage in the SAME publication-locked transaction
// as current schema admission and the data pin. Never upgrade stale discovery
// into a complete answer merely because the selected fields still compile.
func (p *Plane) PrepareDiscoveredQuery(ctx context.Context, reader string, plan *DiscoveredCollectionPlan) (*PreparedCollectionQuery, error) {
	if plan == nil || plan.Status != "planned" || plan.PublishedView == "" {
		return nil, ErrRelational
	}
	guard := func(tx *sql.Tx) error {
		actual, err := publishedCatalogView(ctx, tx, plan.namespace, plan.tenant)
		if err != nil {
			return err
		}
		if actual != plan.PublishedView {
			return ErrCatalogView
		}
		var gap bool
		if err = tx.QueryRowContext(ctx, catalogPublishedGapsSQL, plan.namespace, catalogHash(plan.tenant)).Scan(&gap); err != nil {
			return err
		}
		if gap {
			return ErrCatalogSearchIncomplete
		}
		return nil
	}
	return p.prepareCollectionQueryGuarded(ctx, plan.namespace, plan.tenant, reader, "", plan.relation, plan.proposal, nil, guard)
}
