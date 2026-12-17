package fileplane

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

// Enhanced provider opts into required-field conjunction and explicit output
// collection intent. The legacy probe/proposal protocol remains unchanged.
type ComparedDiscoveryProvider interface {
	RequiredFields(context.Context, string, []DiscoveryFeedback) ([]byte, error)
	Compare(context.Context, string, ComparisonContext) ([]byte, error)
}
type RequiredFieldProbe struct {
	Status string   `json:"status"`
	Fields []string `json:"fields"`
}
type ComparisonContext struct {
	View           string                         `json:"published_view"`
	Candidates     []string                       `json:"filter_collection_candidates"`
	RequiredFields []string                       `json:"required_leaf_fields"`
	Relationships  []CollectionRelation           `json:"declared_relationships"`
	Fields         map[string][]jsonprofile.Field `json:"collection_fields"`
}
type CollectionIntent struct {
	Status           string                `json:"status"`
	OutputRequest    string                `json:"output_request_quote"`
	FilterCollection string                `json:"filter_collection"`
	OutputCollection string                `json:"output_collection"`
	Relation         string                `json:"relation_id"`
	Operation        string                `json:"operation"` // records or count; no left/right enum
	Predicates       []CollectionPredicate `json:"predicates"`
}

func decodeCompared(b []byte, out any) error {
	if len(b) > 8192 || !utf8.Valid(b) {
		return ErrCatalogPage
	}
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "decode", CollectionID: "comparison"}, Slice: "one", Snapshot: "one"}, jsonprofile.DefaultLimits())
	if p.Observe(b) != nil {
		return ErrCatalogPage
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(out) != nil {
		return ErrCatalogPage
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return ErrCatalogPage
	}
	return nil
}

func requiredFieldTerms(fields []string) ([]string, error) {
	if len(fields) < 1 || len(fields) > 4 {
		return nil, ErrCatalogPage
	}
	seen, names := map[string]bool{}, map[string]bool{}
	for _, name := range fields {
		if name == "" || len(name) > 64 || !utf8.ValidString(name) || names[strings.ToLower(name)] {
			return nil, ErrCatalogPage
		}
		names[strings.ToLower(name)] = true
		parts := catalogTokens(name, false)
		if len(parts) == 0 {
			return nil, ErrCatalogPage
		}
		for _, part := range parts {
			seen[part] = true
		}
	}
	if len(seen) > 8 {
		return nil, ErrCatalogPage
	}
	terms := make([]string, 0, len(seen))
	for term := range seen {
		terms = append(terms, term)
	}
	sort.Strings(terms)
	return terms, nil
}

// Parse actual quoted JSON-path keys, including literal punctuation/escapes.
func catalogLeafName(path string) (string, bool) {
	if !strings.HasPrefix(path, "$") {
		return "", false
	}
	var last string
	for i := 1; i < len(path); {
		if strings.HasPrefix(path[i:], "[]") {
			i += 2
			continue
		}
		if !strings.HasPrefix(path[i:], `["`) {
			return "", false
		}
		start := i + 1
		i += 2
		for i < len(path) && path[i] != '"' {
			if path[i] == '\\' {
				i++
			}
			i++
		}
		if i+1 >= len(path) || path[i+1] != ']' || json.Unmarshal([]byte(path[start:i+1]), &last) != nil {
			return "", false
		}
		i += 2
	}
	return last, last != ""
}

// Examine the complete <=64 posting anchor, never a top-k prefix. At most 2 MiB
// of public summaries are decoded before refusing. No additional table/index.
func filterRequiredCatalogFields(ctx context.Context, tx *sql.Tx, ns, tenant string, keys, names []string, work *CatalogSearchWork) ([]string, error) {
	if len(keys) > 64 {
		return nil, ErrCatalogSearchBroad
	}
	rows, err := tx.QueryContext(ctx, `SELECT collection_key,summary FROM qualification.file_catalog_published WHERE namespace=$1 AND tenant_key=$2 AND collection_key=ANY($3::text[]) ORDER BY collection_key`, ns, catalogHash(tenant), keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var key string
		var raw []byte
		if err = rows.Scan(&key, &raw); err != nil {
			return nil, err
		}
		work.SchemasExamined++
		work.SchemaBytes += len(raw)
		if work.SchemaBytes > 2<<20 {
			return nil, ErrCatalogPage
		}
		var summary jsonprofile.Summary
		if json.Unmarshal(raw, &summary) != nil || !summary.Complete || len(summary.Fields) > 64 || summary.Source.TenantID != tenant || catalogHash(tenant, summary.Source.CollectionID) != key {
			return nil, ErrCatalogSearchIncomplete
		}
		present := map[string]bool{}
		for _, field := range summary.Fields {
			if name, ok := catalogLeafName(field.Path); ok {
				present[strings.ToLower(name)] = true
			}
		}
		match := true
		for _, name := range names {
			match = match && present[strings.ToLower(name)]
		}
		if match {
			out = append(out, key)
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if work.SchemasExamined != len(keys) {
		return nil, ErrCatalogSearchIncomplete
	}
	return out, nil
}

// Convert collection intent to the legacy compiler IR on the server. A valid
// quote/binding is a consistency check, NOT an oracle for natural-language intent.
func bindCollectionIntent(question string, c ComparisonContext, in CollectionIntent) (CollectionRelation, CollectionQueryProposal, error) {
	var r CollectionRelation
	if in.Status != "ready" || len(in.OutputRequest) < 2 || len(in.OutputRequest) > 256 || !strings.Contains(question, in.OutputRequest) || (in.Operation != "records" && in.Operation != "count") {
		return r, CollectionQueryProposal{}, ErrRelational
	}
	found := false
	for _, candidate := range c.Candidates {
		found = found || candidate == in.FilterCollection
	}
	if !found {
		return r, CollectionQueryProposal{}, ErrRelational
	}
	roles := 0
	for _, relation := range c.Relationships {
		if relation.Left == in.FilterCollection {
			roles++
		}
		if relation.ID == in.Relation {
			r = relation
		}
	}
	if roles != 1 {
		return r, CollectionQueryProposal{}, ErrDiscoveryAmbiguous
	}
	if r.ID == "" || r.Left != in.FilterCollection {
		return r, CollectionQueryProposal{}, ErrRelational
	}
	side := ""
	if in.OutputCollection == r.Left {
		side = "left"
	} else if in.OutputCollection == r.Right {
		side = "right"
	}
	if side == "" {
		return r, CollectionQueryProposal{}, ErrRelational
	}
	q := CollectionQueryProposal{Status: "ready", Relation: r.ID, Result: side + "_" + in.Operation, Predicates: append([]CollectionPredicate(nil), in.Predicates...)}
	// Do not let model ranking choose between structurally indistinguishable
	// sources. Every alternative must lack at least one selected predicate path.
	paths := map[string]bool{}
	for _, pred := range q.Predicates {
		for _, field := range c.Fields[r.Left] {
			if field.ID == pred.Field {
				paths[field.Path] = true
			}
		}
	}
	for _, candidate := range c.Candidates {
		if candidate == r.Left {
			continue
		}
		missing := false
		for path := range paths {
			present := false
			for _, field := range c.Fields[candidate] {
				present = present || field.Path == path
			}
			missing = missing || !present
		}
		if !missing {
			return r, CollectionQueryProposal{}, ErrDiscoveryAmbiguous
		}
	}
	return r, q, nil
}

func (p *Plane) planComparedCollection(ctx context.Context, ns, tenant, question string, relations []CollectionRelation, provider ComparedDiscoveryProvider) (*DiscoveredCollectionPlan, error) {
	// Caller has already validated namespace, tenant, question and declarations.
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	out := &DiscoveredCollectionPlan{Status: "abstained", namespace: ns, tenant: tenant}
	var feedback []DiscoveryFeedback
	for out.ProbeCalls < 3 {
		out.ProbeCalls++
		// Deep-copy feedback across the untrusted provider boundary.
		copyBytes, _ := json.Marshal(feedback)
		var copied []DiscoveryFeedback
		_ = json.Unmarshal(copyBytes, &copied)
		b, err := provider.RequiredFields(ctx, question, copied)
		if err != nil {
			return nil, err
		}
		var probe RequiredFieldProbe
		if err = decodeCompared(b, &probe); err != nil {
			return nil, err
		}
		if probe.Status == "abstained" && len(probe.Fields) == 0 {
			return out, nil
		}
		if probe.Status != "search" {
			return nil, ErrCatalogPage
		}
		terms, err := requiredFieldTerms(probe.Fields)
		if err != nil {
			return nil, err
		}
		result, err := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: tenant, Terms: terms, RequiredFields: probe.Fields, PublishedView: out.PublishedView})
		if errors.Is(err, ErrCatalogSearchBroad) {
			feedback = append(feedback, DiscoveryFeedback{Reason: "too many complete candidate schemas; add another required field that distinguishes the filter collection, not additional alternatives"})
			continue
		}
		if err != nil {
			return nil, err
		}
		out.PublishedView = result.PublishedView
		out.LiveCoverageComplete = result.LiveCoverageComplete
		out.SearchWork.Probes += result.Work.Probes
		out.SearchWork.PostingRows += result.Work.PostingRows
		out.SearchWork.MembershipChecks += result.Work.MembershipChecks
		out.SearchWork.CardsRead += result.Work.CardsRead
		out.SearchWork.SchemasExamined += result.Work.SchemasExamined
		out.SearchWork.SchemaBytes += result.Work.SchemaBytes
		out.SearchWork.IntersectionQueries += result.Work.IntersectionQueries
		out.SearchWork.IntersectionRows += result.Work.IntersectionRows
		if len(result.Candidates) == 0 {
			if out.ProbeCalls < 3 {
				evidence, e := p.groundDiscoveryHints(ctx, ns, tenant, out.PublishedView, probe.Fields)
				if e != nil {
					return nil, e
				}
				out.GroundingChecks += evidence.Checks
				feedback = append(feedback, DiscoveryFeedback{Reason: "no schema has every exact leaf name; indexed_terms are only observed components, not complete field names or aliases. Refine actual leaf names without inventing values or assuming zero data", IndexedTerms: evidence.Terms, AbsentTerm: result.AbsentTerm})
			}
			continue
		}
		if len(result.Candidates) > 4 {
			feedback = append(feedback, DiscoveryFeedback{Reason: "comparison has more than four candidates; refine required fields without selecting an arbitrary subset"})
			continue
		}
		c := ComparisonContext{View: out.PublishedView, RequiredFields: append([]string(nil), probe.Fields...), Fields: map[string][]jsonprofile.Field{}}
		needed := map[string]bool{}
		for _, card := range result.Candidates {
			c.Candidates = append(c.Candidates, card.Collection)
			needed[card.Collection] = true
		}
		for _, r := range relations {
			for _, candidate := range c.Candidates {
				if r.Left == candidate {
					c.Relationships = append(c.Relationships, r)
					needed[r.Right] = true
				}
			}
		}
		if len(needed) > 8 {
			return nil, ErrCatalogSearchBroad
		}
		var cols []string
		for col := range needed {
			cols = append(cols, col)
		}
		sort.Strings(cols)
		for i := 0; i < len(cols); i += 4 {
			fields, e := p.ReadPublishedFields(ctx, ns, tenant, out.PublishedView, cols[i:min(i+4, len(cols))])
			if e != nil {
				return nil, e
			}
			out.LiveCoverageComplete = out.LiveCoverageComplete && fields.LiveCoverageComplete
			for col, fs := range fields.Fields {
				c.Fields[col] = fs
			}
		}
		encoded, _ := json.Marshal(c)
		if len(encoded) > 30<<10 {
			return nil, ErrCatalogPage
		}
		var copyContext ComparisonContext
		_ = json.Unmarshal(encoded, &copyContext)
		out.PlanCalls++
		b, err = provider.Compare(ctx, question, copyContext)
		if err != nil {
			return nil, err
		}
		var intent CollectionIntent
		if err = decodeCompared(b, &intent); err != nil {
			return nil, err
		}
		if intent.Status == "abstained" || intent.Status == "clarify" {
			return out, nil
		}
		r, proposal, err := bindCollectionIntent(question, c, intent)
		if err != nil {
			return nil, err
		}
		if _, _, err = relationalSQL(ns, tenant, 1, []string{"validation"}, RelationalContext{View: c.View, Relation: r, Fields: c.Fields}, proposal); err != nil {
			return nil, err
		}
		out.Status = "planned"
		out.relation = r
		out.proposal = proposal
		return out, nil
	}
	return nil, ErrDiscoveryBudget
}
