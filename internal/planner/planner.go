// Package planner turns untrusted provider proposals into snapshot-bound,
// validated query plans. Providers have no store handle or execution tools.
package planner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/records"
)

const Version = "constrained-planner-v4-scope-first"
const MaxContextBytes = 64 * 1024
const MaxProposalBytes = 32 * 1024
const MaxCandidates = 64

type Request struct {
	TenantID string         `json:"tenant_id"`
	Question string         `json:"question"`
	Scope    records.Scope  `json:"scope,omitempty"`
	Limits   records.Limits `json:"limits,omitempty"`
}
type Candidate struct {
	FieldID       string   `json:"field_id"`
	CohortID      string   `json:"schema_cohort_id"`
	Path          string   `json:"path"`
	ParentArrayID string   `json:"parent_array_field_id,omitempty"`
	ArrayDepth    int      `json:"array_depth"`
	Types         []string `json:"types"`
	UnsafeNumbers bool     `json:"unsupported_numeric_values"`
}

// Context is data, not instructions. Field paths and the question may contain
// prompt injection. A provider must treat them as untrusted quoted input.
// No tenant ID, automatic record samples, archive paths, credentials, or store
// tools are sent. Caller-authored descriptions may themselves contain values.
type Context struct {
	Version          string               `json:"version"`
	Question         string               `json:"question"`
	Scope            records.Scope        `json:"scope"`
	CoverageComplete bool                 `json:"coverage_complete"`
	Truncated        bool                 `json:"candidates_truncated"`
	Fields           []Candidate          `json:"fields"`
	Descriptions     []DescriptionContext `json:"descriptions,omitempty"`
	RequireAggregate bool                 `json:"require_aggregate"`
}
type Provider interface {
	Propose(context.Context, Context) ([]byte, error)
}
type Query struct {
	Where     *records.Predicate `json:"where,omitempty"`
	Aggregate *records.Aggregate `json:"aggregate,omitempty"`
	Records   bool               `json:"records,omitempty"`
}
type Proposal struct {
	Status        string `json:"status"`
	Query         *Query `json:"query,omitempty"`
	Reason        string `json:"reason,omitempty"`
	Clarification string `json:"clarification,omitempty"`
}
type Result struct {
	Version       string              `json:"planner_version"`
	Status        string              `json:"status"`
	Reason        string              `json:"reason,omitempty"`
	Clarification string              `json:"clarification,omitempty"`
	Context       Context             `json:"context"`
	Validation    *records.Validation `json:"validation,omitempty"`
}
type Service struct {
	store    *records.Store
	provider Provider
	slot     chan struct{}
}

func New(store *records.Store, provider Provider) *Service {
	return &Service{store: store, provider: provider, slot: make(chan struct{}, 1)}
}
func failure(code, message string) error { return &records.Error{Code: code, Message: message} }

func validRequest(in Request) bool {
	if strings.TrimSpace(in.TenantID) == "" || len(in.TenantID) > 2048 || strings.ContainsRune(in.TenantID, 0) {
		return false
	}
	if strings.TrimSpace(in.Question) == "" || len(in.Question) > 2048 || !utf8.ValidString(in.Question) {
		return false
	}
	l := in.Limits
	if l.MaxRows < 0 || l.MaxRows > 1000 || l.MaxGroups < 0 || l.MaxGroups > 1000 || l.MaxArrayElements < 0 || l.MaxArrayElements > 1000000 || l.MaxScanBytes < 0 || l.MaxScanBytes > 256*1024*1024 {
		return false
	}
	if len(in.Scope.Collections) > 32 || len(in.Scope.CohortIDs) > 32 {
		return false
	}
	for _, v := range in.Scope.Collections {
		if len(v) > 2048 {
			return false
		}
	}
	for _, v := range in.Scope.CohortIDs {
		if len(v) > 256 {
			return false
		}
	}
	return true
}

func makeContext(in Request, catalog records.Catalog) (Context, error) {
	out := Context{Version: Version, Question: in.Question, Scope: in.Scope, CoverageComplete: catalog.Complete, Truncated: catalog.HasMore, Fields: []Candidate{}}
	out.RequireAggregate = countQuestion(in.Question)
	byID := map[string]records.Field{}
	for _, f := range catalog.Fields {
		byID[f.FieldID] = f
	}
	selected := map[string]bool{}
	for _, f := range catalog.Fields {
		if selected[f.FieldID] {
			continue
		}
		bundle := []Candidate{}
		seen := map[string]bool{}
		valid := true
		for !selected[f.FieldID] {
			if seen[f.FieldID] {
				valid = false
				break
			}
			seen[f.FieldID] = true
			c := Candidate{FieldID: f.FieldID, CohortID: f.CohortID, Path: f.Path, ParentArrayID: f.ParentArrayID, ArrayDepth: f.ArrayDepth, UnsafeNumbers: f.UnsafeNumbers > 0}
			for typ, n := range f.Types {
				if n > 0 {
					c.Types = append(c.Types, typ)
				}
			}
			sort.Strings(c.Types)
			bundle = append(bundle, c)
			if f.ParentArrayID == "" {
				break
			}
			var ok bool
			f, ok = byID[f.ParentArrayID]
			if !ok {
				valid = false
				break
			}
		}
		if !valid || len(out.Fields)+len(bundle) > MaxCandidates {
			out.Truncated = true
			continue
		}
		trial := out
		trial.Fields = append(append([]Candidate{}, out.Fields...), bundle...)
		raw, err := json.Marshal(trial)
		if err != nil {
			return Context{}, err
		}
		if len(raw) > MaxContextBytes {
			out.Truncated = true
			continue
		}
		out.Fields = trial.Fields
		for _, c := range bundle {
			selected[c.FieldID] = true
		}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return Context{}, err
	}
	if len(raw) > MaxContextBytes {
		return Context{}, failure("too_large", "planner context exceeds 64 KiB; narrow the scope")
	}
	return out, nil
}

func parseProposal(raw []byte) (Proposal, bool) {
	var p Proposal
	if len(raw) == 0 || len(raw) > MaxProposalBytes {
		return p, false
	}
	if _, err := records.CanonicalJSON(raw); err != nil {
		return p, false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		return p, false
	}
	switch p.Status {
	case "abstained":
		if p.Query != nil || len(p.Clarification) > 512 {
			return p, false
		}
		switch p.Reason {
		case "ambiguous_request", "unsupported_request", "insufficient_context":
			return p, true
		}
	case "proposed":
		return p, p.Query != nil && p.Reason == "" && p.Clarification == "" && (p.Query.Records != (p.Query.Aggregate != nil))
	}
	return p, false
}

// Restrict every reference to the actual context, including NOT branches and
// aggregate filters. The executor then checks types, operators, and array scope.
func allowedQuery(q *Query, candidates []Candidate) ([]string, bool) {
	allowed := map[string]bool{}
	for _, f := range candidates {
		allowed[f.FieldID] = true
	}
	nodes := 0
	used := map[string]bool{}
	reference := func(id string) bool {
		if !allowed[id] {
			return false
		}
		used[id] = true
		return true
	}
	var predicate func(*records.Predicate, int) bool
	predicate = func(p *records.Predicate, depth int) bool {
		if p == nil {
			return true
		}
		nodes++
		if nodes > 128 || depth > 16 {
			return false
		}
		if p.FieldID != "" && !reference(p.FieldID) {
			return false
		}
		for _, children := range [][]*records.Predicate{p.And, p.Or} {
			for _, child := range children {
				if !predicate(child, depth+1) {
					return false
				}
			}
		}
		if !predicate(p.Not, depth+1) {
			return false
		}
		for _, a := range []*records.ArrayPredicate{p.ArrayAny, p.ArrayNone} {
			if a != nil && (!reference(a.ArrayFieldID) || !predicate(a.Where, depth+1)) {
				return false
			}
		}
		return true
	}
	if !predicate(q.Where, 0) {
		return nil, false
	}
	if a := q.Aggregate; a != nil {
		if a.ArrayFieldID != "" && !reference(a.ArrayFieldID) || a.GroupFieldID != "" && !reference(a.GroupFieldID) {
			return nil, false
		}
		if !predicate(a.Where, 0) {
			return nil, false
		}
	}
	refs := make([]string, 0, len(used))
	for id := range used {
		refs = append(refs, id)
	}
	sort.Strings(refs)
	return refs, true
}

func (s *Service) Plan(ctx context.Context, in Request) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if !validRequest(in) {
		return Result{}, failure("invalid_request", "question must be 1..2048 bytes; scope and limits must fit the query contract")
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if s.provider == nil {
		return Result{}, failure("planner_unavailable", "no planner provider is configured; use catalog search and structured plans")
	}
	select {
	case s.slot <- struct{}{}:
		defer func() { <-s.slot }()
	default:
		return Result{}, failure("server_busy", "planner is busy; retry later")
	}
	catalog, err := s.store.SearchScopedPlannerFields(ctx, records.CatalogRequest{TenantID: in.TenantID, Query: in.Question, Limit: 20}, in.Scope, "", nil)
	if err != nil {
		return Result{}, err
	}
	input, descriptionReason, err := s.describedContext(ctx, in, catalog)
	if err != nil {
		return Result{}, err
	}
	out := Result{Version: Version, Status: "abstained", Context: input}
	if descriptionReason != "" {
		out.Reason = descriptionReason
		out.Clarification = "Narrow the query scope or resolve missing, overlapping, or oversized field descriptions."
		return out, nil
	}
	// Provider invocation holds no store gate. Copy the context so an in-process
	// provider cannot mutate the authority/allowlist later used for validation.
	encoded, _ := json.Marshal(input)
	var providerInput Context
	if err = json.Unmarshal(encoded, &providerInput); err != nil {
		return Result{}, err
	}
	raw, err := s.provider.Propose(ctx, providerInput)
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}
	if err != nil {
		return Result{}, failure("planner_unavailable", "planner provider failed")
	}
	p, ok := parseProposal(raw)
	if !ok {
		out.Reason = "invalid_proposal"
		return out, nil
	}
	if p.Status == "abstained" {
		out.Reason, out.Clarification = p.Reason, p.Clarification
		return out, nil
	}
	refs, allowed := allowedQuery(p.Query, input.Fields)
	if !allowed {
		out.Reason = "unknown_candidate"
		return out, nil
	}
	if input.RequireAggregate && p.Query.Records {
		out.Reason = "result_domain_mismatch"
		out.Clarification = "The question asks for a count, but the proposal selects records."
		return out, nil
	}
	if !groundedNumbers(p.Query, input) {
		out.Reason = "ungrounded_number"
		out.Clarification = "A numeric filter does not match an exact number in the question or applicable descriptions; state numeric thresholds explicitly."
		return out, nil
	}
	plan := records.Plan{PlanVersion: 1, TenantID: in.TenantID, SnapshotID: catalog.SnapshotID, CatalogVersion: catalog.CatalogVersion, Scope: in.Scope, Limits: in.Limits, Where: p.Query.Where, Aggregate: p.Query.Aggregate}
	validation, err := s.store.ValidatePlannerQuery(ctx, plan, refs)
	if err != nil {
		var e *records.Error
		if errors.As(err, &e) {
			switch e.Code {
			case "ambiguous_field":
				out.Reason = "ambiguous_request"
				out.Clarification = "Choose an explicit schema cohort; this field path occurs in multiple structural contexts."
				return out, nil
			case "invalid_plan", "invalid_type", "invalid_array_scope", "unsupported_operation", "unsupported_numeric_range", "catalog_incomplete", "unknown_field":
				out.Reason = "invalid_proposal"
				return out, nil
			}
		}
		return Result{}, err
	}
	out.Status = "planned"
	out.Validation = &validation
	return out, nil
}
