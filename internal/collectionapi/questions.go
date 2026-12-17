package collectionapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

const QuestionVersion = "collection-question-v2"
const questionContextBytes = 64 << 10

// ModelProvider only receives bounded metadata and proposes untrusted JSON.
// Adapters own protocol, authentication and model configuration. They never
// receive a store, mutation capability, tenant credential or execution tool.
type ModelProvider interface {
	ProposeStructured(context.Context, string, []byte, map[string]any) ([]byte, error)
}

type QuestionScope struct {
	Collection string  `json:"collection"`
	After      []After `json:"after,omitempty"`
}
type QuestionRequest struct {
	RetainSnapshot          bool                             `json:"retain_snapshot,omitempty"`
	FollowUp                *QuestionFollowUp                `json:"follow_up,omitempty"`
	ClarificationResolution *QuestionClarificationResolution `json:"clarification_resolution,omitempty"`
	PreferredRelation       *RelationshipVersion             `json:"-"`
	Discover                bool                             `json:"discover,omitempty"`
	Question                string                           `json:"question"`
	Scope                   []QuestionScope                  `json:"scope"`
	Limits                  queryspec.Limits                 `json:"limits"`
	requireGrounding        bool
}
type QuestionResult struct {
	Usage                 *queryspec.BudgetReport        `json:"usage,omitempty"`
	FollowUp              *QuestionFollowUp              `json:"follow_up,omitempty"`
	Limits                queryspec.Limits               `json:"limits"`
	DescriptionNavigation *QuestionDescriptionNavigation `json:"description_navigation,omitempty"`
	FieldNavigation       *QuestionFieldNavigation       `json:"field_navigation,omitempty"`
	Discovery             *QuestionDiscovery             `json:"discovery,omitempty"`
	Version               string                         `json:"planner_version"`
	Status                string                         `json:"status"` // answered or abstained; errors use the ordinary HTTP error contract
	Reason                string                         `json:"reason,omitempty"`
	Clarification         string                         `json:"clarification,omitempty"`
	ClarificationChoices  []QuestionClarificationChoice  `json:"clarification_choices,omitempty"`
	Attempts              int                            `json:"attempts"`
	ContextBytes          int                            `json:"context_bytes"`
	Plan                  *queryspec.Plan                `json:"plan,omitempty"`
	Result                *Result                        `json:"result,omitempty"`
	Page                  *RecordPage                    `json:"page,omitempty"`
	ExecutedQueries       []Query                        `json:"executed_queries,omitempty"`
	Combination           *QuestionCombination           `json:"combination,omitempty"`
	SelectedRelationships []QuestionRelation             `json:"selected_relationships,omitempty"`
}

type QuestionCombination struct {
	Operator   string `json:"operator"`
	QueryCount int    `json:"query_count"`
}

// Compact projections deliberately omit implicit examples, tenant IDs, physical source
// addresses, record counts, actor identities and private sketches. Cardinality
// implementation evidence stays server-side; the model sees only a coarse class.
type QuestionField struct {
	ID               string                     `json:"field_id"`
	Path             string                     `json:"path"`
	Arrays           []string                   `json:"array_ancestors"`
	Types            map[string]int64           `json:"types"`
	Formats          map[string]int64           `json:"formats,omitempty"`
	ExactInt64       bool                       `json:"exact_int64"`
	CardinalityClass string                     `json:"cardinality_class,omitempty"`
	Int64Range       *QuestionInt64Range        `json:"exact_int64_range,omitempty"`
	ExactDomain      []string                   `json:"exact_domain,omitempty"`
	Examples         *jsonprofile.ValueExamples `json:"examples,omitempty"`
}

type QuestionInt64Range struct {
	Minimum int64 `json:"minimum"`
	Maximum int64 `json:"maximum"`
}

type questionFieldWire struct {
	ID               string                     `json:"field_id"`
	Path             string                     `json:"path"`
	Arrays           []string                   `json:"array_ancestors"`
	Types            map[string]int64           `json:"types"`
	Formats          map[string]int64           `json:"formats,omitempty"`
	ExactInt64       bool                       `json:"exact_int64"`
	CardinalityClass string                     `json:"cardinality_class,omitempty"`
	Int64Range       *QuestionInt64Range        `json:"exact_int64_range,omitempty"`
	ExactDomain      []string                   `json:"exact_domain,omitempty"`
	Examples         *jsonprofile.ValueExamples `json:"examples,omitempty"`
}

func presenceMap(values map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(values))
	for key, count := range values {
		if count > 0 {
			out[key] = 1
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (field QuestionField) MarshalJSON() ([]byte, error) {
	return json.Marshal(questionFieldWire{
		ID: field.ID, Path: field.Path, Arrays: field.Arrays,
		Types: presenceMap(field.Types), Formats: presenceMap(field.Formats),
		ExactInt64: field.ExactInt64, CardinalityClass: field.CardinalityClass,
		Int64Range: field.Int64Range, ExactDomain: field.ExactDomain, Examples: field.Examples,
	})
}

func (field *QuestionField) UnmarshalJSON(raw []byte) error {
	var wire questionFieldWire
	if err := json.Unmarshal(raw, &wire); err != nil {
		return err
	}
	*field = QuestionField{
		ID: wire.ID, Path: wire.Path, Arrays: wire.Arrays,
		Types: wire.Types, Formats: wire.Formats, ExactInt64: wire.ExactInt64,
		CardinalityClass: wire.CardinalityClass, Int64Range: wire.Int64Range,
		ExactDomain: wire.ExactDomain, Examples: wire.Examples,
	}
	return nil
}

func questionCardinalityClass(field jsonprofile.Field) string {
	eligible := field.Types["string"] + field.Types["number"] + field.Types["boolean"]
	if eligible == 0 || field.Cardinality.Coverage == "not_applicable" {
		return ""
	}
	if field.Cardinality.Coverage != "complete" {
		return "unknown"
	}
	if field.DistinctEstimate <= 32 {
		return "low"
	}
	if field.DistinctEstimate >= float64(eligible)*0.95 {
		return "near_unique"
	}
	return "high"
}

type QuestionCollection struct {
	Collection    string          `json:"collection"`
	Tags          []string        `json:"tags,omitempty"`
	TagsRevision  int64           `json:"tags_revision,omitempty"`
	Fields        []QuestionField `json:"fields"`
	FieldsPartial bool            `json:"fields_partial,omitempty"`
}
type QuestionDescription struct {
	ID        string                         `json:"id"`
	Revision  int64                          `json:"revision"`
	Scope     schemacatalog.DescriptionScope `json:"scope"`
	Text      string                         `json:"text"`
	Aliases   []string                       `json:"aliases,omitempty"`
	Generated bool                           `json:"generated_hint,omitempty"`
}
type QuestionRelation struct {
	ID         string                           `json:"id"`
	Revision   int64                            `json:"revision"`
	Definition schemacatalog.RelationDefinition `json:"definition"`
	Bindings   []schemacatalog.RelationBinding  `json:"bindings,omitempty"`
	Origin     string                           `json:"origin,omitempty"`
	Inference  *schemacatalog.InferredSupport   `json:"inference,omitempty"`
}

func questionRelation(r schemacatalog.DeclaredRelation) QuestionRelation {
	q := QuestionRelation{ID: r.ID, Revision: r.Revision, Definition: r.Definition, Bindings: r.Bindings}
	if r.State == schemacatalog.AutomaticInferredState {
		q.Origin = r.State
		q.Inference = r.Inference
	}
	return q
}
func selectedQuestionRelationships(q Query, relations map[string]QuestionRelation) []QuestionRelation {
	var out []QuestionRelation
	if q.Plan.Relation != "" {
		if r, ok := relations[q.Plan.Relation]; ok {
			out = append(out, r)
		}
	}
	for _, ref := range q.Relationships {
		if r, ok := relations[ref.ID]; ok {
			out = append(out, r)
		}
	}
	return out
}

type QuestionRelationPath struct {
	Collections []string              `json:"collections"`
	Relations   []discoveryMeaningRef `json:"approved_relation_refs"`
}
type QuestionRelationshipNavigation struct {
	Exhaustive bool     `json:"exhaustive"`
	Terms      []string `json:"terms,omitempty"`
	PageSize   int      `json:"page_size"`
	More       bool     `json:"more"`
}
type QuestionContext struct {
	FollowUp               *QuestionFollowUpContext        `json:"follow_up,omitempty"`
	Version                string                          `json:"version"`
	Question               string                          `json:"question"`
	Collections            []QuestionCollection            `json:"collections"`
	Descriptions           []QuestionDescription           `json:"descriptions"`
	Relations              []QuestionRelation              `json:"approved_relations"`
	RelationshipNavigation *QuestionRelationshipNavigation `json:"relationship_navigation,omitempty"`
	DescriptionNavigation  *QuestionDescriptionNavigation  `json:"description_navigation,omitempty"`
	PlanHandles            *QuestionPlanHandles            `json:"plan_handles,omitempty"`
}
type questionProposal struct {
	Version       string            `json:"version"`
	Status        string            `json:"status"`
	Reason        string            `json:"reason"`
	Clarification string            `json:"clarification"`
	Plan          json.RawMessage   `json:"plan"`
	Combine       string            `json:"combine"`
	Plans         []json.RawMessage `json:"plans"`
}

type questionEnvelope struct {
	Version  string `json:"version"`
	Decision struct {
		Status        string            `json:"status"`
		Reason        string            `json:"reason,omitempty"`
		Clarification string            `json:"clarification,omitempty"`
		Plan          json.RawMessage   `json:"plan,omitempty"`
		Combine       string            `json:"combine,omitempty"`
		Plans         []json.RawMessage `json:"plans,omitempty"`
	} `json:"decision"`
}

func abstain(reason, clarification string) QuestionResult {
	return QuestionResult{Version: QuestionVersion, Status: "abstained", Reason: reason, Clarification: clarification}
}

func workloadPlanFingerprint(plan *queryspec.Plan) string {
	if plan == nil {
		return ""
	}
	copy := *plan
	copy.Predicates = append([]queryspec.Predicate(nil), plan.Predicates...)
	for i := range copy.Predicates {
		copy.Predicates[i].Value = nil
	}
	copy.AnyOf = append([]queryspec.FilterBranch(nil), plan.AnyOf...)
	for i := range copy.AnyOf {
		copy.AnyOf[i].Predicates = append([]queryspec.Predicate(nil), plan.AnyOf[i].Predicates...)
		for j := range copy.AnyOf[i].Predicates {
			copy.AnyOf[i].Predicates[j].Value = nil
		}
	}
	raw, _ := json.Marshal(copy)
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("%x", sum[:])
}

func workloadQueryFingerprint(out QuestionResult) string {
	if out.Plan != nil {
		return workloadPlanFingerprint(out.Plan)
	}
	if len(out.ExecutedQueries) < 2 {
		return ""
	}
	parts := make([]string, 0, len(out.ExecutedQueries))
	for i := range out.ExecutedQueries {
		parts = append(parts, workloadPlanFingerprint(&out.ExecutedQueries[i].Plan))
	}
	sort.Strings(parts)
	sum := sha256.Sum256([]byte("sum_counts\x00" + strings.Join(parts, "\x00")))
	return fmt.Sprintf("%x", sum[:])
}

func (s *Server) recordWorkloadOutcome(tenant string, in QuestionRequest, out QuestionResult, latency time.Duration) {
	if s.options.WorkloadEvidence == nil {
		return
	}
	class, capability := out.Status, out.Reason
	if len(out.ClarificationChoices) > 0 {
		class, capability = "clarification", out.ClarificationChoices[0].Kind
	}
	collections, relationships := len(in.Scope), 0
	target := ""
	if len(out.ExecutedQueries) > 0 {
		collectionSet, relationshipSet, targets := map[string]bool{}, map[string]bool{}, map[string]bool{}
		for _, query := range out.ExecutedQueries {
			for _, collection := range query.Collections {
				collectionSet[collection.Collection] = true
			}
			for _, relationship := range query.Relationships {
				relationshipSet[relationship.ID] = true
			}
			one := query.Plan.Output
			if query.Plan.Version != queryspec.JoinTreeV1 {
				one = query.Plan.Collection
			}
			targets[one] = true
		}
		collections, relationships = len(collectionSet), len(relationshipSet)
		if len(targets) == 1 {
			for target = range targets {
			}
		} else {
			target = "multiple"
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_ = s.options.WorkloadEvidence.RecordWorkloadOutcome(ctx, tenant, schemacatalog.WorkloadOutcome{
		Class: class, Capability: capability, PlanFingerprint: workloadQueryFingerprint(out),
		TargetCollection: target, CollectionCount: collections, RelationshipCount: relationships, Latency: latency,
	})
}

func (s *Server) question(w http.ResponseWriter, r *http.Request) {
	tenant, err := s.tenant(r)
	if err != nil {
		send(w, 401, map[string]string{"error": "unauthorized"})
		return
	}
	var input questionInput
	if r.URL.RawQuery != "" || !decode(w, r, &input) {
		if r.URL.RawQuery != "" {
			fail(w, ErrInvalid)
		}
		return
	}
	in, err := s.normalizeQuestion(input)
	if err != nil || len(in.Question) > 4096 || !utf8.ValidString(in.Question) || strings.TrimSpace(in.Question) == "" || strings.ContainsRune(in.Question, 0) {
		fail(w, ErrInvalid)
		return
	}
	var modelBudget *queryspec.Budget
	if input.AgentBudget != nil {
		ctx, budget := queryspec.WithBudget(r.Context(), *input.AgentBudget)
		modelBudget = budget
		r = r.WithContext(ctx)
	}
	started := time.Now()
	if err = s.resolveQuestionClarification(r.Context(), tenant, &in); err != nil {
		fail(w, err)
		return
	}
	seen := map[string]bool{}
	for _, scope := range in.Scope {
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: scope.Collection}
		if c.Validate() != nil || seen[scope.Collection] || !validAfter(c, scope.After) {
			fail(w, ErrInvalid)
			return
		}
		seen[scope.Collection] = true
	}
	if s.options.Planner == nil {
		fail(w, ErrUnsupported)
		return
	}
	in.FollowUp, err = resolveGroupFollowUp(tenant, in.FollowUp)
	if errors.Is(err, errFollowUpGroupRequired) {
		out := abstain("ambiguous_request", "Select one returned group by copying its ordered keys into follow_up.group_keys.")
		out.Limits = in.Limits
		send(w, 200, out)
		return
	}
	if err != nil {
		fail(w, err)
		return
	}
	if err := s.validateFollowUp(r.Context(), tenant, in); err != nil {
		fail(w, err)
		return
	}
	if questionRequestsAntiJoin(in.Question) || questionRequestsUnsupportedAggregate(in.Question) {
		out := abstain("unsupported_request", "The requested operation is not supported by the current exact query contract.")
		out.Limits = in.Limits
		s.recordWorkloadOutcome(tenant, in, out, time.Since(started))
		send(w, 200, out)
		return
	}
	allowExamples := func(c jsonprofile.Collection, field string) bool {
		return s.options.Examples != nil && s.options.AuthorizeExamples != nil && s.options.AuthorizeExamples(r, c, field, "model") == nil
	}
	var out QuestionResult
	if in.FollowUp != nil && in.FollowUp.DataPolicy == "previous_snapshot" {
		out, err = s.answerSnapshot(r.Context(), tenant, in)
	} else {
		out, err = s.withQuestionRead(r.Context(), tenant, func(ctx context.Context) (QuestionResult, error) {
			bound := *s
			if in.RetainSnapshot {
				port, ok := s.executor.(SnapshotExecutor)
				if !ok {
					return QuestionResult{}, ErrUnsupported
				}
				bound.executor = retainingExecutor{Executor: s.executor, snapshots: port}
			}
			if in.Discover {
				return bound.discoverAnswer(ctx, tenant, in, allowExamples)
			}
			return bound.answer(ctx, tenant, in, allowExamples)
		})
	}
	if modelBudget != nil {
		report := modelBudget.Report()
		out.Usage = &report
		// Errors use the existing body contract; the bounded usage header also
		// reports consumed attempts on failures, without any prompts or keys.
		raw, _ := json.Marshal(report)
		w.Header().Set("X-ConstructDB-Model-Usage", string(raw))
	}
	if err != nil {
		fail(w, err)
		return
	}
	out.Limits = in.Limits
	s.recordWorkloadOutcome(tenant, in, out, time.Since(started))
	send(w, 200, out)
}

var errQuestionMetadataBudget = errors.New("question metadata budget")
var errQuestionWideSchema = errors.New("question requires field navigation")

type preparedQuestion struct {
	metadata            QuestionContext
	schemas             map[string]Schema
	scopes              map[string]QuestionScope
	fields              map[string]map[string]bool
	relations           map[string]QuestionRelation
	descriptionRevision *int64
	descriptionClosed   map[string]bool
	descriptionProgress questionFieldProgress
	fieldEvidence       []questionFieldEvidence
	treeEvidence        []questionTreeEvidence
	prefetchedFields    *QuestionFieldNavigation
	planHandles         *questionPlanHandleSet
	requireGrounding    bool
}

func (s *Server) answer(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool) (QuestionResult, error) {
	return s.answerWithBudget(ctx, tenant, in, allowExamples, 6)
}

func (s *Server) answerWithBudget(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool, calls int) (QuestionResult, error) {
	out, err := s.answerOnce(ctx, tenant, in, allowExamples, calls, "")
	// Only a verified structural incompatibility merits another inference. Do
	// not retry permission/meaning conflicts, unavailable providers or bad plans.
	if !errors.Is(err, errQuestionSchemaChanged) || in.Discover || out.Attempts != 1 || calls <= out.Attempts || ctx.Err() != nil {
		return out, err
	}
	// One more inference, not a new six-call navigation budget. Two compact
	// contexts fit the existing 128 KiB explicit-scope cumulative allowance.
	retried, err := s.answerOnce(ctx, tenant, in, allowExamples, 1, "")
	retried.Attempts += out.Attempts
	retried.ContextBytes += out.ContextBytes
	return retried, err
}

// answerWithInvalidProposalCorrection is reserved for a scope selected without
// model inference from an exact, complete approved relationship tree. In that
// case discovery cannot revise the scope, and a malformed final plan should get
// one bounded correction against the same authority view. The rejected plan is
// never repaired or executed in Go.
func (s *Server) answerWithInvalidProposalCorrection(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool, calls int) (QuestionResult, error) {
	out, err := s.answerWithBudget(ctx, tenant, in, allowExamples, calls)
	if err != nil || out.Status != "abstained" || out.Reason != "invalid_proposal" || out.Attempts != 1 ||
		calls <= out.Attempts || len(out.ExecutedQueries) != 0 || out.Result != nil || ctx.Err() != nil {
		return out, err
	}
	retried, retryErr := s.answerOnce(ctx, tenant, in, allowExamples, 1,
		"The previous proposal was rejected before execution. Return one corrected plan. Emit every and only restriction explicitly requested by the question; do not invent IS NULL, IS NOT NULL, status, grouping, aggregation, alternatives, fields, or relationships.")
	retried.Attempts += out.Attempts
	retried.ContextBytes += out.ContextBytes
	return retried, retryErr
}

func (s *Server) answerOnce(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool, calls int, correction string) (QuestionResult, error) {
	prepared, err := s.prepareQuestion(ctx, tenant, in, allowExamples)
	if errors.Is(err, errQuestionWideSchema) {
		return s.answerFields(ctx, tenant, in, allowExamples, calls)
	}
	budget := func() (QuestionResult, error) {
		return abstain("metadata_budget", "Narrow the collection scope; the complete metadata exceeds this planner's bounded context."), nil
	}
	if errors.Is(err, errQuestionMetadataBudget) {
		return budget()
	}
	if err != nil {
		return QuestionResult{}, err
	}
	if s.options.UsePlanHandles {
		if err = prepared.refreshPlanHandles(); err != nil {
			return QuestionResult{}, err
		}
	}
	plannerMeta := prepared.metadata
	plannerMeta.Question = memberSelectionQuestion(in.Question)
	body, err := json.Marshal(plannerMeta)
	if err != nil {
		return QuestionResult{}, ErrInvalid
	}
	instructions := questionInstructions
	if s.options.UsePlanHandles {
		instructions = questionPlanHandleInstructions + instructions
	}
	if correction != "" {
		instructions += "\n\nCORRECTION AFTER REJECTED, UNEXECUTED PLAN:\n" + correction
	}
	if len(body)+len(instructions) > questionContextBytes {
		return budget()
	}
	if err := pinQuestionInputs(ctx, prepared, nil); err != nil {
		return QuestionResult{}, err
	}
	raw, err := s.options.Planner.ProposeStructured(ctx, instructions, body, questionSchema(prepared.metadata))
	if ctx.Err() != nil {
		return QuestionResult{}, ctx.Err()
	}
	if err != nil {
		out := abstain("provider_unavailable", "The configured model could not complete this request.")
		out.Attempts, out.ContextBytes = 1, len(body)
		return out, nil
	}
	return s.executeQuestionProposal(ctx, tenant, in, prepared, raw, 1, len(body))
}

func (s *Server) prepareQuestion(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool) (*preparedQuestion, error) {
	return s.prepareQuestionMetadata(ctx, tenant, in, allowExamples, false)
}

func (s *Server) prepareQuestionMetadata(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool, navigate bool) (*preparedQuestion, error) {
	metadata := QuestionContext{Version: QuestionVersion, Question: in.Question, FollowUp: followUpContext(in.FollowUp), Collections: []QuestionCollection{}, Descriptions: []QuestionDescription{}, Relations: []QuestionRelation{}}
	in.Scope = append([]QuestionScope(nil), in.Scope...)
	afterCount := 0
	for i := range in.Scope {
		in.Scope[i].After = followUpAfter(in.FollowUp, in.Scope[i].Collection, in.Scope[i].After)
		afterCount += len(in.Scope[i].After)
		if afterCount > 64 || !validAfter(jsonprofile.Collection{TenantID: tenant, CollectionID: in.Scope[i].Collection}, in.Scope[i].After) {
			return nil, ErrInvalid
		}
	}
	schemas := map[string]Schema{}
	scopes := map[string]QuestionScope{}
	fields := map[string]map[string]bool{}
	notes := map[string]int64{}
	relations := map[string]QuestionRelation{}
	fieldCount := 0
	var descriptionRevision *int64
	if reader, ok := s.options.Meaning.(schemacatalog.DescriptionVersionReader); ok {
		revision, err := reader.DescriptionRevision(ctx, tenant)
		if err != nil {
			return nil, err
		}
		descriptionRevision = &revision
	}
	for _, scope := range in.Scope {
		scopes[scope.Collection] = scope
	}
	budget := func() (*preparedQuestion, error) { return nil, errQuestionMetadataBudget }
	for _, scope := range in.Scope {
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: scope.Collection}
		var header Schema
		page := FieldPage{}
		var err error
		if current, ok := s.catalog.(CurrentSchemaFieldLookup); ok && !navigate && len(scope.After) == 0 {
			header, page, err = current.CurrentSchemaFields(ctx, c, 64)
		} else {
			header, err = s.readyQuestionSchema(ctx, c, scope.After)
		}
		if err != nil {
			return nil, err
		}
		if header.State != "ready" || !header.Complete || header.Generation < 1 {
			return nil, ErrNotReady
		}
		if navigate {
			page = FieldPage{Generation: header.Generation, Source: header.Source, CoverageComplete: true}
		} else if page.Generation == 0 {
			page, err = s.questionFields(ctx, c, FieldSearch{Generation: header.Generation, Limit: 64})
		}
		if err != nil {
			return nil, err
		}
		if page.Generation != header.Generation || page.Source != header.Source || !page.CoverageComplete {
			return nil, ErrConflict
		}
		fieldCount += len(page.Fields)
		if page.NextPath != "" || len(page.Fields) > 64 || fieldCount > 128 {
			return nil, errQuestionWideSchema
		}
		schemas[scope.Collection] = header
		fields[scope.Collection] = map[string]bool{}
		col := QuestionCollection{Collection: scope.Collection, Fields: []QuestionField{}, FieldsPartial: navigate}
		if s.options.CollectionTags != nil {
			tags, err := s.options.CollectionTags.GetCollectionTags(ctx, c)
			if err != nil {
				return nil, err
			}
			col.Tags, col.TagsRevision = tags.Tags, tags.Revision
		}
		for _, f := range page.Fields {
			fields[scope.Collection][f.ID] = true
			field := QuestionField{ID: f.ID, Path: f.Path, Arrays: f.ArrayAncestors, Types: f.Types, Formats: f.Formats, ExactInt64: f.ExactInt64(), CardinalityClass: questionCardinalityClass(f)}
			if allowExamples(c, f.ID) {
				examples, err := s.options.Examples.Examples(ctx, c, f.ID, header.Generation)
				if err != nil {
					return nil, err
				}
				if examples.Generation != header.Generation || examples.Source != header.Source || examples.FieldID != f.ID {
					return nil, ErrConflict
				}
				field.Examples = examples.Examples
			}
			col.Fields = append(col.Fields, field)
		}
		metadata.Collections = append(metadata.Collections, col)
		if s.options.Meaning == nil {
			continue
		}
		dp, err := s.options.Meaning.Descriptions(ctx, tenant, schemacatalog.DescriptionSearch{Collection: scope.Collection, IncludeFields: true, Limit: 32})
		if err != nil {
			return nil, err
		}
		if dp.NextID != "" || len(dp.Descriptions) > 32 {
			if !navigate {
				return nil, errQuestionWideSchema
			}
			if descriptionRevision == nil {
				return budget()
			}
			if metadata.DescriptionNavigation == nil {
				metadata.DescriptionNavigation = &QuestionDescriptionNavigation{Revision: *descriptionRevision, PartialCollections: []string{}, Searches: []QuestionDescriptionSearch{}, EmptySearchesRemaining: questionFieldEmptySearches}
			}
			metadata.DescriptionNavigation.PartialCollections = append(metadata.DescriptionNavigation.PartialCollections, scope.Collection)
			// Broad rules must be complete before retrieving any selected fields.
			dp, err = s.options.Meaning.Descriptions(ctx, tenant, schemacatalog.DescriptionSearch{Collection: scope.Collection, Limit: 32})
			if err != nil {
				return nil, err
			}
			if dp.NextID != "" || len(dp.Descriptions) > 32 {
				return budget()
			}
		}
		if descriptionRevision != nil && dp.Revision != *descriptionRevision {
			return nil, ErrConflict
		}
		for _, d := range dp.Descriptions {
			if d.Deleted || d.Revision < 1 {
				return nil, ErrConflict
			}
			if revision, ok := notes[d.ID]; ok {
				if revision != d.Revision {
					return nil, ErrConflict
				}
				continue
			}
			notes[d.ID] = d.Revision
			metadata.Descriptions = append(metadata.Descriptions, QuestionDescription{ID: d.ID, Revision: d.Revision, Scope: d.Scope, Text: d.Text, Aliases: d.Aliases, Generated: d.Generated})
		}
		var rp schemacatalog.RelationPage
		if navigate {
			peers := make([]string, 0, len(scopes))
			for peer := range scopes {
				peers = append(peers, peer)
			}
			sort.Strings(peers)
			terms := discoveryQuestionTerms(in.Question, 8)
			rp, err = s.readRequirementRelations(ctx, tenant, scope.Collection, peers, terms, requirementRelationPagesForRoots(len(peers)))
			if err == nil {
				more := rp.NextID != "" || len(rp.Relations) > requirementRelationPageSize
				if len(rp.Relations) > requirementRelationPageSize {
					rp.Relations = rp.Relations[:requirementRelationPageSize]
				}
				rp.NextID = ""
				if metadata.RelationshipNavigation == nil {
					metadata.RelationshipNavigation = &QuestionRelationshipNavigation{
						Exhaustive: true, Terms: terms, PageSize: requirementRelationPageSize,
					}
				}
				metadata.RelationshipNavigation.Exhaustive = metadata.RelationshipNavigation.Exhaustive && !more
				metadata.RelationshipNavigation.More = metadata.RelationshipNavigation.More || more
			}
		} else {
			rp, err = s.options.Meaning.Relations(ctx, tenant, schemacatalog.RelationSearch{Collection: scope.Collection, State: "approved", Limit: 32})
		}
		if err != nil {
			return nil, err
		}
		if rp.NextID != "" || len(rp.Relations) > 32 {
			if !navigate {
				return nil, errQuestionWideSchema
			}
			return budget()
		}
		for _, rel := range rp.Relations {
			if in.PreferredRelation != nil && (rel.ID != in.PreferredRelation.ID || rel.Revision != in.PreferredRelation.Revision) {
				continue
			}
			_, left := scopes[rel.Definition.Left.Collection]
			_, right := scopes[rel.Definition.Right.Collection]
			if !left || !right {
				continue
			}
			if !schemacatalog.ExecutableRelationState(rel.State) || rel.Revision < 1 {
				return nil, ErrConflict
			}
			if prev, ok := relations[rel.ID]; ok {
				if prev.Revision != rel.Revision {
					return nil, ErrConflict
				}
				continue
			}
			v := questionRelation(rel)
			relations[rel.ID] = v
			metadata.Relations = append(metadata.Relations, v)
		}
		if !navigate && len(metadata.Descriptions) > 32 {
			return nil, errQuestionWideSchema
		}
		if len(metadata.Descriptions) > questionDescriptionTotal || len(metadata.Relations) > 32 {
			return budget()
		}
	}
	if in.PreferredRelation != nil {
		if selected, ok := relations[in.PreferredRelation.ID]; !ok || selected.Revision != in.PreferredRelation.Revision {
			return nil, ErrConflict
		}
	}
	p := &preparedQuestion{metadata: metadata, schemas: schemas, scopes: scopes, fields: fields, relations: relations, descriptionRevision: descriptionRevision, descriptionClosed: map[string]bool{}, requireGrounding: in.requireGrounding}
	if navigate {
		if err := s.hydrateFollowUpFields(ctx, tenant, in.FollowUp, p); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (s *Server) executeQuestionProposal(ctx context.Context, tenant string, in QuestionRequest, prepared *preparedQuestion, raw []byte, attempts, contextBytes int) (QuestionResult, error) {
	metadata, schemas, scopes, fields, relations := prepared.metadata, prepared.schemas, prepared.scopes, prepared.fields, prepared.relations
	out := abstain("invalid_proposal", "The model did not produce a supported, metadata-bound query.")
	out.Attempts, out.ContextBytes = attempts, contextBytes
	proposal, ok := decodeQuestionProposal(raw)
	if !ok {
		return out, nil
	}
	if proposal.Status == "abstained" {
		out.Reason, out.Clarification = proposal.Reason, proposal.Clarification
		return out, nil
	}
	if proposal.Status == "aggregate" {
		return s.executeQuestionAggregateProposal(ctx, tenant, in, prepared, proposal, attempts, contextBytes)
	}
	expanded, err := expandPlanHandles(proposal.Plan, prepared.planHandles)
	if err != nil {
		return out, nil
	}
	p, err := queryspec.Decode(expanded)
	if err != nil {
		return out, nil
	}
	if prepared.requireGrounding {
		// Compile unambiguous, explicitly named boolean restrictions directly.
		// The model still selects the graph and all nontrivial semantics, while a
		// mechanically recoverable AND condition cannot be silently omitted.
		for _, required := range explicitBooleanPredicates(in.Question, prepared.metadata) {
			found := false
			for _, actual := range p.Predicates {
				found = found || actual.Side == required.Side && actual.Field == required.Field && actual.Op == required.Op && string(actual.Value) == string(required.Value)
			}
			if !found {
				p.Predicates = append(p.Predicates, required)
			}
		}
		if !questionPlanGrounded(p, in.Question, prepared.metadata) {
			return out, nil
		}
	}
	// Ground the quantifier once at the model boundary. A later metadata
	// rebind carries the validated plan, without the original user text.
	if !applyMemberSelection(&p, in, prepared.metadata) {
		return out, nil
	}
	q, valid := bindQuestionPlan(&p, in, schemas, scopes, fields, relations, metadata)
	if !valid || !preservesFollowUp(in.FollowUp, q) {
		return out, nil
	}
	checkNotes := func() error {
		if err := s.checkDescriptionRevision(ctx, tenant, prepared); err != nil {
			return err
		}
		for _, d := range metadata.Descriptions {
			current, err := s.options.Meaning.Description(ctx, tenant, d.ID)
			if err != nil {
				return err
			}
			if current.Deleted || current.Revision != d.Revision {
				return ErrConflict
			}
		}
		return nil
	}
	if err := checkNotes(); err != nil {
		return QuestionResult{}, err
	}
	result, q, err := s.executeCompatibleQuestion(ctx, tenant, prepared, q, checkNotes)
	if err != nil {
		if errors.Is(err, ErrUnsupported) {
			out.Reason = "unsupported_request"
			out.Clarification = "The proposed query requires unsupported execution semantics."
			return out, nil
		}
		if errors.Is(err, ErrInvalid) {
			return out, nil
		}
		return out, err
	}
	if err := checkNotes(); err != nil {
		return QuestionResult{}, err
	}
	if result.Page != nil {
		if !result.Page.PageComplete || len(result.Page.ExecutedQueries) != 1 {
			return QuestionResult{}, ErrBudget
		}
		out.Status, out.Reason, out.Clarification = "answered", "", ""
		out.Plan, out.Page = &result.Page.ExecutedQueries[0].Plan, result.Page
		out.ExecutedQueries = result.Page.ExecutedQueries
		out.SelectedRelationships = selectedQuestionRelationships(q, relations)
		out.FollowUp = nextQuestionFollowUp(out.ExecutedQueries[0])
		if out.FollowUp != nil && result.Page.Snapshot != nil {
			out.FollowUp.DataPolicy, out.FollowUp.Snapshot = "previous_snapshot", result.Page.Snapshot
		}
		return out, nil
	}
	if !result.Complete {
		return QuestionResult{}, ErrBudget
	}
	out.Status, out.Reason, out.Clarification = "answered", "", ""
	out.Plan, out.Result = &p, &result
	// Report the bound request sent to the executor, not the untrusted model
	// proposal or backend SQL. Only release it after the answer's safety checks.
	out.ExecutedQueries = []Query{q}
	out.SelectedRelationships = selectedQuestionRelationships(q, relations)
	out.FollowUp = nextQuestionFollowUp(q)
	if out.FollowUp != nil && result.Snapshot != nil {
		out.FollowUp.DataPolicy, out.FollowUp.Snapshot = "previous_snapshot", result.Snapshot
	}
	return out, nil
}

// executeQuestionAggregateProposal implements an intentionally narrow union
// contract for additive source populations. Each branch remains an ordinary,
// independently bound count query. The server never fabricates a SQL UNION,
// hides a branch, or asks the model to combine returned numbers.
func (s *Server) executeQuestionAggregateProposal(ctx context.Context, tenant string, in QuestionRequest, prepared *preparedQuestion, proposal questionProposal, attempts, contextBytes int) (QuestionResult, error) {
	out := abstain("invalid_proposal", "The model did not produce a supported, metadata-bound aggregate.")
	out.Attempts, out.ContextBytes = attempts, contextBytes
	if proposal.Combine != "sum_counts" || len(proposal.Plans) < 2 || len(proposal.Plans) > queryspec.MaxTreeCollections || in.FollowUp != nil || in.RetainSnapshot || !questionRequestsAdditiveSources(in.Question) {
		return out, nil
	}
	checkNotes := func() error {
		if err := s.checkDescriptionRevision(ctx, tenant, prepared); err != nil {
			return err
		}
		for _, d := range prepared.metadata.Descriptions {
			current, err := s.options.Meaning.Description(ctx, tenant, d.ID)
			if err != nil {
				return err
			}
			if current.Deleted || current.Revision != d.Revision {
				return ErrConflict
			}
		}
		return nil
	}
	seenOutputs, seenPlans, usedCollections := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var predicateShape string
	predicateShapeSet := false
	queries := make([]Query, 0, len(proposal.Plans))
	aggregateWork := 0
	for _, rawPlan := range proposal.Plans {
		expanded, err := expandPlanHandles(rawPlan, prepared.planHandles)
		if err != nil {
			return out, nil
		}
		p, err := queryspec.Decode(expanded)
		if err != nil || !applyMemberSelection(&p, in, prepared.metadata) || p.Version != queryspec.JoinTreeV1 || p.Mode != "count" || p.SumField != "" || len(p.GroupBy) != 0 || seenOutputs[p.Output] {
			return out, nil
		}
		shape, ok := additivePredicateShape(p)
		if !ok || predicateShapeSet && predicateShape != shape {
			return out, nil
		}
		predicateShape, predicateShapeSet = shape, true
		q, valid := bindQuestionPlan(&p, in, prepared.schemas, prepared.scopes, prepared.fields, prepared.relations, prepared.metadata)
		if !valid {
			return out, nil
		}
		aggregateWork += len(q.Collections)
		if aggregateWork > queryspec.MaxTreeBranchNodes {
			return out, nil
		}
		if prepared.requireGrounding {
			branchCollections := map[string]bool{}
			for _, collection := range q.Collections {
				branchCollections[collection.Collection] = true
			}
			branchMetadata := prepared.metadata
			branchMetadata.Collections = nil
			for _, collection := range prepared.metadata.Collections {
				if branchCollections[collection.Collection] {
					branchMetadata.Collections = append(branchMetadata.Collections, collection)
				}
			}
			if !questionPlanGrounded(p, in.Question, branchMetadata) {
				return out, nil
			}
		}
		encoded, _ := json.Marshal(q)
		fingerprint := string(encoded)
		if seenPlans[fingerprint] {
			return out, nil
		}
		seenPlans[fingerprint], seenOutputs[p.Output] = true, true
		for _, collection := range q.Collections {
			usedCollections[collection.Collection] = true
		}
		queries = append(queries, q)
	}
	// Selected discovery/explicit scope is exact authority for this operation.
	// Reject padding and omission rather than silently answering a subset.
	if len(usedCollections) != len(prepared.scopes) {
		return out, nil
	}
	for collection := range prepared.scopes {
		if !usedCollections[collection] {
			return out, nil
		}
	}
	if err := checkNotes(); err != nil {
		return QuestionResult{}, err
	}
	var total int64
	executed := make([]Query, 0, len(queries))
	selected := map[string]QuestionRelation{}
	for _, original := range queries {
		result, bound, err := s.executeCompatibleQuestion(ctx, tenant, prepared, original, checkNotes)
		if err != nil {
			if errors.Is(err, ErrUnsupported) {
				out.Reason, out.Clarification = "unsupported_request", "One aggregate branch requires unsupported execution semantics."
				return out, nil
			}
			if errors.Is(err, ErrInvalid) {
				return out, nil
			}
			return out, err
		}
		if !result.Complete || result.Page != nil || result.Sum != nil || len(result.Groups) != 0 || result.Count < 0 || result.Count > math.MaxInt64-total {
			return QuestionResult{}, ErrBudget
		}
		total += result.Count
		executed = append(executed, bound)
		for _, relation := range selectedQuestionRelationships(bound, prepared.relations) {
			selected[relation.ID] = relation
		}
	}
	if err := checkNotes(); err != nil {
		return QuestionResult{}, err
	}
	out.Status, out.Reason, out.Clarification = "answered", "", ""
	out.Result = &Result{Complete: true, Count: total}
	out.ExecutedQueries = executed
	out.Combination = &QuestionCombination{Operator: proposal.Combine, QueryCount: len(executed)}
	for _, relation := range selected {
		out.SelectedRelationships = append(out.SelectedRelationships, relation)
	}
	sort.Slice(out.SelectedRelationships, func(i, j int) bool { return out.SelectedRelationships[i].ID < out.SelectedRelationships[j].ID })
	return out, nil
}

func additivePredicateShape(p queryspec.Plan) (string, bool) {
	if len(p.AnyOf) != 0 {
		return "", false
	}
	parts := make([]string, 0, len(p.Predicates))
	for _, predicate := range p.Predicates {
		if predicate.Op == queryspec.OpMissing || predicate.Op == queryspec.OpNull || predicate.Op == queryspec.OpNotNull {
			parts = append(parts, predicate.Op+":null")
			continue
		}
		if len(predicate.Value) == 0 {
			return "", false
		}
		parts = append(parts, predicate.Op+":"+string(predicate.Value))
	}
	sort.Strings(parts)
	return "predicates\x00" + strings.Join(parts, "\x00"), true
}

func questionRequestsAdditiveSources(question string) bool {
	lower := strings.ToLower(question)
	wide := questionHasWord(lower, "all", "every") || strings.Contains(lower, "across")
	sources := questionHasWord(lower, "source", "sources", "tool", "tools", "integration", "integrations", "collection", "collections")
	return wide && sources && explicitQuestionMode(question) == "count"
}

func questionPredicateValueTypes(meta QuestionContext) []string {
	has := map[string]bool{}
	for _, col := range meta.Collections {
		for _, field := range col.Fields {
			if field.Types["string"] > 0 {
				has["string"] = true
			}
			if field.Types["boolean"] > 0 {
				has["boolean"] = true
			}
			if field.ExactInt64 {
				has["integer"] = true
			}
		}
	}
	out := []string{}
	for _, kind := range []string{"string", "integer", "boolean"} {
		if has[kind] {
			out = append(out, kind)
		}
	}
	return append(out, "null")
}

func questionFieldLookup(meta QuestionContext) map[string]map[string]QuestionField {
	out := map[string]map[string]QuestionField{}
	for _, col := range meta.Collections {
		fields := map[string]QuestionField{}
		for _, field := range col.Fields {
			fields[field.ID] = field
		}
		out[col.Collection] = fields
	}
	return out
}

func unambiguousStringField(field QuestionField) bool {
	return field.Types["string"] > 0 && field.Types["boolean"] == 0 && field.Types["number"] == 0
}

func rewriteBareBooleanStringPredicate(pred *queryspec.Predicate, field QuestionField) {
	if pred == nil || !unambiguousStringField(field) || (pred.Op != queryspec.OpEqual && pred.Op != queryspec.OpNotEqual) {
		return
	}
	switch string(pred.Value) {
	case "true":
		pred.Value = json.RawMessage(`"true"`)
	case "false":
		pred.Value = json.RawMessage(`"false"`)
	}
}

// implicitFieldReferencePredicate rejects a common but dangerous planner error:
// encoding a relationship join as an equality against the JSONPath of another
// field. Predicate values are literals; joins are selected exclusively through
// versioned relationships. Without this check such a proposal is valid SQL that
// can return a convincing empty answer. An explicit question containing the exact
// path remains able to ask for that unusual literal value.
func implicitFieldReferencePredicate(pred queryspec.Predicate, question string, fields map[string]map[string]QuestionField) bool {
	if queryspec.NullaryPredicate(pred.Op) {
		return false
	}
	var literal string
	if json.Unmarshal(pred.Value, &literal) != nil || !strings.HasPrefix(literal, "$[") || strings.Contains(question, literal) {
		return false
	}
	for _, collection := range fields {
		for _, field := range collection {
			if field.Path == literal {
				return true
			}
		}
	}
	return false
}

func questionPredicateGrounded(pred queryspec.Predicate, field QuestionField, question string) bool {
	if strings.TrimSpace(question) == "" {
		return true
	}
	words := map[string]bool{}
	for _, word := range questionControlWords(question) {
		words[word] = true
		if len(word) > 4 && strings.HasSuffix(word, "s") {
			words[strings.TrimSuffix(word, "s")] = true
		}
	}
	// Search terms intentionally discard very short tokens to control catalog
	// noise. Predicate authorization must not: real schemas commonly use explicit
	// keys such as id, ip, os and qc. Add literal path tokens and singular forms
	// to the semantic terms used only by this local grounding check.
	leaf := field.Path
	if ref, err := schemacatalog.ParseProfilePath(field.Path); err == nil && len(ref.Path) > 0 {
		leaf = ref.Path[len(ref.Path)-1]
	}
	fieldTerms := discoveryQuestionTerms(leaf, 32)
	seenFieldTerm := map[string]bool{}
	for _, term := range fieldTerms {
		seenFieldTerm[term] = true
	}
	for _, term := range questionControlWords(leaf) {
		for _, candidate := range []string{term, outputEntityLemma(term)} {
			if candidate != "" && !seenFieldTerm[candidate] {
				fieldTerms = append(fieldTerms, candidate)
				seenFieldTerm[candidate] = true
			}
		}
	}
	mentionsField := false
	for _, term := range fieldTerms {
		mentionsField = mentionsField || words[term]
	}
	if queryspec.NullaryPredicate(pred.Op) {
		return mentionsField && questionHasWord(question, "null", "missing", "without", "none", "unset", "unknown", "has", "have")
	}
	var literal any
	if json.Unmarshal(pred.Value, &literal) != nil {
		return false
	}
	switch value := literal.(type) {
	case string:
		return value != "" && strings.Contains(strings.ToLower(question), strings.ToLower(value))
	case bool:
		// A bare boolean literal does not identify which boolean field it
		// constrains.  Metadata commonly exposes several flags, so accepting
		// `true` alone lets a model silently add any of them (for example
		// open=true to a question that only says compliant=true).  Require the
		// field concept as well; adjective forms such as disabled/noncompliant
		// are handled by the aliases below.
		terminal := ""
		if len(fieldTerms) > 0 {
			terminal = fieldTerms[len(fieldTerms)-1]
		}
		mentionsBooleanField := terminal != "" && words[terminal]
		if words[strings.ToLower(strconv.FormatBool(value))] {
			return mentionsBooleanField
		}
		if mentionsBooleanField {
			return true
		}
		aliases := map[string][]string{
			"enabled": {"disabled"}, "active": {"inactive"}, "compliant": {"noncompliant"},
			"managed": {"unmanaged"}, "healthy": {"unhealthy"}, "verified": {"unverified"},
			"valid": {"invalid"}, "locked": {"unlocked"},
		}
		for _, alias := range aliases[terminal] {
			if words[alias] {
				return true
			}
		}
		return false
	case float64:
		return strings.Contains(strings.ToLower(question), strings.ToLower(strings.TrimSpace(string(pred.Value))))
	case nil:
		return false
	default:
		return false
	}
}

func questionPlanGrounded(plan queryspec.Plan, question string, meta QuestionContext) bool {
	if mode := explicitQuestionMode(question); mode != "" && plan.Mode != mode {
		return false
	}
	selected := make([]string, 0, len(meta.Collections))
	for _, collection := range meta.Collections {
		selected = append(selected, collection.Collection)
	}
	if output, explicit := explicitQuestionOutputCollection(question, selected); explicit && plan.Output != output {
		return false
	}
	// These explicit control words define logical result shape. Enforce both
	// directions: an unrequested OR/group is invented semantics, while dropping
	// a requested OR/group silently changes the answer despite producing valid SQL.
	grouping, alternatives := questionRequestsGrouping(question), questionRequestsAlternatives(question)
	if (len(plan.GroupBy) > 0) != grouping || (len(plan.AnyOf) > 0) != alternatives {
		return false
	}
	for i, branch := range plan.AnyOf {
		for j := 0; j < i; j++ {
			if reflect.DeepEqual(plan.AnyOf[j].Predicates, branch.Predicates) {
				return false
			}
		}
	}
	lookup := questionFieldLookup(meta)
	check := func(predicates []queryspec.Predicate) bool {
		for _, pred := range predicates {
			if !questionPredicateGrounded(pred, lookup[pred.Side][pred.Field], question) {
				return false
			}
		}
		return true
	}
	if !check(plan.Predicates) {
		return false
	}
	for _, branch := range plan.AnyOf {
		if !check(branch.Predicates) {
			return false
		}
	}
	// When the question contains exactly one explicit boolean literal, every
	// unambiguous boolean field it names is an independently requested condition.
	// Checking only predicates the model emitted detects inventions but not silent
	// omissions; this reverse grounding closes that gap without guessing status
	// filters from entity nouns. Mixed true/false questions retain the ordinary
	// planner because assigning each literal to a field requires semantic parsing.
	for _, required := range explicitBooleanPredicates(question, meta) {
		all := append([]queryspec.Predicate(nil), plan.Predicates...)
		for _, branch := range plan.AnyOf {
			all = append(all, branch.Predicates...)
		}
		found := false
		for _, actual := range all {
			found = found || actual.Side == required.Side && actual.Field == required.Field && actual.Op == required.Op && string(actual.Value) == string(required.Value)
		}
		if !found {
			return false
		}
	}
	return true
}

func explicitBooleanPredicates(question string, meta QuestionContext) []queryspec.Predicate {
	words := map[string]bool{}
	for _, word := range questionControlWords(question) {
		words[word] = true
	}
	hasLiteralPolarity := words["true"] != words["false"]
	if words["true"] && words["false"] {
		return nil
	}
	encoded := json.RawMessage("false")
	if words["true"] {
		encoded = json.RawMessage("true")
	}
	type candidate struct {
		predicate queryspec.Predicate
		term      string
	}
	var candidates []candidate
	for _, collection := range meta.Collections {
		for _, field := range collection.Fields {
			if field.Types["boolean"] == 0 || field.Types["string"] > 0 || field.Types["number"] > 0 {
				continue
			}
			value := encoded
			if !hasLiteralPolarity {
				implicit, ok := explicitAdjectivalBooleanCondition(question, collection.Collection, field)
				if !ok {
					continue
				}
				value = json.RawMessage(strconv.FormatBool(implicit))
			}
			required := queryspec.Predicate{Side: collection.Collection, Field: field.ID, Op: queryspec.OpEqual, Value: value}
			if !hasLiteralPolarity || questionPredicateGrounded(required, field, question) {
				leaf := field.Path
				if ref, err := schemacatalog.ParseProfilePath(field.Path); err == nil && len(ref.Path) > 0 {
					leaf = ref.Path[len(ref.Path)-1]
				}
				terms := questionControlWords(leaf)
				term := strings.ToLower(leaf)
				if len(terms) > 0 {
					term = terms[len(terms)-1]
				}
				candidates = append(candidates, candidate{predicate: required, term: term})
			}
		}
	}
	counts := map[string]int{}
	for _, candidate := range candidates {
		counts[candidate.term]++
	}
	var out []queryspec.Predicate
	for _, candidate := range candidates {
		if counts[candidate.term] == 1 {
			out = append(out, candidate.predicate)
			continue
		}
		// Repeated leaf names are common across joined collections. Compile one
		// only when the question literally qualifies it with that collection ID;
		// otherwise leave the ambiguous binding to the planner and validator.
		mentioned := 0
		selected := false
		for _, other := range candidates {
			if other.term == candidate.term && questionMentionsIdentifier(question, other.predicate.Side) {
				mentioned++
				selected = selected || other.predicate.Side == candidate.predicate.Side
			}
		}
		if mentioned == 1 && selected {
			out = append(out, candidate.predicate)
		}
	}
	return out
}

// explicitAdjectivalBooleanCondition recognizes a narrow condition form such as
// "reporting energy meter readings" or "inactive devices". The boolean word
// must immediately modify a semantic token from that collection and must not be
// part of the collection's own name. This closes silent filter omission without
// treating an attribute mention ("show whether reporting") as true or guessing
// among same-named provider collections.
func explicitAdjectivalBooleanCondition(question, collection string, field QuestionField) (bool, bool) {
	leaf := field.Path
	ref, err := schemacatalog.ParseProfilePath(field.Path)
	if err == nil && len(ref.Path) > 0 {
		leaf = ref.Path[len(ref.Path)-1]
	}
	// In "verified contacts" the modified entity can be the array
	// member. Do not project a parent adjective onto its children or
	// interpret "without a verified contact" as a false-valued member.
	member := len(ref.ArrayPaths) > 0
	if member {
		last := ref.ArrayPaths[len(ref.ArrayPaths)-1]
		if len(last) == 0 || len(ref.Path) != 1 || questionHasWord(question, "not", "without", "no", "none", "except", "excluding", "or") {
			return false, false
		}
		collection = last[len(last)-1]
	}
	fieldWords := questionControlWords(leaf)
	if len(fieldWords) == 0 {
		return false, false
	}
	terminal := outputEntityLemma(fieldWords[len(fieldWords)-1])
	collectionWords := map[string]bool{}
	for _, word := range questionControlWords(collection) {
		collectionWords[outputEntityLemma(word)] = true
	}
	if terminal == "" || collectionWords[terminal] {
		return false, false
	}
	positive, negative := terminal, ""
	switch terminal {
	case "active":
		negative = "inactive"
	case "enabled":
		negative = "disabled"
	case "compliant":
		negative = "noncompliant"
	case "managed":
		negative = "unmanaged"
	case "healthy":
		negative = "unhealthy"
	case "verified":
		negative = "unverified"
	case "valid":
		negative = "invalid"
	case "locked":
		negative = "unlocked"
	}
	questionWords := questionControlWords(question)
	for i, word := range questionWords {
		value, matched := true, outputEntityLemma(word) == positive
		if negative != "" && outputEntityLemma(word) == negative {
			value, matched = false, true
		}
		if !matched || i+1 >= len(questionWords) || !collectionWords[outputEntityLemma(questionWords[i+1])] {
			continue
		}
		if i > 0 && (questionWords[i-1] == "not" || questionWords[i-1] == "without") {
			value = false
		}
		return value, true
	}
	return false, false
}

func questionMentionsIdentifier(question, identifier string) bool {
	question, identifier = strings.ToLower(question), strings.ToLower(identifier)
	if identifier == "" {
		return false
	}
	for offset := 0; ; {
		i := strings.Index(question[offset:], identifier)
		if i < 0 {
			return false
		}
		i += offset
		leftOK := i == 0
		if !leftOK {
			left, _ := utf8.DecodeLastRuneInString(question[:i])
			leftOK = !identifierRune(left)
		}
		right := i + len(identifier)
		rightOK := right == len(question)
		if !rightOK {
			next, _ := utf8.DecodeRuneInString(question[right:])
			rightOK = !identifierRune(next)
		}
		if leftOK && rightOK {
			return true
		}
		offset = i + 1
	}
}

func identifierRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-'
}

func bindQuestionPlan(p *queryspec.Plan, in QuestionRequest, schemas map[string]Schema, scopes map[string]QuestionScope, fields map[string]map[string]bool, relations map[string]QuestionRelation, meta QuestionContext) (Query, bool) {
	if p.Version == queryspec.JoinTreeV1 {
		return bindQuestionTree(p, in, schemas, scopes, fields, relations, meta)
	}
	left, exists := schemas[p.Collection]
	if !exists || (p.Output != "left" && p.Output != "right") || (p.Mode != "records" && p.Mode != "count" && p.Mode != "sum") {
		return Query{}, false
	}
	q := Query{Generation: left.Generation, Plan: *p, Limits: in.Limits, After: scopes[p.Collection].After}
	right := ""
	if p.Relation != "" {
		rel, exists := relations[p.Relation]
		if !exists || rel.Definition.Left.Collection != p.Collection {
			return Query{}, false
		}
		right = rel.Definition.Right.Collection
		q.RightGeneration = schemas[right].Generation
		q.RightAfter = scopes[right].After
		q.RelationshipRevision = rel.Revision
	} else if p.Output != "left" {
		return Query{}, false
	}
	if _, err := p.ReferencedFields(); err != nil {
		return Query{}, false
	}
	output := p.Collection
	if p.Output == "right" {
		output = right
	}
	for _, id := range append(append([]string{}, p.GroupBy...), p.SumField) {
		if id != "" && !fields[output][id] {
			return Query{}, false
		}
	}
	lookup := questionFieldLookup(meta)
	for i, pred := range p.Predicates {
		col := p.Collection
		if pred.Side == "right" {
			col = right
		} else if pred.Side != "left" {
			return Query{}, false
		}
		if !fields[col][pred.Field] {
			return Query{}, false
		}
		if pred.Op == "null" || pred.Op == "missing" {
			if string(pred.Value) != "null" && len(pred.Value) != 0 {
				return Query{}, false
			}
			p.Predicates[i].Value = nil
			continue
		}
		if implicitFieldReferencePredicate(pred, in.Question, lookup) {
			return Query{}, false
		}
		rewriteBareBooleanStringPredicate(&p.Predicates[i], lookup[col][pred.Field])
	}
	q.Plan = *p
	return q, true
}

func decodeQuestionProposal(raw []byte) (questionProposal, bool) {
	var p questionProposal
	if len(raw) == 0 || len(raw) > 32<<10 || !utf8.Valid(raw) {
		return p, false
	}
	prof, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "model", CollectionID: "proposal"}, Slice: "one", Snapshot: "one"}, jsonprofile.DefaultLimits())
	if prof.Observe(raw) != nil || !prof.Summary().Complete {
		return p, false
	}
	// Normalize the transport's provider-refusal sentinel. Otherwise require the
	// discriminated envelope: a refusal cannot also carry an executable proposal.
	if string(raw) == `{"status":"abstained","reason":"unsupported_request"}` {
		return questionProposal{Status: "abstained", Reason: "unsupported_request"}, true
	}
	var envelope questionEnvelope
	if !strictKeys(raw, reflect.TypeOf(envelope)) || json.Unmarshal(raw, &envelope) != nil {
		return p, false
	}
	p = questionProposal{Version: envelope.Version, Status: envelope.Decision.Status, Reason: envelope.Decision.Reason, Clarification: envelope.Decision.Clarification, Plan: envelope.Decision.Plan, Combine: envelope.Decision.Combine, Plans: envelope.Decision.Plans}
	if p.Status == "abstained" && p.Version == QuestionVersion && len(p.Plan) == 0 && len(p.Clarification) <= 512 {
		switch p.Reason {
		case "ambiguous_request", "unsupported_request", "insufficient_context":
			return p, true
		}
	}
	if p.Version != QuestionVersion || p.Reason != "" || p.Clarification != "" {
		return p, false
	}
	if p.Status == "query" {
		return p, len(p.Plan) > 0 && string(p.Plan) != "null" && p.Combine == "" && len(p.Plans) == 0
	}
	return p, p.Status == "aggregate" && len(p.Plan) == 0 && p.Combine == "sum_counts" && len(p.Plans) >= 2
}
