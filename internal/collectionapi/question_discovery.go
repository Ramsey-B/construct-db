package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const discoveryVersion = "collection-discovery-v1"
const discoveryScopePolicy = "published_candidates"
const discoveryCalls = 12        // includes selection; final planning is one additional call
const discoveryEmptySearches = 2 // initial searches without a single catalog candidate
const discoveryContextBytes = 32 << 10
const discoveryTotalBytes = 128 << 10
const discoveryPrefetchTimeout = 500 * time.Millisecond

// Same candidate work bound as small-page inspection; not execution scope.
const discoveryPreparationCandidates = 20

func discoveryQuestionTerms(question string, limit int) []string {
	if limit < 1 {
		return nil
	}
	stop := map[string]bool{
		"the": true, "and": true, "are": true, "for": true, "from": true,
		"have": true, "has": true, "how": true, "many": true, "that": true,
		"this": true, "those": true, "what": true, "which": true, "with": true,
		"whose": true, "where": true, "show": true, "find": true, "return": true,
		"records": true, "record": true, "collection": true, "collections": true,
		"equal": true, "above": true, "below": true, "than": true, "into": true,
	}
	type ranked struct {
		value string
		order int
	}
	seen := map[string]bool{}
	var terms []ranked
	order := 0
	for _, token := range strings.FieldsFunc(question, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}) {
		var start int
		runes := []rune(token)
		for i := 1; i <= len(runes); i++ {
			boundary := i == len(runes) || (unicode.IsLower(runes[i-1]) && unicode.IsUpper(runes[i]))
			if !boundary {
				continue
			}
			value := strings.ToLower(string(runes[start:i]))
			start = i
			if len(value) < 3 || stop[value] || seen[value] {
				continue
			}
			seen[value] = true
			terms = append(terms, ranked{value: value, order: order})
			order++
		}
	}
	sort.SliceStable(terms, func(i, j int) bool {
		if len(terms[i].value) != len(terms[j].value) {
			return len(terms[i].value) > len(terms[j].value)
		}
		return terms[i].order < terms[j].order
	})
	if len(terms) > limit {
		terms = terms[:limit]
	}
	sort.Slice(terms, func(i, j int) bool { return terms[i].order < terms[j].order })
	out := make([]string, len(terms))
	for i := range terms {
		out[i] = terms[i].value
	}
	return out
}

// exactCollectionTokens returns only identifier-shaped tokens, not every noun in
// a question. Exact lookups are cheap indexed probes and produce retrieval
// candidates, never selected scope or proof that similarly named data is absent.
// Keeping this bounded by the configured query width avoids turning prose into a
// catalog scan while removing a needless model decision for names such as
// intune_devices, node07 or crowdstrike-hosts. Plain prose/camelCase field names
// stay on semantic navigation so this optimization does not probe every noun.
func exactCollectionTokens(question string, limit int) []string {
	if limit < 1 {
		return nil
	}
	seen := map[string]bool{}
	out := []string{}
	words := strings.Fields(question)
	clean := func(raw string) string { return strings.Trim(raw, "\"'`()[]{}<>,.;:!?") }
	add := func(token string) bool {
		if token == "" || len(token) > 256 || !utf8.ValidString(token) || seen[token] {
			return false
		}
		hasLetter, hasDigit, hasSeparator := false, false, false
		for _, r := range token {
			hasLetter = hasLetter || unicode.IsLetter(r)
			hasDigit = hasDigit || unicode.IsDigit(r)
			hasSeparator = hasSeparator || r == '_' || r == '-' || r == '/'
		}
		if !hasLetter || !(hasDigit || hasSeparator) {
			return false
		}
		seen[token] = true
		out = append(out, token)
		return len(out) == limit
	}
	// Expand an explicit, bounded numeric collection range. This is caller-owned
	// identity syntax (for example shard00 through shard15), not a catalog scan.
	// It lets path hydration preserve every named branch instead of collapsing the
	// request to the shortest route between the two endpoint tokens.
	for i := 0; i+2 < len(words); i++ {
		middle := strings.ToLower(clean(words[i+1]))
		if middle != "through" && middle != "to" {
			continue
		}
		left, right := clean(words[i]), clean(words[i+2])
		lp, ln, lw, lok := numericIdentifierSuffix(left)
		rp, rn, rw, rok := numericIdentifierSuffix(right)
		if !lok || !rok || lp != rp || lw != rw || rn < ln || rn-ln+1 > limit {
			continue
		}
		for n := ln; n <= rn; n++ {
			if add(fmt.Sprintf("%s%0*d", lp, lw, n)) {
				return out
			}
		}
	}
	for _, raw := range words {
		if add(clean(raw)) {
			break
		}
	}
	return out
}

func numericIdentifierSuffix(token string) (prefix string, number, width int, ok bool) {
	i := len(token)
	for i > 0 && token[i-1] >= '0' && token[i-1] <= '9' {
		i--
	}
	if i == 0 || i == len(token) {
		return "", 0, 0, false
	}
	n, err := strconv.Atoi(token[i:])
	if err != nil {
		return "", 0, 0, false
	}
	return token[:i], n, len(token) - i, true
}

func deterministicApprovedPathScope(exact []string, paths []QuestionRelationPath, limit int) []string {
	if len(exact) < 2 || len(paths) == 0 || limit < 2 {
		return nil
	}
	root := exact[0]
	for _, target := range exact[1:] {
		connected := false
		for _, path := range paths {
			if len(path.Collections) > 1 && ((path.Collections[0] == root && path.Collections[len(path.Collections)-1] == target) || (path.Collections[0] == target && path.Collections[len(path.Collections)-1] == root)) {
				connected = true
				break
			}
		}
		if !connected {
			return nil
		}
	}
	nodes, edges := map[string]bool{}, map[string]bool{}
	for _, path := range paths {
		for _, collection := range path.Collections {
			nodes[collection] = true
		}
		for _, relation := range path.Relations {
			edges[relation.ID] = true
		}
	}
	if len(nodes) > limit || len(edges) != len(nodes)-1 {
		return nil
	}
	out, included := []string{}, map[string]bool{}
	for _, collection := range exact {
		if !nodes[collection] {
			return nil
		}
		if !included[collection] {
			out, included[collection] = append(out, collection), true
		}
	}
	var intermediate []string
	for collection := range nodes {
		if !included[collection] {
			intermediate = append(intermediate, collection)
		}
	}
	sort.Strings(intermediate)
	return append(out, intermediate...)
}

// Discovery is evidence of bounded retrieval, never a completeness claim or
// execution authority. No source identities, examples or provider text appear.
type QuestionDiscovery struct {
	RelationshipView   string                          `json:"relationship_view"`
	Version            string                          `json:"version"`
	Coverage           string                          `json:"coverage"`
	ScopePolicy        string                          `json:"scope_policy"`
	Exhaustive         bool                            `json:"exhaustive"`
	Calls              int                             `json:"calls"`
	ContextBytes       int                             `json:"context_bytes"`
	SelectedScope      []QuestionScope                 `json:"selected_scope,omitempty"`
	Searches           []DiscoverySearch               `json:"searches"`
	Inspected          []string                        `json:"inspected,omitempty"`
	Prefetched         []string                        `json:"prefetched,omitempty"`
	CombinedPlanning   bool                            `json:"combined_planning,omitempty"`
	RelatedCollections []schemacatalog.CollectionEntry `json:"related_collections,omitempty"`
	Candidates         []schemacatalog.CollectionCard  `json:"candidates,omitempty"`
	SemanticCoverage   string                          `json:"semantic_coverage,omitempty"`
	RelationshipPaths  []QuestionRelationPath          `json:"relationship_paths,omitempty"`
	RetrievalIntent    *RetrievalIntent                `json:"retrieval_intent,omitempty"`
}
type DiscoverySearch struct {
	Request schemacatalog.CollectionSearch `json:"request"`
	Page    schemacatalog.CollectionPage   `json:"page"`
}
type discoveryInspection struct {
	knownBefore        map[string]int64
	Collection         string                          `json:"collection"`
	Descriptions       []QuestionDescription           `json:"descriptions"`
	Relations          []QuestionRelation              `json:"approved_relations"`
	MoreDescriptions   bool                            `json:"more_descriptions"`
	MoreRelations      bool                            `json:"more_relations"`
	RelatedCollections []schemacatalog.CollectionEntry `json:"related_collections"`
	DescriptionRefs    []discoveryMeaningRef           `json:"description_refs,omitempty"`
	RelationRefs       []discoveryMeaningRef           `json:"approved_relation_refs,omitempty"`
}
type discoveryContext struct {
	RelationshipView         string `json:"relationship_view,omitempty"`
	pageInspections          bool
	inspectionPage           string
	InspectionPages          []discoveryInspectionPage      `json:"inspection_pages,omitempty"`
	ActiveInspectionPage     string                         `json:"active_inspection_page,omitempty"`
	FollowUp                 *QuestionFollowUpContext       `json:"follow_up,omitempty"`
	Version                  string                         `json:"version"`
	Question                 string                         `json:"question"`
	Coverage                 string                         `json:"coverage"`
	ScopePolicy              string                         `json:"scope_policy"`
	Exhaustive               bool                           `json:"exhaustive"`
	CallsRemaining           int                            `json:"calls_remaining"`
	EmptySearchesRemaining   int                            `json:"empty_searches_remaining"`
	Searches                 []DiscoverySearch              `json:"searches"`
	Inspections              []discoveryInspection          `json:"inspections"`
	QueryMetadata            *QuestionContext               `json:"query_metadata,omitempty"`
	FieldNavigation          *QuestionFieldNavigation       `json:"field_navigation,omitempty"`
	Candidates               []schemacatalog.CollectionCard `json:"candidates,omitempty"`
	SemanticCoverage         string                         `json:"semantic_coverage,omitempty"`
	RelationshipPaths        []QuestionRelationPath         `json:"relationship_paths,omitempty"`
	PathRelations            []QuestionRelation             `json:"path_relations,omitempty"`
	RetrievalIntent          *RetrievalIntent               `json:"retrieval_intent,omitempty"`
	IndistinguishableSources [][]string                     `json:"indistinguishable_sources,omitempty"`
	Feedback                 string                         `json:"feedback,omitempty"`
}
type discoveryDecision struct {
	Page                string                          `json:"page,omitempty"`
	DescriptionSearches []QuestionDescriptionLookup     `json:"description_searches,omitempty"`
	FieldSearches       []QuestionFieldLookup           `json:"field_searches,omitempty"`
	Action              string                          `json:"action"`
	Search              *schemacatalog.CollectionSearch `json:"search,omitempty"`
	Collection          string                          `json:"collection,omitempty"`
	From                string                          `json:"from,omitempty"`
	To                  string                          `json:"to,omitempty"`
	Collections         []string                        `json:"collections,omitempty"`
	Reason              string                          `json:"reason,omitempty"`
	Clarification       string                          `json:"clarification,omitempty"`
	Plan                json.RawMessage                 `json:"plan,omitempty"`
	Combine             string                          `json:"combine,omitempty"`
	Plans               []json.RawMessage               `json:"plans,omitempty"`
}
type discoveryEnvelope struct {
	Version  string            `json:"version"`
	Decision discoveryDecision `json:"decision"`
}

func ensureDiscoveryCandidate(trace *QuestionDiscovery, collection string, generation int64) {
	if trace == nil || collection == "" || generation < 1 {
		return
	}
	for _, card := range trace.Candidates {
		if card.Collection == collection {
			return
		}
	}
	trace.Candidates = append(trace.Candidates, schemacatalog.CollectionCard{Collection: collection, Generation: generation})
}

func questionRelationPaths(paths []schemacatalog.RelationPath) ([]QuestionRelationPath, []QuestionRelation) {
	var wirePaths []QuestionRelationPath
	var relations []QuestionRelation
	for _, path := range paths {
		wirePath := QuestionRelationPath{Collections: append([]string(nil), path.Collections...)}
		for _, relation := range path.Relations {
			wire := questionRelation(relation)
			relations = append(relations, wire)
			wirePath.Relations = append(wirePath.Relations, discoveryMeaningRef{ID: relation.ID, Revision: relation.Revision})
		}
		wirePaths = append(wirePaths, wirePath)
	}
	return wirePaths, relations
}

func decodeDiscovery(raw []byte) (discoveryDecision, bool) {
	var e discoveryEnvelope
	if len(raw) == 0 || len(raw) > 16<<10 || !utf8.Valid(raw) {
		return e.Decision, false
	}
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "model", CollectionID: "discovery"}, Slice: "one", Snapshot: "one"}, jsonprofile.DefaultLimits())
	if p.Observe(raw) != nil || !p.Summary().Complete || !strictKeys(raw, reflect.TypeOf(e)) || json.Unmarshal(raw, &e) != nil || e.Version != discoveryVersion {
		return e.Decision, false
	}
	// Decode the selected branch separately: even irrelevant empty keys must not
	// turn a refusal into a selection or make two actions coexist.
	var envelope map[string]json.RawMessage
	var decision map[string]json.RawMessage
	json.Unmarshal(raw, &envelope)
	json.Unmarshal(envelope["decision"], &decision)
	keys := map[string][]string{"search": {"action", "search"}, "inspect": {"action", "collection"}, "select": {"action", "collections"}, "select_fields": {"action", "collections", "field_searches"}, "query": {"action", "collections", "plan"}, "aggregate": {"action", "collections", "combine", "plans"}, "abstained": {"action", "reason", "clarification"}}
	keys["select_descriptions"] = []string{"action", "collections", "description_searches"}
	keys["resolve"] = []string{"action", "collection"}
	keys["find_path"] = []string{"action", "from", "to"}
	keys["inspection_page"] = []string{"action", "page"}
	want, ok := keys[e.Decision.Action]
	if !ok || len(decision) != len(want) {
		return e.Decision, false
	}
	for _, k := range want {
		if _, ok := decision[k]; !ok {
			return e.Decision, false
		}
	}
	return e.Decision, true
}

// discoverAnswer permits one whole-discovery restart only when deterministic
// compatibility checks prove that the schema contract changed after metadata
// selection. Ordinary publication races remain inside their existing no-model
// retry; authority, meaning, provider, invalid-plan and availability failures
// are never retried here.
func (s *Server) discoverAnswer(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool) (QuestionResult, error) {
	first := *s
	firstPlanner := &countingQuestionProvider{ModelProvider: s.options.Planner}
	first.options.Planner = firstPlanner
	out, err := first.discoverAnswerOnce(ctx, tenant, in, allowExamples)
	out.Attempts = max(out.Attempts, firstPlanner.calls)
	// Only the current opaque-handle metadata-navigation path can reconstruct its
	// candidate graph from scratch without exposing or reusing stale field IDs.
	// Legacy discovery retains its established fail-closed conflict contract.
	if s.options.Navigation == nil || !s.options.UsePlanHandles || !errors.Is(err, errQuestionSchemaChanged) || ctx.Err() != nil {
		return out, err
	}
	second := *s
	secondPlanner := &countingQuestionProvider{ModelProvider: s.options.Planner}
	second.options.Planner = secondPlanner
	retried, retryErr := second.discoverAnswerOnce(ctx, tenant, in, allowExamples)
	retried.Attempts = max(retried.Attempts, secondPlanner.calls)
	retried.Attempts += out.Attempts
	retried.ContextBytes += out.ContextBytes
	// A malformed second proposal does not turn an observed schema conflict into
	// a successful response. Preserve the original fail-closed result.
	if retryErr == nil && retried.Status == "abstained" && retried.Reason == "invalid_proposal" {
		return out, err
	}
	return retried, retryErr
}

type countingQuestionProvider struct {
	ModelProvider
	calls int
}

func (p *countingQuestionProvider) ProposeStructured(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
	p.calls++
	return p.ModelProvider.ProposeStructured(ctx, instructions, body, schema)
}

func (s *Server) discoverAnswerOnce(ctx context.Context, tenant string, in QuestionRequest, allowExamples func(jsonprofile.Collection, string) bool) (QuestionResult, error) {
	discoveryCalls := s.questionPolicy().DiscoveryCalls
	if s.options.Collections == nil {
		return QuestionResult{}, ErrUnsupported
	}
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "catalog"}).Validate() != nil {
		return QuestionResult{}, ErrInvalid
	}
	trace := &QuestionDiscovery{Version: discoveryVersion, Coverage: "published_schemas_only", ScopePolicy: discoveryScopePolicy, Searches: []DiscoverySearch{}}
	trace.RelationshipView = "observed_dependencies"
	meta := discoveryContext{Version: discoveryVersion, Question: in.Question, FollowUp: followUpContext(in.FollowUp), Coverage: trace.Coverage, ScopePolicy: trace.ScopePolicy, Searches: []DiscoverySearch{}, Inspections: []discoveryInspection{}}
	meta.RelationshipView = trace.RelationshipView
	meta.pageInspections = true
	known := map[string]int64{}
	widePreparationAttempted := false
	notes := map[string]int64{}
	relations := map[string]QuestionRelation{}
	inspected := map[string]bool{}
	seenSearches := map[string]bool{}
	seenPaths := map[string]bool{}
	fieldRecoveryUsed := false
	descriptionPhraseRecoveryUsed := false
	emptySearches := 0
	observedSchemas := map[string]Schema{}
	observedFields := map[string]QuestionCollection{}
	var observedCandidates *preparedQuestion
	var observedWide *preparedQuestion
	exactCollections := []string{}
	// Pin the meaning catalog before any inspection can influence selection.
	// A new conflicting note must invalidate scope selection, not only planning.
	meaningCut := &preparedQuestion{}
	if reader, ok := s.options.Meaning.(schemacatalog.DescriptionVersionReader); ok {
		revision, err := reader.DescriptionRevision(ctx, tenant)
		if err != nil {
			return QuestionResult{}, err
		}
		meaningCut.descriptionRevision = &revision
	}
	// Resolve explicit caller-owned identifiers before model-guided retrieval.
	// Misses remain misses, not absence claims; all hits still require ordinary
	// schema inspection, relationship hydration and plan validation.
	for _, collection := range exactCollectionTokens(in.Question, s.questionPolicy().MaxCollections) {
		search := schemacatalog.CollectionSearch{ExactCollection: collection, Limit: 1}
		page, err := s.options.Collections.Collections(ctx, tenant, search)
		if err != nil {
			return QuestionResult{}, err
		}
		// A miss is no evidence at all and must not consume the model's search
		// history or change empty-search budgeting.
		if len(page.Collections) == 0 {
			continue
		}
		if page.Coverage != trace.Coverage || page.Freshness != "unchecked" || page.NextCollection != "" || len(page.Collections) > 1 {
			return QuestionResult{}, ErrConflict
		}
		meta.Searches = append(meta.Searches, DiscoverySearch{Request: search, Page: page})
		trace.Searches = append(trace.Searches, DiscoverySearch{Request: search, Page: page})
		entry := page.Collections[0]
		if entry.Collection != collection || entry.Generation < 1 {
			return QuestionResult{}, ErrConflict
		}
		known[entry.Collection] = entry.Generation
		exactCollections = append(exactCollections, entry.Collection)
		card := schemacatalog.CollectionCard{Collection: entry.Collection, Generation: entry.Generation}
		meta.Candidates = append(meta.Candidates, card)
		trace.Candidates = append(trace.Candidates, card)
	}
	navigationTerms := discoveryQuestionTerms(in.Question, 8)
	discoveryTurns := discoveryCalls
	var requirements *requirementNavigation
	invalidSearchCorrections := 0
	invalidPlanCorrections := 0
	var literalFallback *requirementNavigation
	var literalPage *schemacatalog.NavigationPage
	if s.options.Navigation != nil && meaningCut.descriptionRevision != nil && in.FollowUp == nil {
		if n := newLiteralRequirementNavigation(in.Question); n != nil {
			page, err := n.retrieve(ctx, s.options.Navigation, tenant)
			if err != nil {
				return QuestionResult{}, err
			}
			literalFallback = n
			if len(page.Cards) > 0 || len(meta.Candidates) > 0 {
				requirements, literalPage = n, &page
				requirements.MeaningRevision = *meaningCut.descriptionRevision
			}
		}
	}
	if requirements == nil && s.options.IntentPlanner != nil && in.FollowUp == nil {
		intent, ok, contextBytes, err := requestRetrievalIntent(ctx, s.options.IntentPlanner, in.Question)
		trace.Calls++
		trace.ContextBytes += contextBytes
		discoveryTurns--
		if ctx.Err() != nil {
			return QuestionResult{}, ctx.Err()
		}
		// Intent retrieval is an availability optimization, not authority. A
		// malformed or unavailable sketch falls back to deterministic terms.
		if err == nil && ok {
			trace.RetrievalIntent = &intent
			meta.RetrievalIntent = &intent
			navigationTerms = intent.searchTerms(in.Question)
		}
	}
	if discoveryTurns < 1 {
		return abstain("metadata_budget", "Discovery exhausted its model-call budget before catalog navigation."), nil
	}
	if requirements == nil && s.options.Navigation != nil && meaningCut.descriptionRevision != nil {
		requirements = newRequirementNavigation(meta.RetrievalIntent)
		if requirements != nil {
			requirements.MeaningRevision = *meaningCut.descriptionRevision
		}
	}
	if s.options.Navigation != nil {
		if len(navigationTerms) > 0 || requirements != nil {
			search := schemacatalog.NavigationSearch{Terms: navigationTerms, Limit: discoveryPreparationCandidates}
			var page schemacatalog.NavigationPage
			var err error
			if literalPage != nil {
				page = *literalPage
			} else if requirements != nil {
				page, err = requirements.retrieve(ctx, s.options.Navigation, tenant)
			} else {
				page, err = s.options.Navigation.NavigationCandidates(ctx, tenant, search)
			}
			if err != nil {
				return QuestionResult{}, err
			}
			if page.Coverage != trace.Coverage || len(page.Cards) > search.Limit {
				return QuestionResult{}, ErrConflict
			}
			for _, card := range page.Cards {
				if (jsonprofile.Collection{TenantID: tenant, CollectionID: card.Collection}).Validate() != nil || card.Generation < 1 {
					return QuestionResult{}, ErrConflict
				}
				if old, exists := known[card.Collection]; exists && old != card.Generation {
					return QuestionResult{}, ErrConflict
				}
				known[card.Collection] = card.Generation
			}
			for _, card := range page.Cards {
				exists := false
				for _, candidate := range meta.Candidates {
					exists = exists || candidate.Collection == card.Collection
				}
				if !exists {
					meta.Candidates = append(meta.Candidates, card)
					trace.Candidates = append(trace.Candidates, card)
				}
			}
			meta.SemanticCoverage = page.SemanticCoverage
			trace.SemanticCoverage = page.SemanticCoverage
		}
	}
	if requirements == nil && literalFallback != nil && len(meta.Candidates) > 0 {
		requirements = literalFallback
		requirements.MeaningRevision = *meaningCut.descriptionRevision
	}
	checkPaths := func() error {
		for _, relation := range meta.PathRelations {
			if _, err := s.observedDiscoveryRelation(ctx, tenant, relation); err != nil {
				return err
			}
		}
		return nil
	}
	acceptMeaning := func(descriptions []QuestionDescription, mappings []QuestionRelation) error {
		nextNotes, nextRelations := maps.Clone(notes), maps.Clone(relations)
		for _, d := range descriptions {
			if rev, ok := nextNotes[d.ID]; ok && rev != d.Revision {
				return ErrConflict
			}
			nextNotes[d.ID] = d.Revision
		}
		for _, r := range mappings {
			if prior, ok := nextRelations[r.ID]; ok && prior.Revision != r.Revision {
				if prior.Origin == schemacatalog.AutomaticInferredState {
					return errQuestionSchemaChanged
				}
				return ErrConflict
			}
			nextRelations[r.ID] = r
		}
		notes, relations = nextNotes, nextRelations
		return nil
	}
	acceptInspection := func(inspection discoveryInspection, prefetched bool) error {
		if err := acceptMeaning(inspection.Descriptions, inspection.Relations); err != nil {
			return err
		}
		for _, entry := range inspection.RelatedCollections {
			known[entry.Collection] = entry.Generation
		}
		meta.Inspections = append(meta.Inspections, inspection)
		meta.inspectionPage = ""
		trace.RelatedCollections = append(trace.RelatedCollections, inspection.RelatedCollections...)
		trace.Inspected = append(trace.Inspected, inspection.Collection)
		if prefetched {
			trace.Prefetched = append(trace.Prefetched, inspection.Collection)
		}
		inspected[inspection.Collection] = true
		if requirements != nil && requirements.Warmed {
			focus := []string{inspection.Collection}
			for _, r := range inspection.Relations {
				focus = append(focus, r.Definition.Left.Collection, r.Definition.Right.Collection)
			}
			requirements.focus(focus...)
		}
		return nil
	}
	resolveInspectedNeighbor := func(collection string) (int64, bool, error) {
		grounded := false
		for _, inspection := range meta.Inspections {
			for _, relation := range inspection.Relations {
				left, right := relation.Definition.Left.Collection, relation.Definition.Right.Collection
				grounded = grounded || left == collection && known[right] > 0 || right == collection && known[left] > 0
			}
		}
		if !grounded && s.options.Meaning != nil {
			for existing := range known {
				paths, err := schemacatalog.FindApprovedRelationPaths(ctx, tenant, existing, collection, s.questionPolicy().MaxCollections, s.options.Meaning.Relations)
				if err != nil {
					return 0, false, err
				}
				if paths.Exhaustive && len(paths.Paths) > 0 {
					grounded = true
					break
				}
			}
		}
		if !grounded {
			return 0, false, nil
		}
		page, err := s.options.Collections.Collections(ctx, tenant, schemacatalog.CollectionSearch{ExactCollection: collection, Limit: 1})
		if err != nil {
			return 0, false, err
		}
		if page.Coverage != trace.Coverage || page.Freshness != "unchecked" || page.NextCollection != "" || len(page.Collections) > 1 {
			return 0, false, ErrConflict
		}
		if len(page.Collections) == 0 || page.Collections[0].Collection != collection || page.Collections[0].Generation < 1 {
			return 0, false, nil
		}
		entry := page.Collections[0]
		known[collection] = entry.Generation
		trace.RelatedCollections = append(trace.RelatedCollections, entry)
		return entry.Generation, true, nil
	}
	// Shared optional staging for model-resolved and explicit follow-up roots.
	// Discovery evidence is retained; this never selects execution scope.
	prefetchRoot := func(collection string) error {
		if s.options.Meaning == nil || inspected[collection] {
			return nil
		}
		prefetchCtx, cancel := context.WithTimeout(ctx, discoveryPrefetchTimeout)
		inspection, err := s.readDiscoveryInspection(prefetchCtx, tenant, collection, known)
		if err == nil {
			err = prefetchCtx.Err()
		}
		cancel()
		if err != nil {
			return nil
		}
		candidate := meta
		candidate.pageInspections = false // speculative first-root evidence must fit in full
		candidate.Inspections = append(append([]discoveryInspection(nil), meta.Inspections...), inspection)
		candidateKnown := maps.Clone(known)
		for _, entry := range inspection.RelatedCollections {
			candidateKnown[entry.Collection] = entry.Generation
		}
		body, _ := json.Marshal(candidate)
		candidateInspected := maps.Clone(inspected)
		candidateInspected[inspection.Collection] = true
		candidateSchema := discoverySchema(candidateKnown, trace.Searches, candidateInspected)
		s.finalizeDiscoverySchema(candidateSchema, candidateKnown, meaningCut.descriptionRevision != nil)
		schema, _ := json.Marshal(candidateSchema)
		if len(body)+len(schema)+len(discoveryInstructions) <= discoveryContextBytes && trace.ContextBytes+len(body) <= discoveryTotalBytes {
			return acceptInspection(inspection, true)
		}
		return nil
	}
	// Ranked navigation is retrieval evidence, not selected scope. Spend one
	// bounded metadata inspection before the first discovery model call, keeping
	// every competing candidate visible. Failure/overflow leaves ordinary model
	// navigation intact. This uses persisted bindings, never raw record samples.
	if s.options.Meaning != nil && len(exactCollections) > 1 {
		root := exactCollections[0]
		for _, target := range exactCollections[1:] {
			result, err := schemacatalog.FindApprovedRelationPaths(ctx, tenant, root, target, s.questionPolicy().MaxCollections, s.options.Meaning.Relations)
			if err != nil {
				return QuestionResult{}, err
			}
			// Optional deterministic enrichment: an incomplete/no-path result is
			// not absence evidence and leaves ordinary navigation available.
			if !result.Exhaustive || len(result.Paths) == 0 {
				continue
			}
			seenPaths[root+"\x00"+target] = true
			seenPaths[target+"\x00"+root] = true
			wirePaths, pathRelations := questionRelationPaths(result.Paths)
			for _, path := range result.Paths {
				for _, collection := range path.Collections {
					if known[collection] > 0 {
						continue
					}
					search := schemacatalog.CollectionSearch{ExactCollection: collection, Limit: 1}
					page, err := s.options.Collections.Collections(ctx, tenant, search)
					if err != nil {
						return QuestionResult{}, err
					}
					if page.Coverage != trace.Coverage || page.Freshness != "unchecked" || page.NextCollection != "" || len(page.Collections) != 1 || page.Collections[0].Collection != collection || page.Collections[0].Generation < 1 {
						return QuestionResult{}, ErrConflict
					}
					known[collection] = page.Collections[0].Generation
					trace.RelatedCollections = append(trace.RelatedCollections, page.Collections[0])
					trace.Searches = append(trace.Searches, DiscoverySearch{Request: search, Page: page})
				}
			}
			if err := acceptMeaning(nil, pathRelations); err != nil {
				return QuestionResult{}, err
			}
			for _, relation := range pathRelations {
				found := false
				for _, existing := range meta.PathRelations {
					found = found || existing.ID == relation.ID && existing.Revision == relation.Revision
				}
				if !found {
					meta.PathRelations = append(meta.PathRelations, relation)
				}
			}
			meta.RelationshipPaths = append(meta.RelationshipPaths, wirePaths...)
			trace.RelationshipPaths = append(trace.RelationshipPaths, wirePaths...)
		}
		meta.Searches = trace.Searches
	}
	exactPathScope := deterministicApprovedPathScope(exactCollections, meta.RelationshipPaths, s.questionPolicy().MaxCollections)
	if requirements != nil && len(exactPathScope) == 0 {
		for _, card := range meta.Candidates {
			requirements.Priority = append(requirements.Priority, card.Collection)
		}
		if err := requirements.stage(ctx, s, tenant, known); err != nil {
			return QuestionResult{}, err
		}
		if err := requirements.warmGraph(ctx, s, tenant, known, meta.Candidates, acceptInspection); err != nil {
			return QuestionResult{}, err
		}
	}
	if requirements == nil && in.FollowUp == nil && len(meta.Candidates) > 0 {
		if err := prefetchRoot(meta.Candidates[0].Collection); err != nil {
			return QuestionResult{}, err
		}
	}
	if in.FollowUp != nil {
		// The prior root is already explicit. Resolve its identity without spending
		// inference, using the same bounded/replayed evidence as a model lookup.
		search := schemacatalog.CollectionSearch{ExactCollection: in.FollowUp.Query.Plan.Collection, Limit: 1}
		page, err := s.options.Collections.Collections(ctx, tenant, search)
		if err != nil {
			return QuestionResult{}, err
		}
		if page.Coverage != trace.Coverage || page.Freshness != "unchecked" || page.NextCollection != "" || len(page.Collections) > 1 {
			return QuestionResult{}, ErrConflict
		}
		if len(page.Collections) == 0 {
			return QuestionResult{}, ErrMissing
		}
		entry := page.Collections[0]
		if entry.Collection != search.ExactCollection || entry.Generation < 1 {
			return QuestionResult{}, ErrConflict
		}
		known[entry.Collection] = entry.Generation
		trace.Searches = append(trace.Searches, DiscoverySearch{Request: search, Page: page})
		meta.Searches = trace.Searches
		key, _ := json.Marshal(search)
		seenSearches[string(key)] = true
		if err := prefetchRoot(entry.Collection); err != nil {
			return QuestionResult{}, err
		}
	}
	refuse := func(reason, clarification string) (QuestionResult, error) {
		out := abstain(reason, clarification)
		if reason == "ambiguous_request" {
			out.ClarificationChoices = relationClarificationChoices(in.Question, meta)
			if len(out.ClarificationChoices) == 0 {
				out.ClarificationChoices = collectionClarificationChoices(in.Question, trace.Candidates)
			}
		}
		out.Discovery = trace
		out.Attempts = trace.Calls
		out.ContextBytes = trace.ContextBytes
		return out, nil
	}
	checkNotesOnce := func(ctx context.Context) error {
		failed := func(stage string, err error) error {
			if err != nil {
				s.recordPreparation("revalidate_"+stage, time.Now(), err, 0)
			}
			return err
		}
		if err := s.checkDescriptionRevision(ctx, tenant, meaningCut); err != nil {
			return failed("description_cut", err)
		}
		if requirements != nil {
			if err := requirements.checkOverviews(ctx, s, tenant, known); err != nil {
				return failed("overviews", err)
			}
		}
		for id, rev := range notes {
			d, err := s.options.Meaning.Description(ctx, tenant, id)
			if err != nil {
				return failed("description", err)
			}
			if d.Deleted || d.Revision != rev {
				return failed("description", ErrConflict)
			}
		}
		for id, observed := range relations {
			r, err := s.options.Meaning.Relation(ctx, tenant, id)
			if drift := discoveryRelationDrift(observed, r, err); drift != nil {
				return failed("relation", drift)
			}
		}
		if err := s.checkDiscoveryCandidateRelations(ctx, tenant, observedCandidates); err != nil {
			return failed("candidate_relations", err)
		}
		if err := s.refreshDiscoveryEvidence(ctx, tenant, trace.Searches, meta.Inspections, known, observedSchemas, observedFields); err != nil {
			return failed("discovery_evidence", err)
		}
		if observedWide != nil {
			if err := s.checkDiscoveryCandidateRelations(ctx, tenant, observedWide); err != nil {
				return failed("wide_relations", err)
			}
			if err := s.checkFieldMetadata(ctx, tenant, observedWide); err != nil {
				return failed("wide_fields", err)
			}
			return failed("wide_reconcile", reconcileDiscoveryFieldGenerations(known, observedWide.schemas, func() error {
				return s.refreshDiscoveryEvidence(ctx, tenant, trace.Searches, meta.Inspections, known, observedSchemas, observedFields)
			}))
		}
		return nil
	}
	checkNotes := func() error {
		return retryQuestionPublication(ctx, func() error {
			if err := checkNotesOnce(ctx); err != nil {
				return err
			}
			// Ranked retrieval is advisory nomination captured at question start,
			// not execution authority. Replaying it here made unrelated catalog
			// movement invalidate a fully hydrated plan. Selected fields, meaning,
			// relationships and source contracts are revalidated above/below.
			if err := checkPaths(); err != nil {
				s.recordPreparation("revalidate_paths", time.Now(), err, 0)
				return err
			}
			return nil
		})
	}
	type correctionDispatch struct {
		prepared           *preparedQuestion
		draft              *requirementDraft
		body               []byte
		schema             map[string]any
		instructions       string
		scopeOnlyPrepared  bool
		legacyFieldHandles map[string]string
		fieldHandoff       bool
		descriptionHandoff []string
	}
	var correction *correctionDispatch
	// With exactly two explicit identifiers and one complete approved path, the
	// required metadata scope is deterministic. Selecting that path does not
	// interpret predicates or authorize execution; it only skips a model call
	// whose answer can contain no additional information. The scoped planner still
	// constructs the query and every relation is revalidated below.
	var deterministicScope []string
	deterministicSelection := false
	deterministicScope = append(deterministicScope, exactPathScope...)
	for turn := 0; turn < discoveryTurns; turn++ {
		if ctx.Err() != nil {
			return QuestionResult{}, ctx.Err()
		}
		if trace.Calls >= discoveryCalls {
			break
		}
		// A rejected, unexecuted plan can be corrected against the same bounded
		// metadata without walking the discovery evidence twice in succession.
		// A valid correction is still fenced by executeQuestionProposal and the
		// discoveryGuardExecutor immediately before data execution, then checked
		// again below before an answer is released.
		if correction == nil {
			if err := checkNotes(); err != nil {
				return QuestionResult{}, err
			}
		}
		meta.CallsRemaining = min(discoveryTurns-turn, discoveryCalls-trace.Calls)
		meta.EmptySearchesRemaining = discoveryEmptySearches - emptySearches
		meta.QueryMetadata = nil
		meta.FieldNavigation = nil
		body, err := marshalDiscoveryContext(meta)
		if err != nil {
			return QuestionResult{}, ErrInvalid
		}
		schema := discoverySchema(known, trace.Searches, inspected)
		instructions := discoveryInstructions
		var prepared *preparedQuestion
		var draft *requirementDraft
		scopeOnlyPrepared := false
		var legacyFieldHandles map[string]string
		fieldHandoff := false
		var descriptionHandoff []string
		if correction != nil {
			prepared, draft, body, schema, instructions = correction.prepared, correction.draft, correction.body, correction.schema, correction.instructions
			scopeOnlyPrepared, legacyFieldHandles = correction.scopeOnlyPrepared, correction.legacyFieldHandles
			fieldHandoff, descriptionHandoff = correction.fieldHandoff, correction.descriptionHandoff
			correction = nil
			goto dispatch
		}
		if requirements == nil {
			// Candidate retrieval is not execution scope. Even a broad candidate set
			// can hand off a small selected scope and its first field lookups together.
			// No fields are asserted here; answerMetadata validates the actual pages.
			if len(inspected) > 0 {
				fieldHandoff = true
				body, schema, instructions = s.discoveryFieldHandoff(meta, known, inspected, meaningCut.descriptionRevision != nil)
				if meaningCut.descriptionRevision != nil {
					descriptionHandoff = discoveryDescriptionCandidates(meta, known)
				}
			}
			uniqueRoot := uniqueDiscoveryRoot(trace.Searches)
			uniqueWithoutMeaning := s.options.Meaning == nil && uniqueRoot
			focusKnown, focused := discoveryWorkingSetFocus(known, meta, s.questionPolicy().MaxCollections)
			if meta.inspectionPage == "" && len(focusKnown) > 0 && len(focusKnown) <= discoveryPreparationCandidates && (len(inspected) > 0 || uniqueWithoutMeaning) {
				// Optional bounded staging: never silently select a candidate, grow
				// context caps or poison provenance when metadata cannot be loaded.
				// One bounded preparation opportunity after an inspection, even when a
				// search exposed multiple candidates. All known candidates and negative
				// field pages remain evidence; preparation does not select a scope or
				// settle ambiguity. Look-ahead uses a unique root or inspected focus.
				uniqueInspected := uniqueRoot && len(inspected) == 1 && inspected[trace.Searches[len(trace.Searches)-1].Page.Collections[0].Collection]
				initialCandidate := !widePreparationAttempted && (len(inspected) > 0 || uniqueWithoutMeaning)
				loadBudget := discoveryPrefetchTimeout
				if initialCandidate {
					widePreparationAttempted = true
				}
				loadCtx, cancel := context.WithTimeout(ctx, loadBudget)
				candidateKnown := known
				var frontier []discoveryInspection
				var candidate *preparedQuestion
				var loadErr error
				for preparation := 0; preparation < 3; preparation++ {
					candidateKnown, frontier = known, nil
					loadKnown := known
					if focused {
						// The full catalog stays discoverable/selectable. Only schema
						// staging follows this inspected neighborhood, under the same
						// time, field and graph ceilings as the unique-root look-ahead.
						loadKnown, _ = discoveryWorkingSetFocus(known, meta, s.questionPolicy().MaxCollections)
						// Dense page staging must not immediately re-expand the entire
						// neighborhood it just bounded. Explicit navigation remains.
						if len(discoveryInspectionView(meta).InspectionPages) == 0 {
							loadKnown, frontier = s.expandDiscoveryFrontier(loadCtx, tenant, loadKnown, inspected)
						}
						candidateKnown = maps.Clone(known)
						for col, generation := range loadKnown {
							candidateKnown[col] = generation
						}
					}
					// One bounded look-ahead after a unique first-search prefetch.
					// Do not expand ambiguous pages or exceed the candidate/time caps.
					if !focused && initialCandidate && uniqueInspected && len(known) > 1 && len(known) < s.questionPolicy().MaxCollections {
						candidateKnown, frontier = s.expandDiscoveryFrontier(loadCtx, tenant, known, inspected)
						loadKnown = candidateKnown
					}
					candidate, loadErr = s.prepareDiscoveryQuestion(loadCtx, tenant, in, loadKnown)
					// One preparation opportunity, with bounded forward-publication
					// restaging under its shared deadline; discarded pages never leak.
					if errors.Is(loadErr, errQuestionWideSchema) && initialCandidate {
						if wide, wideErr := s.prepareDiscoveryFields(loadCtx, tenant, in, loadKnown); wideErr == nil {
							candidate, loadErr = wide, nil
						} else if errors.Is(wideErr, errQuestionPublicationRace) {
							loadErr = wideErr
						} else if prose, proseErr := s.prepareDiscoveryDescriptions(loadCtx, tenant, in, loadKnown); proseErr == nil {
							candidate, loadErr = prose, nil
						} else if errors.Is(proseErr, errQuestionPublicationRace) {
							loadErr = proseErr
						}
					}
					if !initialCandidate || !errors.Is(loadErr, errQuestionPublicationRace) || preparation == 2 {
						break
					}
					// A caught-up header can advance beyond the search result. Replay all
					// admitted evidence before re-staging, without another model call.
					beforeKnown := maps.Clone(known)
					if err := checkNotesOnce(loadCtx); err != nil {
						loadErr = err
						break
					}
					if maps.Equal(beforeKnown, known) && len(candidateKnown) == len(beforeKnown) {
						// No progress: a permanently inconsistent collection index is
						// not a publication race and must not spend more inference.
						cancel()
						return QuestionResult{}, ErrConflict
					}
					// A speculative frontier is not in known yet. Its forward header
					// requires re-reading that frontier, not rejecting because the
					// already-admitted root/neighbor generations stayed unchanged.
				}
				if loadErr == nil || errors.Is(loadErr, errQuestionWideSchema) {
					if err := loadCtx.Err(); err != nil {
						loadErr = err
					}
				}
				cancel()
				if errors.Is(loadErr, errQuestionWideSchema) {
					fieldHandoff = true
					body, schema, instructions = s.discoveryFieldHandoff(meta, known, inspected, meaningCut.descriptionRevision != nil)
					// Wide fields do not invalidate an already verified neighborhood.
					// Admit that bounded frontier independently if the handoff fits;
					// never load its full fields or select its scope on the model's behalf.
					if len(frontier) > 0 {
						withFrontier := meta
						withFrontier.pageInspections = false
						withFrontier.Inspections = append(append([]discoveryInspection(nil), meta.Inspections...), frontier...)
						candidateInspected := maps.Clone(inspected)
						for _, inspection := range frontier {
							candidateInspected[inspection.Collection] = true
						}
						candidateBody, candidateSchema, candidateInstructions := s.discoveryFieldHandoff(withFrontier, candidateKnown, candidateInspected, meaningCut.descriptionRevision != nil)
						s.finalizeDiscoverySchema(candidateSchema, candidateKnown, meaningCut.descriptionRevision != nil)
						encoded, _ := json.Marshal(candidateSchema)
						if len(candidateBody)+len(encoded)+len(candidateInstructions) <= discoveryContextBytes && trace.ContextBytes+len(candidateBody) <= discoveryTotalBytes {
							for _, inspection := range frontier {
								if err := acceptInspection(inspection, true); err != nil {
									return QuestionResult{}, err
								}
							}
							body, schema, instructions = candidateBody, candidateSchema, candidateInstructions
						}
					}
					if meaningCut.descriptionRevision != nil {
						descriptionHandoff = discoveryDescriptionCandidates(meta, known)
					}
				}
				if loadErr == nil {
					if s.options.UsePlanHandles {
						if err := candidate.refreshPlanHandles(); err != nil {
							return QuestionResult{}, err
						}
					}
					withQuery := meta
					if len(frontier) > 0 {
						withQuery.pageInspections = false
					}
					withQuery.QueryMetadata = &candidate.metadata
					withQuery.IndistinguishableSources = indistinguishableSourceGroups(meta, candidate)
					withQuery.FieldNavigation = candidate.prefetchedFields
					withQuery.Inspections = append(append([]discoveryInspection(nil), meta.Inspections...), frontier...)
					candidateInspected := maps.Clone(inspected)
					for _, inspection := range frontier {
						candidateInspected[inspection.Collection] = true
					}
					candidateBody, _ := marshalDiscoveryContext(withQuery)
					candidateSchema := discoveryQuerySchema(candidateKnown, trace.Searches, candidateInspected, candidate.metadata)
					candidateInstructions := discoveryQueryInstructions
					if s.options.UsePlanHandles {
						candidateInstructions = questionPlanHandleInstructions + candidateInstructions
					}
					if candidate.prefetchedFields != nil {
						_, fallback, _ := s.discoveryFieldHandoff(withQuery, candidateKnown, candidateInspected, meaningCut.descriptionRevision != nil)
						candidateSchema = discoveryWideQuerySchema(fallback, candidateSchema)
						candidateInstructions = discoveryWideQueryInstructions
						if s.options.UsePlanHandles {
							candidateInstructions = questionPlanHandleInstructions + candidateInstructions
						}
						if candidate.metadata.DescriptionNavigation != nil {
							candidateInstructions = discoveryDescriptionQueryInstructions
							if s.options.UsePlanHandles {
								candidateInstructions = questionPlanHandleInstructions + candidateInstructions
							}
						}
					}
					ambiguityInstructions := ""
					if len(withQuery.IndistinguishableSources) > 0 {
						ambiguityInstructions = discoveryAmbiguityInstructions
						candidateInstructions = ambiguityInstructions + candidateInstructions
					}
					s.finalizeDiscoverySchema(candidateSchema, candidateKnown, meaningCut.descriptionRevision != nil)
					addDiscoveryInspectionPageSchema(candidateSchema, candidateBody)
					candidateSchemaBytes, _ := json.Marshal(candidateSchema)
					if len(candidateBody)+len(candidateSchemaBytes)+len(candidateInstructions) > discoveryContextBytes {
						candidateInstructions = compactDiscoveryInstructions(candidateInstructions, in.FollowUp != nil)
						candidateBody, loadErr = compactDiscoveryFields(candidateBody, &candidate.metadata)
						if loadErr != nil {
							return QuestionResult{}, loadErr
						}
						var toWire, toStable map[string]string
						if candidate.planHandles != nil {
							toWire = candidate.planHandles.forward["f"]
						} else {
							toWire, toStable = discoveryFieldHandles(candidate.metadata)
						}
						if len(toWire) > 0 {
							candidateBody, loadErr = fieldHandleContext(candidateBody, toWire)
							if loadErr != nil {
								return QuestionResult{}, loadErr
							}
							candidateSchema = fieldHandleSchema(candidateSchema, toWire)
							candidateInstructions = discoveryHandleInstructions + candidateInstructions
							legacyFieldHandles = toStable
						}
						candidateSchema = compactQuestionSchema(candidateSchema)
						candidateSchemaBytes, _ = json.Marshal(candidateSchema)
					}
					evidenceInstructions := ""
					candidateEvidenceInstructions := ""
					if len(candidateBody)+len(candidateSchemaBytes)+len(candidateInstructions) > discoveryContextBytes {
						compact, added, err := compactCandidateEvidence(candidateBody, "")
						if err != nil {
							return QuestionResult{}, err
						}
						candidateBody = compact
						candidateEvidenceInstructions = added
						candidateInstructions = added + candidateInstructions
					}
					if len(candidateBody)+len(candidateSchemaBytes)+len(candidateInstructions) > discoveryContextBytes {
						compact, err := compactInferenceEvidence(candidateBody)
						if err != nil {
							return QuestionResult{}, err
						}
						if len(compact)+len(inferenceTableInstructions) < len(candidateBody) {
							candidateBody = compact
							evidenceInstructions = inferenceTableInstructions
							candidateInstructions = inferenceTableInstructions + candidateInstructions
						}
					}
					// Complete schemas can fit even when the combined query grammar
					// cannot. Retain ALL candidate meaning to disambiguate scope, then
					// let the ordinary planner operate on the model-selected subset.
					// This is not a partial field search or automatic scope selection.
					if candidate.prefetchedFields == nil && len(candidateBody)+len(candidateSchemaBytes)+len(candidateInstructions) > discoveryContextBytes {
						selectionBody, err := discoveryScopeContext(candidateBody)
						if err != nil {
							return QuestionResult{}, err
						}
						selectionSchema := discoverySchema(candidateKnown, trace.Searches, candidateInspected)
						s.finalizeDiscoverySchema(selectionSchema, candidateKnown, meaningCut.descriptionRevision != nil)
						addDiscoveryInspectionPageSchema(selectionSchema, selectionBody)
						selectionBytes, _ := json.Marshal(selectionSchema)
						selectionInstructions := ambiguityInstructions + candidateEvidenceInstructions + evidenceInstructions + compactDiscoveryReferenceInstructions + discoveryPreparedScopeInstructions
						if in.FollowUp != nil {
							selectionInstructions += questionFollowUpInstructions
						}
						s.recordPreparation("scope_body", time.Now(), nil, len(selectionBody))
						s.recordPreparation("scope_schema", time.Now(), nil, len(selectionBytes))
						s.recordPreparation("scope_instructions", time.Now(), nil, len(selectionInstructions))
						if len(selectionBody)+len(selectionBytes)+len(selectionInstructions) <= discoveryContextBytes {
							candidateBody = selectionBody
							candidateSchema, candidateSchemaBytes, candidateInstructions = selectionSchema, selectionBytes, selectionInstructions
							scopeOnlyPrepared = true
						}
					}
					inputBytes := len(candidateBody) + len(candidateSchemaBytes) + len(candidateInstructions)
					var admissionErr error
					if inputBytes > discoveryContextBytes || trace.ContextBytes+len(candidateBody) > discoveryTotalBytes {
						admissionErr = preparationFallback("context_budget")
					}
					s.recordPreparation("admission", time.Now(), admissionErr, inputBytes)
					if len(candidateBody)+len(candidateSchemaBytes)+len(candidateInstructions) <= discoveryContextBytes && trace.ContextBytes+len(candidateBody) <= discoveryTotalBytes {
						for col, g := range candidate.schemas {
							if prior, ok := observedSchemas[col]; ok && (prior.Generation != g.Generation || prior.Source != g.Source) {
								return QuestionResult{}, ErrConflict
							}
						}
						if err := acceptMeaning(candidate.metadata.Descriptions, candidate.metadata.Relations); err != nil {
							return QuestionResult{}, err
						}
						for _, inspection := range frontier {
							if err := acceptInspection(inspection, true); err != nil {
								return QuestionResult{}, err
							}
						}
						if candidate.prefetchedFields != nil {
							observedWide = candidate
							fieldHandoff = true
							if meaningCut.descriptionRevision != nil {
								descriptionHandoff = discoveryDescriptionCandidates(meta, known)
							}
						} else {
							for col, g := range candidate.schemas {
								observedSchemas[col] = g
							}
							for _, col := range candidate.metadata.Collections {
								observedFields[col.Collection] = col
							}
						}
						observedCandidates = candidate
						prepared, body, schema, instructions = candidate, candidateBody, candidateSchema, candidateInstructions
						if scopeOnlyPrepared {
							prepared, legacyFieldHandles, fieldHandoff = nil, nil, false
						}
					}
				}
				// A complete relationship neighborhood may fit even when the combined
				// query schema does not. Admit only its inspection evidence and offer
				// ordinary scope selection; the existing final planner loads fields.
				// Never publish the oversized query metadata or raise either byte cap.
				if loadErr == nil && prepared == nil && !scopeOnlyPrepared && len(frontier) > 0 {
					withFrontier := meta
					withFrontier.pageInspections = false
					withFrontier.Inspections = append(append([]discoveryInspection(nil), meta.Inspections...), frontier...)
					candidateInspected := maps.Clone(inspected)
					for _, inspection := range frontier {
						candidateInspected[inspection.Collection] = true
					}
					candidateBody, _ := marshalDiscoveryContext(withFrontier)
					candidateSchema := discoverySchema(candidateKnown, trace.Searches, candidateInspected)
					s.finalizeDiscoverySchema(candidateSchema, candidateKnown, meaningCut.descriptionRevision != nil)
					encoded, _ := json.Marshal(candidateSchema)
					if len(candidateBody)+len(encoded)+len(discoveryInstructions) <= discoveryContextBytes && trace.ContextBytes+len(candidateBody) <= discoveryTotalBytes {
						for _, inspection := range frontier {
							if err := acceptInspection(inspection, true); err != nil {
								return QuestionResult{}, err
							}
						}
						body, schema, instructions = candidateBody, candidateSchema, discoveryInstructions
					}
				}
			}
		}
		s.finalizeDiscoverySchema(schema, known, meaningCut.descriptionRevision != nil)
		if requirements != nil && len(exactPathScope) == 0 {
			if err := requirements.stage(ctx, s, tenant, known); err != nil {
				if errors.Is(err, ErrBudget) {
					return refuse("insufficient_context", "Required-source retrieval exceeded its bounded metadata working set; narrow the unresolved concept.")
				}
				return QuestionResult{}, err
			}
			body, schema = requirements.wire(meta, known, schema)
			instructions = requirementScopeInstructions + discoveryAmbiguityInstructions + questionExclusionInstructions + discoveryRelationshipViewInstructions
			if candidate, candidateSchema := requirements.draft(body, meta, known, inspected); candidate != nil {
				s.finalizeDiscoverySchema(candidateSchema, known, meaningCut.descriptionRevision != nil)
				encoded, _ := json.Marshal(candidateSchema)
				candidateInstructions := requirementDraftInstructions
				// No extra metadata loading or larger budget. If drafting cannot
				// fit, ordinary navigation/scope selection remains available.
				candidateBody := compactRequirementDraftBody(body)
				s.recordPreparation("draft_body", time.Now(), nil, len(candidateBody))
				s.recordPreparation("draft_schema", time.Now(), nil, len(encoded))
				s.recordPreparation("draft_instructions", time.Now(), nil, len(candidateInstructions))
				if len(candidateBody)+len(encoded)+len(candidateInstructions) <= discoveryContextBytes {
					body = candidateBody
					draft, schema, instructions = candidate, candidateSchema, candidateInstructions
				}
			}
		}
		// Explicit inspections and field handoffs need the same lossless wire
		// admission as speculative query preparation. Otherwise accepting one
		// inspection can strand navigation before its edges reach the model.
		body, schema, instructions, err = compactDiscoveryDispatch(body, schema, instructions, in.FollowUp != nil)
		if err != nil {
			return QuestionResult{}, err
		}
		constrainDiscoveryTagSearch(schema, in.Question)
	dispatch:
		schemaBytes, _ := json.Marshal(schema)
		s.recordPreparation("dispatch_body", time.Now(), nil, len(body))
		s.recordPreparation("dispatch_schema", time.Now(), nil, len(schemaBytes))
		s.recordPreparation("dispatch_instructions", time.Now(), nil, len(instructions))
		if len(body)+len(instructions)+len(schemaBytes) > discoveryContextBytes || trace.ContextBytes+len(body) > discoveryTotalBytes {
			return refuse("metadata_budget", "Discovery exceeded its bounded metadata budget. Provide an explicit collection scope.")
		}
		var raw []byte
		if len(deterministicScope) > 0 {
			raw, _ = json.Marshal(discoveryEnvelope{Version: discoveryVersion, Decision: discoveryDecision{Action: "select", Collections: deterministicScope}})
			deterministicSelection = true
			deterministicScope = nil
		} else {
			if err := pinQuestionInputs(ctx, prepared, draft); err != nil {
				return QuestionResult{}, err
			}
			trace.Calls++
			trace.ContextBytes += len(body)
			raw, err = s.options.Planner.ProposeStructured(ctx, instructions, body, schema)
			if ctx.Err() != nil {
				return QuestionResult{}, ctx.Err()
			}
			var retryable interface{ RetryableModelError() bool }
			if err != nil && errors.As(err, &retryable) && retryable.RetryableModelError() && trace.Calls < discoveryCalls && trace.ContextBytes+len(body) <= discoveryTotalBytes {
				// A provider-truncated structured response contains no executable
				// proposal. Retry the identical bounded request once; do not retry
				// arbitrary transport/status/schema failures or change metadata.
				trace.Calls++
				trace.ContextBytes += len(body)
				raw, err = s.options.Planner.ProposeStructured(ctx, instructions, body, schema)
				if ctx.Err() != nil {
					return QuestionResult{}, ctx.Err()
				}
			}
		}
		if err != nil {
			return refuse("provider_unavailable", "The configured model could not complete discovery.")
		}
		if err := checkNotes(); err != nil {
			return QuestionResult{}, err
		}
		d, ok := decodeDiscovery(raw)
		if !ok {
			if requirements != nil && requirements.InvalidSelections < 1 {
				requirements.InvalidSelections++
				requirements.Feedback = "The previous response did not match the offered decision format. Return a valid query, navigation action or clarification grounded in the original question."
				continue
			}
			return refuse("invalid_proposal", "The model did not produce a supported discovery decision.")
		}
		switch d.Action {
		case "search", "resolve":
			if d.Action == "resolve" {
				if d.Collection == "" {
					return refuse("invalid_proposal", "Resolve requires an exact collection ID.")
				}
				if known[d.Collection] > 0 && requirements != nil {
					requirements.Feedback = "That exact collection is already resolved. Use the supplied approved path, select the complete scope, or ask for genuinely missing metadata."
					continue
				}
				d.Search = &schemacatalog.CollectionSearch{ExactCollection: d.Collection, Limit: 1}
			}
			if d.Search == nil || d.Search.Validate(tenant) != nil || d.Search.Limit > 20 {
				return refuse("invalid_proposal", "Invalid discovery search.")
			}
			// Tag sets are order/case independent. Canonicalize before repeated-work
			// accounting, so reordered labels cannot spend another catalog lookup.
			d.Search.Tags, _ = schemacatalog.NormalizeCollectionTags(d.Search.Tags)
			if !questionAuthorizesCollectionTags(in.Question, d.Search.Tags) {
				if invalidSearchCorrections < 1 && trace.Calls < discoveryCalls {
					invalidSearchCorrections++
					meta.Feedback = "The previous search invented collection tags not explicitly supplied in the question. Do not use tags; search one grounded text, field_text, or description_text concept instead."
					continue
				}
				return refuse("invalid_proposal", "Collection tags must be explicitly supplied as tags in the question.")
			}
			if !validDiscoverySearchShape(*d.Search) {
				if requirements != nil && requirements.InvalidSelections < 1 && trace.Calls < discoveryCalls {
					requirements.InvalidSelections++
					requirements.Feedback = "The previous collection search used unsupported comma/list syntax. Use one short literal field concept in field_text. Prefer one nonempty retrieval axis: text OR field_text OR description_text OR explicitly supplied tags; multiple axes are a deliberate AND, never a synonym list."
					continue
				}
				return refuse("invalid_proposal", "Collection discovery field_text must be one literal concept, not a list.")
			}
			if d.Search.DescriptionText != "" && meaningCut.descriptionRevision == nil {
				return refuse("invalid_proposal", "Description discovery requires a versioned meaning catalog.")
			}
			b, _ := json.Marshal(d.Search)
			if seenSearches[string(b)] {
				return refuse("metadata_budget", "Discovery repeated a search; provide an explicit collection scope.")
			}
			// Continuations must come from a returned page with identical filters.
			if d.Search.AfterCollection != "" {
				valid := false
				for _, prev := range trace.Searches {
					if prev.Page.NextCollection == d.Search.AfterCollection && prev.Request.Text == d.Search.Text && prev.Request.FieldText == d.Search.FieldText && prev.Request.DescriptionText == d.Search.DescriptionText && sameCollectionTags(prev.Request.Tags, d.Search.Tags) {
						valid = true
					}
				}
				if !valid {
					return refuse("invalid_proposal", "Unknown discovery continuation.")
				}
			}
			page, err := s.options.Collections.Collections(ctx, tenant, *d.Search)
			if err != nil {
				return QuestionResult{}, err
			}
			// A model can correctly identify a scoped-note concept while still
			// over-specifying the literal substring (for example, "editor
			// application inventory entries" for a note containing "Application
			// inventory"). CollectionSearch intentionally retains literal public
			// semantics. Recover once inside discovery by trying at most four
			// normalized concept terms against the same indexed description axis.
			// Every attempted read is retained in the trace; this nominates
			// candidates only and neither searches record values nor selects scope.
			if !descriptionPhraseRecoveryUsed && d.Search.ExactCollection == "" && d.Search.AfterCollection == "" && d.Search.Text == "" && d.Search.FieldText == "" && d.Search.DescriptionText != "" && len(page.Collections) == 0 && page.NextCollection == "" && page.Coverage == trace.Coverage && page.Freshness == "unchecked" {
				originalSearch := *d.Search
				terms := retrievalPhraseTerms([]string{d.Search.DescriptionText})
				if len(terms) > 4 {
					terms = terms[:4]
				}
				if len(terms) > 1 || len(terms) == 1 && terms[0] != strings.ToLower(d.Search.DescriptionText) {
					descriptionPhraseRecoveryUsed = true
					trace.Searches = append(trace.Searches, DiscoverySearch{Request: *d.Search, Page: page})
					seenSearches[string(b)] = true
					for _, term := range terms {
						fallback := *d.Search
						fallback.DescriptionText = term
						fallbackBytes, _ := json.Marshal(fallback)
						if seenSearches[string(fallbackBytes)] {
							continue
						}
						d.Search, b = &fallback, fallbackBytes
						page, err = s.options.Collections.Collections(ctx, tenant, fallback)
						if err != nil {
							return QuestionResult{}, err
						}
						if len(page.Collections) > 0 || page.NextCollection != "" {
							break
						}
						trace.Searches = append(trace.Searches, DiscoverySearch{Request: fallback, Page: page})
						seenSearches[string(b)] = true
					}
					if len(page.Collections) == 0 && page.NextCollection == "" {
						d.Search = &originalSearch
						b, _ = json.Marshal(originalSearch)
					}
				}
			}
			// On the first complete empty name search, spend at most one extra
			// lookup: relax a name+meaning conjunction to the SAME name alone,
			// or try a lone name in scoped meaning. Output wording/guessed prose
			// must not make an otherwise discoverable name disappear. Keep BOTH
			// searches guarded; broader candidates still need model selection and
			// full predicate/authority validation. Never change public search AND
			// semantics, exact resolution or continuation filters.
			if len(trace.Searches) == 0 && meaningCut.descriptionRevision != nil && d.Search.ExactCollection == "" && d.Search.AfterCollection == "" &&
				((d.Search.Text != "" && d.Search.FieldText == "") || (d.Search.FieldText != "" && d.Search.DescriptionText != "")) &&
				len(page.Collections) == 0 && page.NextCollection == "" && page.Coverage == trace.Coverage && page.Freshness == "unchecked" {
				trace.Searches = append(trace.Searches, DiscoverySearch{Request: *d.Search, Page: page})
				seenSearches[string(b)] = true
				fallback := *d.Search
				fieldDescriptionFallback := fallback.FieldText != ""
				if fallback.FieldText != "" {
					// A field name inferred from the question is weaker than explicit
					// scoped prose. Preserve the description axis and drop speculative
					// field/name conjunctions after a complete empty result.
					fallback.FieldText = ""
					fallback.Text = ""
				} else if fallback.DescriptionText != "" {
					fallback.DescriptionText = ""
				} else {
					fallback.DescriptionText = fallback.Text
					fallback.Text = ""
				}
				d.Search = &fallback
				b, _ = json.Marshal(d.Search)
				page, err = s.options.Collections.Collections(ctx, tenant, fallback)
				if err != nil {
					return QuestionResult{}, err
				}
				// Compose the existing bounded phrase recovery after dropping a
				// speculative field conjunction. The original AND miss and the
				// description-only miss remain visible; at most four normalized
				// terms are tried on the same indexed description axis.
				if fieldDescriptionFallback && !descriptionPhraseRecoveryUsed && len(page.Collections) == 0 && page.NextCollection == "" {
					terms := retrievalPhraseTerms([]string{fallback.DescriptionText})
					if len(terms) > 4 {
						terms = terms[:4]
					}
					if len(terms) > 1 || len(terms) == 1 && terms[0] != strings.ToLower(fallback.DescriptionText) {
						descriptionPhraseRecoveryUsed = true
						trace.Searches = append(trace.Searches, DiscoverySearch{Request: fallback, Page: page})
						seenSearches[string(b)] = true
						for _, term := range terms {
							termSearch := fallback
							termSearch.DescriptionText = term
							termBytes, _ := json.Marshal(termSearch)
							if seenSearches[string(termBytes)] {
								continue
							}
							d.Search, b = &termSearch, termBytes
							page, err = s.options.Collections.Collections(ctx, tenant, termSearch)
							if err != nil {
								return QuestionResult{}, err
							}
							if len(page.Collections) > 0 || page.NextCollection != "" {
								break
							}
							trace.Searches = append(trace.Searches, DiscoverySearch{Request: termSearch, Page: page})
							seenSearches[string(termBytes)] = true
						}
					}
				}
			}
			// Once per request, recover a literal entity-name/prose miss through
			// inferred paths. Opaque collection IDs often have useful camelCase
			// fields even when no descriptions exist. Keep the original negative
			// page for replay; this nominates candidates, never scope or joins.
			if !fieldRecoveryUsed && d.Search.ExactCollection == "" && d.Search.AfterCollection == "" && d.Search.FieldText == "" && len(page.Collections) == 0 && page.NextCollection == "" && page.Coverage == trace.Coverage && page.Freshness == "unchecked" {
				terms := retrievalPhraseTerms([]string{d.Search.Text, d.Search.DescriptionText})
				if len(terms) > 0 {
					fallback := *d.Search
					fallback.Text, fallback.DescriptionText, fallback.FieldText = "", "", terms[0]
					fallbackBytes, _ := json.Marshal(fallback)
					if !seenSearches[string(fallbackBytes)] {
						fieldRecoveryUsed = true
						if !seenSearches[string(b)] {
							trace.Searches = append(trace.Searches, DiscoverySearch{Request: *d.Search, Page: page})
							seenSearches[string(b)] = true
						}
						d.Search, b = &fallback, fallbackBytes
						page, err = s.options.Collections.Collections(ctx, tenant, fallback)
						if err != nil {
							return QuestionResult{}, err
						}
					}
				}
			}
			if len(page.Collections) > d.Search.Limit || page.Coverage != trace.Coverage || page.Freshness != "unchecked" {
				return QuestionResult{}, ErrConflict
			}
			last := d.Search.AfterCollection
			for _, entry := range page.Collections {
				if d.Search.ExactCollection != "" && entry.Collection != d.Search.ExactCollection {
					return QuestionResult{}, ErrConflict
				}
				if (jsonprofile.Collection{TenantID: tenant, CollectionID: entry.Collection}).Validate() != nil || entry.Generation < 1 || entry.Collection <= last {
					return QuestionResult{}, ErrConflict
				}
				if old, ok := known[entry.Collection]; ok && old != entry.Generation {
					return QuestionResult{}, ErrConflict
				}
				known[entry.Collection] = entry.Generation
				last = entry.Collection
			}
			if page.NextCollection != "" && (d.Search.ExactCollection != "" || len(page.Collections) != d.Search.Limit || page.NextCollection != last) {
				return QuestionResult{}, ErrConflict
			}
			seenSearches[string(b)] = true
			trace.Searches = append(trace.Searches, DiscoverySearch{Request: *d.Search, Page: page})
			meta.Searches = trace.Searches
			if requirements != nil {
				focus := []string{}
				for _, entry := range page.Collections {
					focus = append(focus, entry.Collection)
				}
				requirements.focus(focus...)
			}
			// Fuse a unique complete search page with its bounded neighborhood.
			// This discovers metadata, never selects scope or authorizes a join.
			if turn+1 < discoveryCalls && d.Search.AfterCollection == "" && len(page.Collections) == 1 && page.NextCollection == "" {
				if err := prefetchRoot(page.Collections[0].Collection); err != nil {
					return QuestionResult{}, err
				}
				// Optional work that fails or cannot fit does not contaminate
				// provenance/IDs. The ordinary explicit-inspect path remains.
			}
			if turn+1 < discoveryCalls && d.Search.DescriptionText != "" && d.Search.AfterCollection == "" && page.NextCollection == "" && len(page.Collections) > 1 {
				staged := s.prefetchDiscoveryMatches(ctx, tenant, page, known, inspected, len(meta.Inspections))
				candidate := meta
				candidate.pageInspections = false
				candidate.Inspections = append(append([]discoveryInspection(nil), meta.Inspections...), staged...)
				candidateKnown, candidateInspected := maps.Clone(known), maps.Clone(inspected)
				for _, inspection := range staged {
					candidateInspected[inspection.Collection] = true
					for _, entry := range inspection.RelatedCollections {
						candidateKnown[entry.Collection] = entry.Generation
					}
				}
				candidateBody, candidateSchema, candidateInstructions := s.discoveryFieldHandoff(candidate, candidateKnown, candidateInspected, meaningCut.descriptionRevision != nil)
				s.finalizeDiscoverySchema(candidateSchema, candidateKnown, meaningCut.descriptionRevision != nil)
				encoded, _ := json.Marshal(candidateSchema)
				if len(candidateBody)+len(encoded)+len(candidateInstructions) <= discoveryContextBytes && trace.ContextBytes+len(candidateBody) <= discoveryTotalBytes {
					for _, inspection := range staged {
						if err := acceptInspection(inspection, true); err != nil {
							return QuestionResult{}, err
						}
					}
				}
			}
			// No candidate means there is nothing the exact planner can resolve.
			// Bound unproductive initial retrieval without another model call;
			// this is lack of scope evidence, never proof that no records exist.
			if len(known) == 0 {
				emptySearches++
				if emptySearches >= discoveryEmptySearches {
					return refuse("insufficient_context", "No collection scope was established within the empty-search budget. Provide a collection or a distinguishing field; this does not establish that matching records are absent.")
				}
			}
		case "find_path":
			key := d.From + "\x00" + d.To
			if seenPaths[key] && requirements != nil {
				requirements.Feedback = "That approved endpoint path is already supplied. Select the complete scope or ask for a different missing path."
				continue
			}
			if s.options.Meaning == nil || d.From == d.To || seenPaths[key] || known[d.From] < 1 || known[d.To] < 1 {
				return refuse("invalid_proposal", "Relationship path search requires two distinct discovered endpoint collections.")
			}
			seenPaths[key] = true
			result, err := schemacatalog.FindApprovedRelationPaths(ctx, tenant, d.From, d.To, s.questionPolicy().MaxCollections, s.options.Meaning.Relations)
			if err != nil {
				return QuestionResult{}, err
			}
			if !result.Exhaustive {
				return refuse("insufficient_context", "Approved relationship path retrieval exceeded its bounded edge budget. Provide an explicit collection path.")
			}
			if len(result.Paths) == 0 {
				if hint, ok := s.options.Meaning.(interface {
					FindAutomaticRelationshipHint(context.Context, string, string, string) (schemacatalog.AutomaticRelationshipRecord, bool, error)
				}); ok {
					record, found, hintErr := hint.FindAutomaticRelationshipHint(ctx, tenant, d.From, d.To)
					if hintErr != nil {
						return QuestionResult{}, hintErr
					}
					if found && record.Evidence.Kind == schemacatalog.AutomaticHeuristic {
						ensureDiscoveryCandidate(trace, d.From, known[d.From])
						ensureDiscoveryCandidate(trace, d.To, known[d.To])
						return refuse("ambiguous_request", "A possible name or category association exists but is unproven. Choose an explicit collection; this mapping is not executable.")
					}
				}
				return refuse("insufficient_context", "No usable relationship path was found between the selected collections.")
			}
			wirePaths, pathRelations := questionRelationPaths(result.Paths)
			for _, path := range result.Paths {
				for _, collection := range path.Collections {
					if known[collection] > 0 {
						continue
					}
					search := schemacatalog.CollectionSearch{ExactCollection: collection, Limit: 1}
					page, err := s.options.Collections.Collections(ctx, tenant, search)
					if err != nil {
						return QuestionResult{}, err
					}
					if page.Coverage != trace.Coverage || page.Freshness != "unchecked" || page.NextCollection != "" || len(page.Collections) != 1 || page.Collections[0].Collection != collection || page.Collections[0].Generation < 1 {
						return QuestionResult{}, ErrConflict
					}
					known[collection] = page.Collections[0].Generation
					trace.RelatedCollections = append(trace.RelatedCollections, page.Collections[0])
					trace.Searches = append(trace.Searches, DiscoverySearch{Request: search, Page: page})
					meta.Searches = trace.Searches
					wire, _ := json.Marshal(search)
					seenSearches[string(wire)] = true
				}
			}
			if err := acceptMeaning(nil, pathRelations); err != nil {
				return QuestionResult{}, err
			}
			for _, relation := range pathRelations {
				found := false
				for _, existing := range meta.PathRelations {
					if existing.ID == relation.ID && existing.Revision == relation.Revision {
						found = true
						break
					}
				}
				if !found {
					meta.PathRelations = append(meta.PathRelations, relation)
				}
			}
			meta.RelationshipPaths = append(meta.RelationshipPaths, wirePaths...)
			trace.RelationshipPaths = append(trace.RelationshipPaths, wirePaths...)
		case "inspect":
			if _, ok := known[d.Collection]; !ok || inspected[d.Collection] {
				return refuse("invalid_proposal", "Inspect only a discovered, not-yet-inspected collection.")
			}
			inspection, err := s.readDiscoveryInspection(ctx, tenant, d.Collection, known)
			if err != nil {
				return QuestionResult{}, err
			}
			if err := acceptInspection(inspection, false); err != nil {
				return QuestionResult{}, err
			}
		case "inspection_page":
			// Only tokens advertised in THIS input may restore retained evidence.
			// The ordinary before/after-model guards still replay every inspection,
			// including those outside the current view. No new catalog authority.
			var sent struct {
				Pages []discoveryInspectionPage `json:"inspection_pages"`
			}
			_ = json.Unmarshal(body, &sent)
			found := false
			for _, page := range sent.Pages {
				found = found || page.Page == d.Page
			}
			if !found || d.Page == "" {
				return refuse("invalid_proposal", "Select an inspection page advertised in the current input.")
			}
			meta.inspectionPage = d.Page
		case "abstained":
			if !utf8.ValidString(d.Clarification) || len(d.Clarification) > 512 || strings.ContainsRune(d.Clarification, 0) {
				return refuse("invalid_proposal", "Invalid discovery clarification.")
			}
			if d.Reason != "ambiguous_request" && d.Reason != "insufficient_context" && d.Reason != "unsupported_request" {
				return refuse("invalid_proposal", "Invalid discovery refusal.")
			}
			return refuse(d.Reason, d.Clarification)
		case "select", "select_fields", "select_descriptions", "query", "aggregate":
			if deterministicSelection {
				in.requireGrounding = true
			}
			if d.Action == "select_descriptions" && (!fieldHandoff || meaningCut.descriptionRevision == nil || len(d.DescriptionSearches) < 1 || len(d.DescriptionSearches) > 4) {
				return refuse("invalid_proposal", "Bounded description handoff was not offered or is invalid.")
			}
			if d.Action == "select_descriptions" {
				for _, q := range d.DescriptionSearches {
					eligible := false
					for _, col := range descriptionHandoff {
						eligible = eligible || col == q.Collection
					}
					if !eligible {
						return refuse("invalid_proposal", "Description search was not offered for that collection.")
					}
				}
			}
			if d.Action == "select_fields" && (!fieldHandoff || len(d.FieldSearches) < 1 || len(d.FieldSearches) > 4) {
				return refuse("invalid_proposal", "Bounded field handoff was not offered or is invalid.")
			}
			executionDecision := d.Action == "query" || d.Action == "aggregate"
			if executionDecision && prepared == nil && draft == nil {
				return refuse("invalid_proposal", "Query metadata was not offered in this decision.")
			}
			if len(d.Collections) < 1 || len(d.Collections) > s.questionPolicy().MaxCollections {
				return refuse("invalid_proposal", "Selection exceeds the configured collection budget.")
			}
			if indistinguishableFieldScope(meta, observedCandidates, d.Collections) || requirements != nil && requirements.ambiguousSelection(meta, d.Collections) {
				return refuse("ambiguous_request", "Multiple collections have the same relevant field structure without distinguishing scope evidence. Which collection should be queried?")
			}
			selected := map[string]bool{}
			for _, col := range d.Collections {
				generation, ok := known[col]
				if !ok {
					var err error
					generation, ok, err = resolveInspectedNeighbor(col)
					if err != nil {
						return QuestionResult{}, err
					}
					if !ok {
						return refuse("invalid_proposal", "Select discovered collections only.")
					}
				}
				if selected[col] {
					return refuse("invalid_proposal", "Select each discovered collection once.")
				}
				selected[col] = true
				g, err := s.readyQuestionSchema(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: col}, nil)
				if err != nil {
					return QuestionResult{}, err
				}
				if g.State != "ready" || !g.Complete {
					return QuestionResult{}, ErrNotReady
				}
				if g.Generation > generation {
					if err := checkNotes(); err != nil {
						return QuestionResult{}, err
					}
					generation = known[col]
				}
				if g.Generation != generation {
					return QuestionResult{}, ErrConflict
				}
				in.Scope = append(in.Scope, QuestionScope{Collection: col, After: followUpAfter(in.FollowUp, col, nil)})
			}
			if err := checkNotes(); err != nil {
				return QuestionResult{}, err
			}
			trace.SelectedScope = in.Scope
			// Preserve selection evidence through every handoff model call and
			// execution. The ordinary planner may rebind compatible field/data cuts.
			bound := *s
			var guardErr error
			bound.options.Planner = discoveryGuardPlanner{ModelProvider: s.options.Planner, check: func() error {
				guardErr = checkNotes()
				return guardErr
			}}
			bound.executor = discoveryGuardExecutor{Executor: s.executor, check: checkNotes}
			if d.Action == "select_fields" {
				for _, q := range d.FieldSearches {
					if q.DescriptionID == "" {
						continue
					}
					knownDescription := false
					for _, inspection := range meta.Inspections {
						if describedQuestionField(QuestionContext{Descriptions: inspection.Descriptions}, q) != nil {
							knownDescription = true
						}
					}
					if !knownDescription {
						return refuse("invalid_proposal", "Select only inspected field descriptions.")
					}
				}
			}
			var out QuestionResult
			if executionDecision {
				if draft != nil {
					var expandErr error
					if d.Action == "query" {
						d.Plan, expandErr = draft.expand(d.Plan, d.Collections)
					} else {
						d.Plans, expandErr = draft.expandAggregate(d.Plans, d.Collections)
					}
					s.recordPreparation("draft_expand", time.Now(), expandErr, 0)
					if expandErr != nil {
						if requirements != nil && requirements.InvalidPlans < maxRequirementPlanCorrections && trace.Calls < discoveryCalls {
							// Expansion rejects invented fields/edges and malformed graph
							// shapes before hydration or execution. Give the model the same
							// one bounded correction available to a later binder rejection;
							// never guess which competing relationship the user intended.
							requirements.InvalidPlans++
							correctionScope := d.Collections
							if missing := draft.missingExplicitCollections(d.Collections); len(missing) > 0 {
								requirements.Feedback = "The previous query proposal omitted collection roles explicitly named in the original question: " + strings.Join(missing, ", ") + ". Keep every named collection in collections and connect them with one acyclic relationship tree; do not replace an explicitly named intermediate population with a shortcut that omits it."
								// The rejected scope is itself incomplete. Preserve the wider path
								// evidence instead of narrowing correction around that bad scope.
								correctionScope = nil
							} else if d.Action == "query" {
								requirements.Feedback = requirementDraftCorrection(d.Plan, d.Collections)
							} else {
								requirements.Feedback = "The previous additive aggregate was rejected before execution. Use combine sum_counts and emit one complete count plan per selected source. Every selected collection must occur in a plan; outputs must be distinct; predicates must preserve the same requested operators and literal values."
							}
							correctedBody, marshalErr := requirementCorrectionBody(body, correctionScope, requirements.Feedback)
							if marshalErr != nil {
								return QuestionResult{}, ErrInvalid
							}
							correction = &correctionDispatch{
								prepared: prepared, draft: draft, body: correctedBody, schema: schema, instructions: instructions,
								scopeOnlyPrepared: scopeOnlyPrepared, legacyFieldHandles: legacyFieldHandles,
								fieldHandoff: fieldHandoff, descriptionHandoff: descriptionHandoff,
							}
							in.Scope = nil
							trace.SelectedScope = nil
							continue
						}
						return refuse("invalid_proposal", "The query draft references a field or relationship not offered for its selected side.")
					}
					if d.Action == "query" {
						prepared, err = draft.hydrate(ctx, &bound, tenant, in, d.Plan)
					} else {
						prepared, err = draft.hydrateAggregate(ctx, &bound, tenant, in, d.Plans)
					}
					if errors.Is(err, errQuestionWideSchema) || errors.Is(err, errQuestionMetadataBudget) {
						// The chosen sources need further field/meaning navigation.
						// Do not execute against an incomplete authority view.
						out, err = bound.answerWithBudget(ctx, tenant, in, allowExamples, discoveryCalls+1-trace.Calls)
					} else if err != nil {
						return QuestionResult{}, err
					}
					if err != nil {
						return QuestionResult{}, err
					}
				}
				if prepared != nil {
					if len(legacyFieldHandles) > 0 {
						if d.Action == "query" {
							expanded, err := expandQuestionHandles(d.Plan, legacyFieldHandles)
							if err != nil {
								return refuse("invalid_proposal", "Invalid field-handle plan.")
							}
							d.Plan = expanded
						} else {
							for i := range d.Plans {
								expanded, err := expandQuestionHandles(d.Plans[i], legacyFieldHandles)
								if err != nil {
									return refuse("invalid_proposal", "Invalid field-handle aggregate plan.")
								}
								d.Plans[i] = expanded
							}
						}
					}
					if !descriptionSearchesComplete(prepared) {
						return refuse("insufficient_context", "Description retrieval is incomplete; continue metadata navigation.")
					}
					if selectedScopeAuthorizesExamples(tenant, prepared, in.Scope, allowExamples) {
						// Discovery metadata is intentionally value-free. When the host
						// explicitly authorizes model examples for a selected field, do
						// not execute a combined plan that never saw that evidence. One
						// final scope-bound planning call reloads only the authorized
						// facts through the ordinary guarded path.
						out, err = bound.answerWithBudget(ctx, tenant, in, allowExamples, discoveryCalls+1-trace.Calls)
					} else {
						// Restrict ALL binding maps, not just the advertised scope. The
						// model cannot smuggle in a loaded but unselected collection.
						subset := prepared.selectScope(in.Scope)
						decision := map[string]any{"status": "query", "plan": d.Plan}
						if d.Action == "aggregate" {
							decision = map[string]any{"status": "aggregate", "combine": d.Combine, "plans": d.Plans}
						}
						envelope, _ := json.Marshal(map[string]any{"version": QuestionVersion, "decision": decision})
						out, err = bound.executeQuestionProposal(ctx, tenant, in, subset, envelope, 0, 0)
						out.FieldNavigation = prepared.prefetchedFields
						out.DescriptionNavigation = prepared.metadata.DescriptionNavigation
						trace.CombinedPlanning = true
					}
				}
			} else if deterministicSelection {
				out, err = bound.answerWithInvalidProposalCorrection(ctx, tenant, in, allowExamples, discoveryCalls+1-trace.Calls)
			} else if d.Action == "select_fields" {
				out, err = bound.answerFields(ctx, tenant, in, allowExamples, discoveryCalls+1-trace.Calls, d.FieldSearches...)
			} else if d.Action == "select_descriptions" {
				out, err = bound.answerMetadata(ctx, tenant, in, allowExamples, discoveryCalls+1-trace.Calls, nil, d.DescriptionSearches)
			} else {
				out, err = bound.answerWithBudget(ctx, tenant, in, allowExamples, discoveryCalls+1-trace.Calls)
			}
			// Provider adapters normally turn transport errors into abstention;
			// selection-evidence failures must retain their conflict/error contract.
			if guardErr != nil {
				out.Discovery = trace
				out.Attempts += trace.Calls
				out.ContextBytes += trace.ContextBytes
				return out, guardErr
			}
			if err != nil {
				out.Discovery = trace
				out.Attempts += trace.Calls
				out.ContextBytes += trace.ContextBytes
				return out, err
			}
			canCorrectPlan := requirements != nil && requirements.InvalidPlans < maxRequirementPlanCorrections || requirements == nil && invalidPlanCorrections < 1
			if executionDecision && canCorrectPlan && trace.Calls < discoveryCalls &&
				out.Status == "abstained" && (out.Reason == "invalid_proposal" || out.Reason == "unsupported_request") &&
				len(out.ExecutedQueries) == 0 && out.Result == nil {
				// The model selected a grounded scope but produced a plan that the
				// deterministic binder/executor cannot support. Give it one bounded
				// correction with the same metadata and original question. This is
				// not a data-dependent retry and never repairs or executes the plan
				// in Go by guessing the user's intent.
				feedback := "The previous query proposal was rejected as " + out.Reason + ". Re-read the original question and return one corrected plan. Do not invent predicates, grouping, aggregation or alternatives; emit every and only restriction explicitly requested. Use records for which/what/list requests unless the question explicitly asks for an aggregate."
				if requirements != nil {
					requirements.InvalidPlans++
					requirements.Feedback = feedback
				} else {
					invalidPlanCorrections++
				}
				correctedBody, marshalErr := requirementCorrectionBody(body, d.Collections, feedback)
				if marshalErr != nil {
					return QuestionResult{}, ErrInvalid
				}
				correction = &correctionDispatch{
					prepared: prepared, draft: draft, body: correctedBody, schema: schema, instructions: instructions,
					scopeOnlyPrepared: scopeOnlyPrepared, legacyFieldHandles: legacyFieldHandles,
					fieldHandoff: fieldHandoff, descriptionHandoff: descriptionHandoff,
				}
				in.Scope = nil
				trace.SelectedScope = nil
				continue
			}
			if err := checkNotes(); err != nil {
				return QuestionResult{}, err
			}
			if requirements != nil && !requirements.HandoffRecovered && out.Status == "abstained" &&
				out.Reason == "insufficient_context" && len(out.ExecutedQueries) == 0 && out.Result == nil {
				// A scoped planner may discover that a supplied requirement was
				// grounded incompletely. Return that unresolved need to navigation,
				// once, rather than silently dropping it or trapping the planner.
				// All calls/bytes still consume the original request budget.
				requirements.HandoffRecovered = true
				requirements.Feedback = "The exact planner could not ground this scope: " + out.Clarification + ". Retrieve the missing entity/hop/field meaning, preserving every requirement; do not repeat an unchanged scope."
				trace.Calls += out.Attempts
				trace.ContextBytes += out.ContextBytes
				in.Scope = nil
				trace.SelectedScope = nil
				continue
			}
			out.Discovery = trace
			out.Attempts += trace.Calls
			out.ContextBytes += trace.ContextBytes
			return out, nil
		}
	}
	return refuse("metadata_budget", "Discovery exhausted its model-call budget. Provide an explicit collection scope.")
}

func selectedScopeAuthorizesExamples(tenant string, prepared *preparedQuestion, scopes []QuestionScope, allow func(jsonprofile.Collection, string) bool) bool {
	if prepared == nil || allow == nil {
		return false
	}
	selected := make(map[string]bool, len(scopes))
	for _, scope := range scopes {
		selected[scope.Collection] = true
	}
	for _, collection := range prepared.metadata.Collections {
		if !selected[collection.Collection] {
			continue
		}
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: collection.Collection}
		for _, field := range collection.Fields {
			if allow(c, field.ID) {
				return true
			}
		}
	}
	return false
}

func discoveryRelationDrift(observed QuestionRelation, current schemacatalog.DeclaredRelation, err error) error {
	if err != nil {
		if observed.Origin == schemacatalog.AutomaticInferredState && (errors.Is(err, ErrMissing) || errors.Is(err, schemacatalog.ErrNotFound)) {
			return errQuestionSchemaChanged
		}
		return err
	}
	if schemacatalog.ExecutableRelationState(current.State) && current.Revision == observed.Revision {
		return nil
	}
	if compatibleInferredRelation(observed, current) {
		return nil
	}
	if observed.Origin == schemacatalog.AutomaticInferredState {
		return errQuestionSchemaChanged
	}
	return ErrConflict
}

type discoveryCatalog struct {
	Catalog
	generations map[string]int64
}

func (c discoveryCatalog) Schema(ctx context.Context, collection jsonprofile.Collection, after []After) (Schema, error) {
	g, err := publishedQuestionSchema(ctx, c.Catalog, collection, after)
	if err == nil && g.Generation != c.generations[collection.CollectionID] {
		if g.Generation > c.generations[collection.CollectionID] {
			return Schema{}, errQuestionPublicationRace
		}
		return Schema{}, ErrConflict
	}
	return g, err
}

func (c discoveryCatalog) PublishedSchema(ctx context.Context, collection jsonprofile.Collection) (Schema, error) {
	return c.Schema(ctx, collection, nil)
}
