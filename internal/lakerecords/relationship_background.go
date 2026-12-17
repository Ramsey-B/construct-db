package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const (
	relationshipCandidateKind       = "relationship_candidates"
	relationshipSignalCandidateKind = "relationship_candidates_signal"
	relationshipPolicyBackfillKind  = "relationship_policy_backfill"
	relationshipValidateKind        = "relationship_validate"
	relationshipStrengthenKind      = "relationship_strengthen"
	relationshipCompoundKind        = "relationship_compound"
	relationshipPolicyV1            = "automatic_relationships_v1"
	// Exact validation is a bounded downstream dependency of nomination. It must
	// not build a virtual-service lead after validating the first few edges and
	// then leave a later useful edge behind a catalog-sized seed/enrichment queue.
	// This changes scheduler share, not evidence, policy, or execution authority.
	relationshipValidationServiceWeight = 16
	// Strengthening is deliberately behind first-use nomination. It has enough
	// share to make progress, but cannot turn exact verification into an ingest or
	// initial relationship-availability prerequisite.
	relationshipStrengtheningServiceWeight = 4
	// Relationships already bounds one lookup to 128 posting probes, 1,024
	// hits, and 64 hydrated fields. Retain enough of that ranked set here that
	// copied namespaces cannot crowd a useful edge out of automatic validation.
	relationshipNominationLimit        = 32
	relationshipCandidateFieldsPerStep = 3
	// Full postings recover high-containment relationships that independent KMV
	// signatures can miss when one domain is much larger than the other. Keep
	// the point-probe set bounded to the same evidence capacity as schema-time
	// discovery. The sample is deterministic, sampled coverage remains explicit,
	// and every hit still requires full-population exact validation.
	relationshipPostingProbeValues = jsonprofile.DiscoveryCapacity
	// A value shared by more than half of the 29-collection qualification corpus
	// is a catalog-wide token, not a useful pair nomination. This fanout gate is
	// per value, so high-cardinality IDs shared by a few differently named fields
	// remain eligible while common extension/status strings cannot create a
	// quadratic candidate and validation queue.
	relationshipPostingMaxFieldsPerValue = 16
)

func (a *CollectionAPI) relationshipPolicyRevision() string {
	if a.inferredPolicy != nil {
		raw, _ := json.Marshal(struct {
			Inferred     *schemacatalog.InferredPolicy
			Scopes       []schemacatalog.IdentityScope
			SourcePolicy string
			Compound     *schemacatalog.CompoundRefinementPolicy
		}{a.inferredPolicy, a.automaticScopes, schemacatalog.RelationshipSourceContextVersion, a.compoundPolicy})
		return fmt.Sprintf("automatic-relationships-v3:%x", sha256.Sum256(raw))
	}
	return relationshipPolicyV1
}

type relationshipCandidateHandler struct {
	api   *CollectionAPI
	queue backgroundwork.Queue
	kind  string
}

type relationshipPolicyBackfillHandler struct {
	api   *CollectionAPI
	queue backgroundwork.Queue
}

type relationshipValidationHandler struct {
	api   *CollectionAPI
	store schemacatalog.AutomaticRelationshipStore
	queue backgroundwork.Queue
}

type relationshipStrengtheningHandler struct {
	api   *CollectionAPI
	store schemacatalog.AutomaticRelationshipStore
}

type relationshipCompoundHandler struct {
	api   *CollectionAPI
	store schemacatalog.AutomaticRelationshipStore
}

func pendingAutomaticRelationships(ctx context.Context, store schemacatalog.AutomaticRelationshipStore, tenant string, ids []string) ([]schemacatalog.AutomaticRelationshipRecord, error) {
	if pending, ok := store.(schemacatalog.AutomaticRelationshipCandidateReader); ok {
		return pending.GetAutomaticRelationshipCandidates(ctx, tenant, ids)
	}
	return store.GetAutomaticRelationships(ctx, tenant, ids)
}

// AutomaticRelationshipHandlers returns the bounded metadata nomination and
// exact lake-validation stages. Ingestion only commits one coalesced seed job.
func AutomaticRelationshipHandlers(api *CollectionAPI, queue backgroundwork.Queue) ([]backgroundwork.Handler, error) {
	if api == nil || queue == nil {
		return nil, errors.New("automatic relationship background dependencies unavailable")
	}
	store, ok := api.repo.(schemacatalog.AutomaticRelationshipStore)
	if !ok {
		return nil, errors.New("automatic relationship store unavailable")
	}
	return []backgroundwork.Handler{
		relationshipPolicyBackfillHandler{api: api, queue: queue},
		relationshipCandidateHandler{api: api, queue: queue, kind: relationshipCandidateKind},
		relationshipCandidateHandler{api: api, queue: queue, kind: relationshipSignalCandidateKind},
		relationshipContextHandler{api: api},
		relationshipValidationHandler{api: api, store: store, queue: queue},
		relationshipStrengtheningHandler{api: api, store: store},
		relationshipCompoundHandler{api: api, store: store},
		semanticEnrichmentHandler{api: api},
		semanticRelationshipHandler{api: api},
		semanticRelationshipHandler{api: api, kind: semanticRelationshipGuidedKind},
	}, nil
}

// AutomationHandlers is the relationship autopilot plus optional planner-backed
// enrichment. A nil planner completes enrichment jobs without model work.
func AutomationHandlers(api *CollectionAPI, queue backgroundwork.Queue, planner collectionapi.ModelProvider) ([]backgroundwork.Handler, error) {
	handlers, err := AutomaticRelationshipHandlers(api, queue)
	if err != nil {
		return nil, err
	}
	for index, handler := range handlers {
		switch handler.Kind() {
		case semanticEnrichmentKind:
			handlers[index] = semanticEnrichmentHandler{api: api, planner: planner}
		case semanticRelationshipKind:
			handlers[index] = semanticRelationshipHandler{api: api, planner: planner}
		case semanticRelationshipGuidedKind:
			handlers[index] = semanticRelationshipHandler{api: api, planner: planner, kind: semanticRelationshipGuidedKind}
		}
	}
	return handlers, nil
}

// BackgroundAutomationHandlers gives one automation lane its own protected
// reader and serial query engine. Discovery therefore cannot queue behind the
// foreground question engine, while adding lanes adds bounded engine capacity.
// The returned close function must run only after its Runner has stopped.
func (a *CollectionAPI) BackgroundAutomationHandlers(queue backgroundwork.Queue, planner collectionapi.ModelProvider) ([]backgroundwork.Handler, func() error, error) {
	if a == nil {
		return nil, nil, errors.New("automatic relationship background API unavailable")
	}
	reader, err := a.newBackgroundReader()
	if err != nil {
		return nil, nil, err
	}
	copy := *a
	copy.reader = reader
	handlers, err := AutomationHandlers(&copy, queue, planner)
	if err != nil {
		_ = reader.Close()
		return nil, nil, err
	}
	return handlers, reader.Close, nil
}

func (h relationshipCandidateHandler) Kind() string {
	if h.kind != "" {
		return h.kind
	}
	return relationshipCandidateKind
}
func (relationshipPolicyBackfillHandler) Kind() string    { return relationshipPolicyBackfillKind }
func (relationshipPolicyBackfillHandler) Version() uint32 { return 1 }
func (relationshipCandidateHandler) Version() uint32      { return 1 }
func (relationshipValidationHandler) Kind() string        { return relationshipValidateKind }
func (relationshipValidationHandler) Version() uint32     { return 1 }
func (relationshipStrengtheningHandler) Kind() string     { return relationshipStrengthenKind }
func (relationshipStrengtheningHandler) Version() uint32  { return 1 }
func (relationshipCompoundHandler) Kind() string          { return relationshipCompoundKind }
func (relationshipCompoundHandler) Version() uint32       { return 1 }

func claimInput(c backgroundwork.Claim, name string) string {
	for _, in := range c.Spec.Inputs {
		if in.Name == name {
			return in.Value
		}
	}
	return ""
}

func relationshipInputRevision(c schemacatalog.RelationshipCandidate) string {
	return fmt.Sprintf("%s:%d|%s:%d", c.Left.Source, c.Left.Generation, c.Right.Source, c.Right.Generation)
}

func compoundParentRevision(r schemacatalog.AutomaticRelationshipRecord) string {
	return fmt.Sprintf("%d:%s", r.Revision, r.InputRevision)
}

func strengtheningDecisionRevision(r schemacatalog.AutomaticRelationshipRecord) string {
	return fmt.Sprintf("%d:%s", r.Revision, r.InputRevision)
}

func needsExactStrengthening(r schemacatalog.AutomaticRelationshipRecord) bool {
	return r.State == schemacatalog.AutomaticInferredState && r.Evidence.Inference != nil &&
		r.Evidence.Inference.Version == schemacatalog.SketchInferredRelationshipVersion && r.Evidence.Strengthening == nil
}

func relationshipStrengtheningSpec(r schemacatalog.AutomaticRelationshipRecord, tenant string) backgroundwork.JobSpec {
	return backgroundwork.JobSpec{
		Tenant: tenant, Kind: relationshipStrengthenKind, HandlerVersion: 1,
		SchedulingGroup: r.Evidence.Definition.Left.Collection,
		ServiceWeight:   relationshipStrengtheningServiceWeight,
		Target:          r.ID,
		PolicyRevision:  schemacatalog.ExactRelationshipStrengtheningVersion + ":" + r.Evidence.Inference.PolicyDigest,
		Inputs:          []backgroundwork.Revision{{Name: "decision", Value: strengtheningDecisionRevision(r)}},
		Required:        backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 32, OutputBytes: 128 << 10},
	}
}

func (h relationshipValidationHandler) enqueueCompound(ctx context.Context, tenant string, r schemacatalog.AutomaticRelationshipRecord) error {
	if h.api.compoundPolicy == nil || r.State != schemacatalog.AutomaticInferredState || r.Evidence.Kind != schemacatalog.AutomaticDirect || r.Evidence.Definition.KeyMode != "" || len(r.Evidence.Definition.Pairs) != 1 || r.Evidence.Measurement == nil || !r.Evidence.Exact.Valid() || r.Evidence.Exact.Algorithm != "exact_grouped_keys_v1" || (r.Evidence.Exact.MaxMatchesPerLeft <= 1 && r.Evidence.Exact.MaxMatchesPerRight <= 1) {
		return nil
	}
	pair := r.Evidence.Definition.Pairs[0]
	if pair.LeftTransform != nil || pair.RightTransform != nil {
		return nil
	}
	spec := backgroundwork.JobSpec{
		Tenant: tenant, Kind: relationshipCompoundKind, HandlerVersion: 1,
		SchedulingGroup: r.Evidence.Definition.Left.Collection,
		ServiceWeight:   2,
		Target:          r.ID, PolicyRevision: h.api.compoundPolicy.Version + ":" + h.api.compoundPolicy.Digest(),
		Inputs:   []backgroundwork.Revision{{Name: "parent", Value: compoundParentRevision(r)}},
		Required: backgroundwork.Budget{WallTime: 20 * time.Second, MetadataReads: 64, OutputBytes: 256 << 10},
	}
	_, err := h.queue.Enqueue(ctx, spec, 0, time.Now())
	return err
}

// ScheduleAutomaticRelationship is a trusted host port for future semantic
// explorers. It stores an unprivileged candidate and schedules the same exact
// validation path used by structural discovery; it never approves model output.
func (a *CollectionAPI) ScheduleAutomaticRelationship(ctx context.Context, tenant, inputRevision string, evidence schemacatalog.AutomaticRelationshipEvidence) (schemacatalog.AutomaticRelationshipRecord, error) {
	return a.scheduleAutomaticRelationship(ctx, tenant, inputRevision, evidence, 2)
}

func (a *CollectionAPI) scheduleAutomaticRelationship(ctx context.Context, tenant, inputRevision string, evidence schemacatalog.AutomaticRelationshipEvidence, priority int) (schemacatalog.AutomaticRelationshipRecord, error) {
	store, ok := a.repo.(schemacatalog.AutomaticRelationshipStore)
	queue, queueOK := a.repo.(backgroundwork.Queue)
	if !ok || !queueOK || inputRevision == "" {
		return schemacatalog.AutomaticRelationshipRecord{}, collectionapi.ErrUnsupported
	}
	evidence.Exact = schemacatalog.ExactRelationshipEvidence{}
	evidence.Measurement = nil
	evidence.Features = nil
	evidence.Inference = nil
	evidence.Strengthening = nil
	evidence.Probe = nil
	evidence.Current = false
	evidence.OperatorInputsBound = false
	if a.inferredPolicy != nil {
		inputRevision += "|policy:" + a.relationshipPolicyRevision()
	}
	id, err := schemacatalog.AutomaticRelationshipID(tenant, evidence)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, apiError(err)
	}
	record, _, err := store.UpsertAutomaticCandidate(ctx, tenant, schemacatalog.AutomaticRelationshipRecord{
		ID: id, State: "candidate", InputRevision: inputRevision, Evidence: evidence,
	})
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, apiError(err)
	}
	// The store returns a decision only when these exact source/policy inputs
	// already have one. Changed inputs reset it to candidate. Do not persist a
	// duplicate validation job for finished work; still enqueue every candidate,
	// including unchanged ones, to repair a failed enqueue after candidate save.
	if record.State != "candidate" {
		return record, nil
	}
	schedulingGroup := record.Evidence.Definition.Left.Collection
	if priority >= 32 {
		// A caller-grounded semantic proposal should not inherit an older
		// speculative validation group's backlog when the same durable job is
		// promoted. SchedulingGroup is explicitly not job identity or authority;
		// exact validation and every publication fence remain unchanged.
		schedulingGroup = "guided:" + schedulingGroup
	}
	spec := backgroundwork.JobSpec{
		Tenant: tenant, Kind: relationshipValidateKind, HandlerVersion: 1,
		SchedulingGroup: schedulingGroup,
		ServiceWeight:   relationshipValidationServiceWeight,
		Target:          record.ID, PolicyRevision: a.relationshipPolicyRevision(),
		Inputs:   []backgroundwork.Revision{{Name: "candidate", Value: record.InputRevision}},
		Required: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 32, OutputBytes: 64 << 10},
	}
	if _, err = queue.Enqueue(ctx, spec, priority, time.Now()); err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, err
	}
	return record, nil
}

func commonRelationshipType(left, right map[string]int64) string {
	for _, typ := range []string{"string", "integer", "number", "boolean"} {
		if left[typ] > 0 && right[typ] > 0 {
			return typ
		}
	}
	return ""
}

func automaticCandidate(tenant string, c schemacatalog.RelationshipCandidate) (schemacatalog.AutomaticRelationshipRecord, error) {
	if c.Left.Collection > c.Right.Collection || (c.Left.Collection == c.Right.Collection && c.Left.FieldID > c.Right.FieldID) {
		c = schemacatalog.ReverseRelationshipCandidate(c)
	}
	typ := commonRelationshipType(c.Left.Types, c.Right.Types)
	if typ == "number" {
		lf := jsonprofile.Field{Types: c.Left.Types, NumberKinds: c.Left.NumberKinds}
		rf := jsonprofile.Field{Types: c.Right.Types, NumberKinds: c.Right.NumberKinds}
		if !lf.ExactInt64() || !rf.ExactInt64() {
			return schemacatalog.AutomaticRelationshipRecord{}, schemacatalog.ErrField
		}
		typ = "integer"
	}
	if typ == "" {
		return schemacatalog.AutomaticRelationshipRecord{}, schemacatalog.ErrField
	}
	evidence := schemacatalog.AutomaticRelationshipEvidence{
		Kind:           schemacatalog.AutomaticDirect,
		SemanticStatus: "unknown",
		Definition: schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: c.Left.Collection, Generation: c.Left.Generation},
			Right: schemacatalog.RelationEndpoint{Collection: c.Right.Collection, Generation: c.Right.Generation},
			Pairs: []schemacatalog.RelationPair{{Left: c.Left.FieldID, Right: c.Right.FieldID, Type: typ}},
		},
	}
	if len(c.Left.ArrayAncestors) > 0 || len(c.Right.ArrayAncestors) > 0 {
		evidence.Definition.KeyMode = schemacatalog.ElementTupleV1
	}
	// Context-only nomination has no sampled value match. Probe an actually
	// bounded domain before paying for full pair statistics. Counts are a
	// scheduling hint; the executor detects overflow at the captured data cut.
	if c.State == "investigate" {
		for _, item := range []struct {
			side string
			f    schemacatalog.RelationshipField
		}{{"left", c.Left}, {"right", c.Right}} {
			card := item.f.Cardinality
			if card.Coverage == "complete" && !card.Sampled && card.Retained > 0 && card.Retained <= jsonprofile.DiscoveryCapacity {
				evidence.ProbeSide = item.side
				break
			}
		}
	}
	leftUUIDs := max(c.Left.Formats["uuid-shaped"], c.Left.Formats["uuid"])
	rightUUIDs := max(c.Right.Formats["uuid-shaped"], c.Right.Formats["uuid"])
	if c.Left.Types["string"] > 0 && leftUUIDs == c.Left.Types["string"] &&
		c.Right.Types["string"] > 0 && rightUUIDs == c.Right.Types["string"] {
		evidence.Format = "uuid"
	}
	if c.State == "proposed" {
		statistical, sketchErr := schemacatalog.SketchEvidence(c)
		if sketchErr != nil {
			return schemacatalog.AutomaticRelationshipRecord{}, sketchErr
		}
		evidence.Statistical = statistical
	}
	id, err := schemacatalog.AutomaticRelationshipID(tenant, evidence)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, err
	}
	return schemacatalog.AutomaticRelationshipRecord{
		ID: id, State: "candidate", InputRevision: relationshipInputRevision(c), Evidence: evidence,
	}, nil
}

func seedOffset(ref string) (int, error) {
	if ref == "" {
		return 0, nil
	}
	if !strings.HasPrefix(ref, "field:") {
		return 0, backgroundwork.ErrInvalidClaim
	}
	n, err := strconv.Atoi(strings.TrimPrefix(ref, "field:"))
	if err != nil || n < 0 {
		return 0, backgroundwork.ErrInvalidClaim
	}
	return n, nil
}

func fieldValueNominationType(field jsonprofile.Field) (string, bool) {
	kind := ""
	for typ, count := range field.Types {
		if count == 0 || typ == "null" {
			continue
		}
		if kind != "" {
			return "", false
		}
		kind = typ
	}
	switch kind {
	case "string":
		// Calendar/time equality is intentionally not an automatically proposed
		// identity or association. Callers can still declare a typed mapping.
		if field.Formats["iso-date"]+field.Formats["rfc3339-date-time"] == field.Types["string"] {
			return "", false
		}
		return fieldvalue.TypeString, true
	case "number":
		if field.ExactInt64() {
			return fieldvalue.TypeInteger, true
		}
	}
	return "", false
}

func postingRelationshipField(g schemacatalog.Generation, field jsonprofile.Field) schemacatalog.RelationshipField {
	return schemacatalog.RelationshipField{Collection: g.Profile.Source.CollectionID, FieldID: field.ID,
		Path: field.Path, Generation: g.Revision, Source: g.Profile.Source.Snapshot,
		ArrayAncestors: field.ArrayAncestors, Cardinality: field.Cardinality, DistinctEstimate: field.DistinctEstimate,
		Types: field.Types, NumberKinds: field.NumberKinds, Formats: field.Formats}
}

// postingNominationAddsEvidence reports whether record-level postings can add
// recall beyond the schema discovery index. A complete small string domain is
// already represented in full by its unsampled discovery signature and strings
// are globally enrolled regardless of cardinality. Re-probing the lake can only
// rediscover the same pairs. Integer enrollment has a separate minimum, so keep
// its posting path even when its exact domain is small.
func postingNominationAddsEvidence(field jsonprofile.Field, kind string) bool {
	if kind != fieldvalue.TypeString || !field.ValueCoverageComplete || field.Domain == nil {
		return true
	}
	domain := field.Domain
	return domain.Algorithm != jsonprofile.DomainAlgorithm || domain.Coverage != "complete" ||
		domain.Kind != "string" || len(domain.JSON) == 0 || len(domain.JSON) > jsonprofile.DiscoveryCapacity
}

// postingRelationshipCandidates turns value-hash collisions into unprivileged
// pair hypotheses. It hydrates both current catalog generations and verifies the
// derived cuts against them before returning anything. Exact pair measurement,
// policy and declaration fences remain downstream authority.
func (h relationshipCandidateHandler) postingRelationshipCandidates(ctx context.Context, repo schemacatalog.Reader,
	tenant string, header schemacatalog.Generation, reference jsonprofile.Field) ([]schemacatalog.RelationshipCandidate, int64, error) {
	nominator, ok := h.api.fieldValues.(fieldvalue.Nominator)
	if !ok {
		return nil, 0, nil
	}
	kind, eligible := fieldValueNominationType(reference)
	if !eligible || !postingNominationAddsEvidence(reference, kind) {
		return nil, 0, nil
	}
	result, err := nominator.Nominate(ctx, fieldvalue.NominationRequest{
		ExpectedSchema: header.Profile.Source,
		Reference: fieldvalue.FieldRef{Scope: fieldvalue.Scope{Tenant: tenant, Namespace: h.api.admission.namespace,
			Collection: header.Profile.Source.CollectionID}, FieldID: reference.ID, Type: kind},
		MaxValues: relationshipPostingProbeValues, MaxFieldsPerValue: relationshipPostingMaxFieldsPerValue, MaxCandidates: relationshipNominationLimit,
	})
	if errors.Is(err, fieldvalue.ErrIncompleteCoverage) || errors.Is(err, fieldvalue.ErrFieldNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	if !fieldValueSourceMatches(header, result.ReferenceSource) {
		return nil, 0, nil
	}
	results, reads, err := h.hydratePostingRelationshipCandidates(ctx, repo, tenant, header,
		[]jsonprofile.Field{reference}, []fieldvalue.NominationResult{result})
	return results[reference.ID], reads, err
}

type postingRequestedField struct {
	referenceIndex int
	candidate      fieldvalue.NominationCandidate
	kind           string
}

// hydratePostingRelationshipCandidates resolves all nominated target fields in
// one catalog lookup per target collection, regardless of how many source
// fields nominated them. Derived-cut identity is checked again against the
// current catalog before a hypothesis is returned.
func (h relationshipCandidateHandler) hydratePostingRelationshipCandidates(ctx context.Context, repo schemacatalog.Reader,
	tenant string, header schemacatalog.Generation, references []jsonprofile.Field,
	results []fieldvalue.NominationResult) (map[string][]schemacatalog.RelationshipCandidate, int64, error) {
	out := make(map[string][]schemacatalog.RelationshipCandidate, len(references))
	if len(references) != len(results) {
		return nil, 0, ErrEvidence
	}
	byCollection := map[string][]postingRequestedField{}
	left := make([]schemacatalog.RelationshipField, len(references))
	for index, reference := range references {
		kind, eligible := fieldValueNominationType(reference)
		if !eligible || !fieldValueSourceMatches(header, results[index].ReferenceSource) {
			continue
		}
		left[index] = postingRelationshipField(header, reference)
		for _, candidate := range results[index].Candidates {
			if candidate.Field.Collection == header.Profile.Source.CollectionID || candidate.Field.Type != kind ||
				candidate.SharedDistinctValues < 1 || !candidate.Source.Complete() {
				continue
			}
			byCollection[candidate.Field.Collection] = append(byCollection[candidate.Field.Collection], postingRequestedField{
				referenceIndex: index, candidate: candidate, kind: kind})
		}
	}
	var metadataReads int64
	collections := make([]string, 0, len(byCollection))
	for collectionID := range byCollection {
		collections = append(collections, collectionID)
	}
	sort.Strings(collections)
	for _, collectionID := range collections {
		requested := byCollection[collectionID]
		ids := make([]string, 0, len(requested))
		seen := make(map[string]struct{}, len(requested))
		for _, item := range requested {
			if _, duplicate := seen[item.candidate.Field.FieldID]; duplicate {
				continue
			}
			ids = append(ids, item.candidate.Field.FieldID)
			seen[item.candidate.Field.FieldID] = struct{}{}
		}
		generation, lookupErr := repo.Lookup(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: collectionID}, 0, ids)
		metadataReads++
		if errors.Is(lookupErr, schemacatalog.ErrNotFound) || errors.Is(lookupErr, schemacatalog.ErrField) ||
			errors.Is(lookupErr, schemacatalog.ErrNotReady) || errors.Is(lookupErr, schemacatalog.ErrConflict) {
			continue
		}
		if lookupErr != nil {
			return nil, metadataReads, lookupErr
		}
		targets := make(map[string]jsonprofile.Field, len(generation.Profile.Fields))
		for _, target := range generation.Profile.Fields {
			targets[target.ID] = target
		}
		for _, item := range requested {
			target, found := targets[item.candidate.Field.FieldID]
			targetKind, targetEligible := fieldValueNominationType(target)
			if !found || !targetEligible || targetKind != item.kind || !fieldValueSourceMatches(generation, item.candidate.Source) {
				continue
			}
			referenceID := references[item.referenceIndex].ID
			out[referenceID] = append(out[referenceID], schemacatalog.RelationshipCandidate{State: "posting",
				Left: left[item.referenceIndex], Right: postingRelationshipField(generation, target)})
		}
	}
	for fieldID := range out {
		items := out[fieldID]
		sort.Slice(items, func(i, j int) bool {
			if items[i].Right.Collection != items[j].Right.Collection {
				return items[i].Right.Collection < items[j].Right.Collection
			}
			return items[i].Right.FieldID < items[j].Right.FieldID
		})
		out[fieldID] = items
	}
	return out, metadataReads, nil
}

func (h relationshipCandidateHandler) postingRelationshipCandidateBatch(ctx context.Context, repo schemacatalog.Reader,
	tenant string, header schemacatalog.Generation, fields []jsonprofile.Field) (map[string][]schemacatalog.RelationshipCandidate, int64, bool, error) {
	nominator, ok := h.api.fieldValues.(fieldvalue.BatchNominator)
	if !ok {
		return nil, 0, false, nil
	}
	references := make([]jsonprofile.Field, 0, len(fields))
	request := fieldvalue.BatchNominationRequest{ExpectedSchema: header.Profile.Source, MaxValues: relationshipPostingProbeValues, MaxFieldsPerValue: relationshipPostingMaxFieldsPerValue, MaxCandidates: relationshipNominationLimit}
	for _, field := range fields {
		kind, eligible := fieldValueNominationType(field)
		if !eligible || !postingNominationAddsEvidence(field, kind) {
			continue
		}
		references = append(references, field)
		request.References = append(request.References, fieldvalue.FieldRef{Scope: fieldvalue.Scope{Tenant: tenant,
			Namespace: h.api.admission.namespace, Collection: header.Profile.Source.CollectionID}, FieldID: field.ID, Type: kind})
	}
	if len(references) == 0 {
		return map[string][]schemacatalog.RelationshipCandidate{}, 0, true, nil
	}
	var reads int64
	if collections, ok := repo.(schemacatalog.CollectionReader); ok {
		// Posting nomination excludes the reference collection. With exactly
		// that one published schema there is no target to hydrate, so avoid a
		// source-domain scan. A new peer's publication schedules its own turn.
		page, err := collections.Collections(ctx, tenant, schemacatalog.CollectionSearch{Limit: 2})
		reads++
		if err != nil {
			return nil, reads, true, err
		}
		if page.NextCollection == "" && len(page.Collections) == 1 && page.Collections[0].Collection == header.Profile.Source.CollectionID {
			return map[string][]schemacatalog.RelationshipCandidate{}, reads, true, nil
		}
	}
	result, err := nominator.NominateBatch(ctx, request)
	if errors.Is(err, fieldvalue.ErrIncompleteCoverage) || errors.Is(err, fieldvalue.ErrFieldNotFound) {
		return map[string][]schemacatalog.RelationshipCandidate{}, reads, true, nil
	}
	if err != nil {
		return nil, reads, true, err
	}
	if len(result.Results) != len(references) {
		return nil, reads, true, ErrEvidence
	}
	out, hydrated, err := h.hydratePostingRelationshipCandidates(ctx, repo, tenant, header, references, result.Results)
	return out, reads + hydrated, true, err
}

func (h relationshipCandidateHandler) Step(ctx context.Context, claim backgroundwork.Claim, _ backgroundwork.Budget) (backgroundwork.StepResult, backgroundwork.Usage, error) {
	usage := backgroundwork.Usage{}
	enqueues := relationshipEnqueuer{queue: h.queue}
	repo, ok := h.api.repo.(interface {
		schemacatalog.Reader
		schemacatalog.RelationshipReader
		schemacatalog.AutomaticRelationshipStore
	})
	if !ok {
		return backgroundwork.StepResult{}, usage, collectionapi.ErrUnsupported
	}
	if claimInput(claim, "fingerprint") == "" {
		return backgroundwork.StepResult{}, usage, backgroundwork.ErrInvalidSpec
	}
	collection := jsonprofile.Collection{TenantID: claim.Spec.Tenant, CollectionID: claim.Spec.Target}
	header, err := repo.Header(ctx, collection)
	usage.MetadataReads++
	if err != nil {
		if errors.Is(err, schemacatalog.ErrNotFound) {
			return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeComplete, ResultRefs: []string{"superseded"}}, usage, nil
		}
		return backgroundwork.StepResult{}, usage, err
	}
	after := claim.CheckpointRef
	if strings.HasPrefix(after, "field:") {
		after = ""
	}
	// A candidate can retain up to relationshipNominationLimit ranked peers and
	// each stored record contributes both catalog reads and bounded JSON output.
	// Three source fields keep one durable step inside its declared 128-read /
	// 256-KiB budget after the per-value fanout gate removes catalog-wide tokens.
	// The checkpoint advances through every field, so collection width changes
	// turns, not recall for pairwise and moderately shared keys.
	fields, err := repo.Search(ctx, collection, schemacatalog.Search{Revision: header.Revision, AfterPath: after, Limit: relationshipCandidateFieldsPerStep})
	usage.MetadataReads++
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	postingBatch, postingBatchReads, postingBatchUsed, err := h.postingRelationshipCandidateBatch(ctx, repo, claim.Spec.Tenant, header, fields.Fields)
	usage.MetadataReads += postingBatchReads
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	for _, field := range fields.Fields {
		if _, supports := h.api.repo.(schemacatalog.RelationshipContextReader); supports && schemacatalog.RelationshipContextKey(field) != "" {
			spec := backgroundwork.JobSpec{Tenant: claim.Spec.Tenant, Kind: relationshipContextKind, HandlerVersion: 1, Target: field.ID, PolicyRevision: "field_context_v1",
				SchedulingGroup: collection.CollectionID,
				Inputs:          []backgroundwork.Revision{{Name: "collection", Value: collection.CollectionID}, {Name: "field", Value: field.ID}, {Name: "fingerprint", Value: claimInput(claim, "fingerprint")}},
				Required:        backgroundwork.Budget{WallTime: 20 * time.Second, MetadataReads: 32, OutputBytes: 64 << 10}}
			if e := enqueues.add(ctx, spec, 0); e != nil {
				return backgroundwork.StepResult{}, usage, e
			}
			usage.MetadataReads++
		}
		page, readErr := repo.Relationships(ctx, collection, field.ID, schemacatalog.RelationshipSearch{Generation: header.Revision, Limit: relationshipNominationLimit})
		usage.MetadataReads++
		if readErr != nil {
			return backgroundwork.StepResult{}, usage, readErr
		}
		posting := postingBatch[field.ID]
		if !postingBatchUsed {
			var postingReads int64
			posting, postingReads, err = h.postingRelationshipCandidates(ctx, repo, claim.Spec.Tenant, header, field)
			usage.MetadataReads += postingReads
			if err != nil {
				return backgroundwork.StepResult{}, usage, err
			}
		}
		page.Candidates = append(page.Candidates, posting...)
		for _, proposed := range page.Candidates {
			record, candidateErr := automaticCandidate(claim.Spec.Tenant, proposed)
			if candidateErr != nil {
				continue
			}
			if h.api.inferredPolicy != nil {
				record.InputRevision += "|policy:" + h.api.relationshipPolicyRevision()
			}
			endCandidate := queryPhase(ctx, "nomination_candidate", -1)
			var changed bool
			record, changed, candidateErr = repo.UpsertAutomaticCandidate(ctx, claim.Spec.Tenant, record)
			endCandidate()
			if candidateErr == nil && changed {
				queryPhase(ctx, "nomination_candidate_changed", -1)()
			}
			usage.MetadataReads++
			if candidateErr != nil {
				return backgroundwork.StepResult{}, usage, candidateErr
			}
			raw, _ := json.Marshal(record)
			usage.OutputBytes += int64(len(raw))
			if record.State != "candidate" {
				if _, supports := h.api.repo.(schemacatalog.AutomaticRelationshipStrengtheningStore); supports && needsExactStrengthening(record) {
					if candidateErr = enqueues.add(ctx, relationshipStrengtheningSpec(record, claim.Spec.Tenant), 0); candidateErr != nil {
						return backgroundwork.StepResult{}, usage, candidateErr
					}
				}
				continue
			}
			if h.api.inferredPolicy != nil && h.api.inferredPolicy.Version == schemacatalog.SketchInferredRelationshipVersion && record.Evidence.Statistical != nil {
				bindings, bindErr := schemacatalog.BindSketchCandidate(proposed, record.Evidence.Definition)
				if bindErr != nil {
					return backgroundwork.StepResult{}, usage, bindErr
				}
				identity := schemacatalog.AssessIdentityContext(h.api.automaticScopes, claim.Spec.Tenant, record.Evidence.Definition, bindings)
				source := schemacatalog.RelationshipSourceContext{Status: "unknown", Source: schemacatalog.RelationshipSourceContextVersion, CompatibleKeys: []string{}, ConflictKeys: []string{}}
				if reader, ok := h.api.repo.(schemacatalog.RelationshipSourceContextReader); ok {
					source, candidateErr = reader.RelationshipSourceContext(ctx, claim.Spec.Tenant, record.Evidence.Definition.Left, record.Evidence.Definition.Right)
					usage.MetadataReads++
					if candidateErr != nil {
						return backgroundwork.StepResult{}, usage, candidateErr
					}
				}
				decision, support := h.api.inferredPolicy.AssessSketchInference(claim.Spec.Tenant, record.Evidence.Definition, record.Evidence.Format, record.Evidence.SemanticStatus, record.Evidence.Competing, *record.Evidence.Statistical, identity, source)
				if fence, ok := h.api.repo.(schemacatalog.DeclarationFence); ok {
					declared, fenceErr := fence.HasDeclaration(ctx, claim.Spec.Tenant, record.Evidence.Definition.Left.Collection, record.Evidence.Definition.Right.Collection)
					usage.MetadataReads++
					if fenceErr != nil {
						return backgroundwork.StepResult{}, usage, fenceErr
					}
					if declared {
						decision = schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticInternal, Reasons: []string{"user_declaration_precedes_inference"}}
						support = nil
					}
				}
				record.Decision = decision
				record.State = decision.Outcome
				record.Evidence.Current = true
				record.Evidence.OperatorInputsBound = true
				record.Evidence.Inference = support
				if decision.Outcome == schemacatalog.AutomaticUse {
					record.State = schemacatalog.AutomaticInferredState
					record.Bindings = bindings
				}
				record, candidateErr = repo.SaveAutomaticDecision(ctx, claim.Spec.Tenant, record.Revision, record)
				usage.MetadataReads++
				if candidateErr != nil {
					return backgroundwork.StepResult{}, usage, candidateErr
				}
				raw, _ = json.Marshal(record)
				usage.OutputBytes += int64(len(raw))
				if _, supports := h.api.repo.(schemacatalog.AutomaticRelationshipStrengtheningStore); supports && needsExactStrengthening(record) {
					if candidateErr = enqueues.add(ctx, relationshipStrengtheningSpec(record, claim.Spec.Tenant), 0); candidateErr != nil {
						return backgroundwork.StepResult{}, usage, candidateErr
					}
				}
				continue
			}
			spec := backgroundwork.JobSpec{
				Tenant: claim.Spec.Tenant, Kind: relationshipValidateKind, HandlerVersion: 1,
				SchedulingGroup: record.Evidence.Definition.Left.Collection,
				ServiceWeight:   relationshipValidationServiceWeight,
				Target:          record.ID, PolicyRevision: h.api.relationshipPolicyRevision(),
				Inputs:   []backgroundwork.Revision{{Name: "candidate", Value: record.InputRevision}},
				Required: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 32, OutputBytes: 64 << 10},
			}
			if candidateErr = enqueues.add(ctx, spec, 1); candidateErr != nil {
				return backgroundwork.StepResult{}, usage, candidateErr
			}
		}
	}
	if err := enqueues.flush(ctx); err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	if fields.NextPath != "" {
		return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeCheckpoint, CheckpointRef: fields.NextPath}, usage, nil
	}
	return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeComplete, ResultRefs: []string{"candidates_seeded"}}, usage, nil
}

func (h relationshipValidationHandler) Step(ctx context.Context, claim backgroundwork.Claim, _ backgroundwork.Budget) (backgroundwork.StepResult, backgroundwork.Usage, error) {
	usage := backgroundwork.Usage{MetadataReads: 1}
	records, err := pendingAutomaticRelationships(ctx, h.store, claim.Spec.Tenant, []string{claim.Spec.Target})
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	if len(records) != 1 || records[0].InputRevision != claimInput(claim, "candidate") {
		return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeComplete, ResultRefs: []string{"candidate_superseded"}}, usage, nil
	}
	record := records[0]
	if record.State != "candidate" {
		if err := h.enqueueCompound(ctx, claim.Spec.Tenant, record); err != nil {
			return backgroundwork.StepResult{}, usage, err
		}
		return backgroundwork.Complete(record.ID), usage, nil
	}
	ctx = context.WithValue(ctx, relationshipClaimKey{}, claim.JobID)
	left := jsonprofile.Collection{TenantID: claim.Spec.Tenant, CollectionID: record.Evidence.Definition.Left.Collection}
	if record.Evidence.ProbeSide != "" {
		probe, e := h.api.ProbeRelationship(ctx, left, schemacatalog.RelationshipProbe{Definition: record.Evidence.Definition, Side: record.Evidence.ProbeSide, MaxKeys: jsonprofile.DiscoveryCapacity})
		usage.MetadataReads += 4
		if e != nil {
			return backgroundwork.StepResult{}, usage, e
		}
		record.Evidence.Probe = &probe
		if probe.Status == "exact" && probe.MatchedDistinct != nil && *probe.MatchedDistinct == 0 {
			// Not a permanent rejection of the pair's meaning: absence is only
			// established for these captured populations, retained in the proof.
			record.State = schemacatalog.AutomaticInternal
			record.Decision = schemacatalog.AutomaticRelationshipDecision{Outcome: record.State, Reasons: []string{"no_value_matches_at_probed_cut"}}
			saved, e := h.store.SaveAutomaticDecision(ctx, claim.Spec.Tenant, record.Revision, record)
			if e != nil {
				return backgroundwork.StepResult{}, usage, e
			}
			raw, _ := json.Marshal(saved)
			usage.OutputBytes = int64(len(raw))
			return backgroundwork.Complete(saved.ID), usage, nil
		}
	}
	validation, err := h.api.ValidateRelationship(ctx, left, collectionapi.RelationshipValidationRequest{Definition: record.Evidence.Definition})
	usage.MetadataReads += 4 + relationshipBatchReads(ctx, claim.JobID)
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	record.Evidence.Exact = validation.Evidence
	measurement, err := schemacatalog.MeasureExactRelationship(validation.Evidence, validation.LeftSource, validation.RightSource)
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	record.Evidence.Measurement = &measurement
	record.Evidence.Features = validation.InferenceFeatures
	record.Evidence.Current = validation.Complete
	record.Evidence.OperatorInputsBound = len(validation.Bindings) == len(record.Evidence.Definition.Pairs)
	record.Decision = schemacatalog.AssessAutomaticRelationship(claim.Spec.Tenant, record.Evidence)
	directInferred := h.api.inferredPolicy != nil && record.Evidence.Refinement == nil && record.Evidence.Kind == schemacatalog.AutomaticDirect && len(record.Evidence.Definition.Pairs) == 1 && record.Evidence.Definition.Pairs[0].LeftTransform == nil && record.Evidence.Definition.Pairs[0].RightTransform == nil
	compoundInferred := h.api.compoundPolicy != nil && record.Evidence.Refinement != nil
	semanticConstructed := record.Evidence.Kind == schemacatalog.AutomaticConstructed && record.Evidence.Exploration != nil
	inferred := directInferred || compoundInferred
	if directInferred {
		record.Decision, record.Evidence.Inference = h.api.inferredPolicy.Assess(claim.Spec.Tenant, record.Evidence)
	} else if compoundInferred {
		record.Decision, record.Evidence.Inference = h.api.compoundPolicy.Assess(claim.Spec.Tenant, record.Evidence)
	} else if semanticConstructed && record.Decision.Outcome == schemacatalog.AutomaticUse {
		support, supportErr := schemacatalog.BuildConstructedInferredSupport(claim.Spec.Tenant, record.Evidence)
		if supportErr != nil {
			record.Decision = schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticInternal, Reasons: []string{"constructed_inference_evidence_unavailable"}}
		} else {
			record.Evidence.Inference = support
		}
	}
	if inferred || semanticConstructed {
		fence, ok := h.api.repo.(schemacatalog.DeclarationFence)
		if !ok {
			return backgroundwork.StepResult{}, usage, collectionapi.ErrUnsupported
		}
		yes, e := fence.HasDeclaration(ctx, claim.Spec.Tenant, record.Evidence.Definition.Left.Collection, record.Evidence.Definition.Right.Collection)
		usage.MetadataReads++
		if e != nil {
			return backgroundwork.StepResult{}, usage, e
		}
		if yes {
			record.Decision = schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticInternal, Reasons: []string{"user_declaration_precedes_inference"}}
		}
	}
	record.State = record.Decision.Outcome
	if record.Decision.Outcome == schemacatalog.AutomaticUse {
		record.State = schemacatalog.AutomaticVerifiedState
		if inferred || semanticConstructed {
			record.State = schemacatalog.AutomaticInferredState
		}
		record.Bindings = validation.Bindings
	}
	saved, err := h.store.SaveAutomaticDecision(ctx, claim.Spec.Tenant, record.Revision, record)
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	if err = h.enqueueCompound(ctx, claim.Spec.Tenant, saved); err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	raw, _ := json.Marshal(saved)
	usage.OutputBytes = int64(len(raw))
	return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeComplete, ResultRefs: []string{saved.ID}}, usage, nil
}

func (h relationshipStrengtheningHandler) Step(ctx context.Context, claim backgroundwork.Claim, _ backgroundwork.Budget) (backgroundwork.StepResult, backgroundwork.Usage, error) {
	usage := backgroundwork.Usage{MetadataReads: 1}
	writer, ok := h.store.(schemacatalog.AutomaticRelationshipStrengtheningStore)
	if !ok || h.api.inferredPolicy == nil || h.api.inferredPolicy.Version != schemacatalog.SketchInferredRelationshipVersion {
		return backgroundwork.Complete("strengthening_unavailable"), usage, nil
	}
	records, err := h.store.GetAutomaticRelationships(ctx, claim.Spec.Tenant, []string{claim.Spec.Target})
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	if len(records) != 1 || strengtheningDecisionRevision(records[0]) != claimInput(claim, "decision") {
		return backgroundwork.Complete("strengthening_superseded"), usage, nil
	}
	record := records[0]
	if !needsExactStrengthening(record) {
		return backgroundwork.Complete("strengthening_already_decided"), usage, nil
	}
	if record.Evidence.Inference.PolicyDigest != h.api.inferredPolicy.Digest() {
		return backgroundwork.Complete("strengthening_policy_superseded"), usage, nil
	}
	if fence, present := h.api.repo.(schemacatalog.DeclarationFence); present {
		declared, fenceErr := fence.HasDeclaration(ctx, claim.Spec.Tenant, record.Evidence.Definition.Left.Collection, record.Evidence.Definition.Right.Collection)
		usage.MetadataReads++
		if fenceErr != nil {
			return backgroundwork.StepResult{}, usage, fenceErr
		}
		if declared {
			return backgroundwork.Complete("user_declaration_precedes_strengthening"), usage, nil
		}
	}
	ctx = context.WithValue(ctx, relationshipClaimKey{}, claim.JobID)
	left := jsonprofile.Collection{TenantID: claim.Spec.Tenant, CollectionID: record.Evidence.Definition.Left.Collection}
	validation, err := h.api.ValidateRelationship(ctx, left, collectionapi.RelationshipValidationRequest{Definition: record.Evidence.Definition})
	usage.MetadataReads += 4 + relationshipBatchReads(ctx, claim.JobID)
	if errors.Is(err, collectionapi.ErrConflict) || errors.Is(err, collectionapi.ErrMissing) {
		return backgroundwork.Complete("strengthening_source_superseded"), usage, nil
	}
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	if validation.InferenceFeatures == nil || record.Evidence.Inference == nil {
		return backgroundwork.StepResult{}, usage, schemacatalog.ErrField
	}
	strengthening, decision, err := schemacatalog.AssessExactSketchStrengthening(
		claim.Spec.Tenant, record.Evidence.Definition, record.Evidence.Format, *h.api.inferredPolicy,
		validation.Evidence, validation.LeftSource, validation.RightSource, *validation.InferenceFeatures, *record.Evidence.Inference,
	)
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	record.Evidence.Strengthening = &strengthening
	record.Decision = decision
	if strengthening.Outcome == schemacatalog.ExactStrengtheningConfirmed {
		record.State = schemacatalog.AutomaticInferredState
	} else {
		record.State = schemacatalog.AutomaticInternal
		record.Bindings = nil
	}
	saved, err := writer.SaveAutomaticStrengthening(ctx, claim.Spec.Tenant, record.Revision, record.InputRevision, record)
	usage.MetadataReads++
	if errors.Is(err, schemacatalog.ErrConflict) {
		return backgroundwork.Complete("strengthening_superseded"), usage, nil
	}
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	raw, _ := json.Marshal(saved)
	usage.OutputBytes = int64(len(raw))
	return backgroundwork.Complete(saved.ID), usage, nil
}

func canonicalCompoundPairs(pairs []schemacatalog.RelationPair) []schemacatalog.RelationPair {
	out := append([]schemacatalog.RelationPair(nil), pairs...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Left != out[j].Left {
			return out[i].Left < out[j].Left
		}
		if out[i].Right != out[j].Right {
			return out[i].Right < out[j].Right
		}
		return out[i].Type < out[j].Type
	})
	return out
}

func (h relationshipCompoundHandler) Step(ctx context.Context, claim backgroundwork.Claim, _ backgroundwork.Budget) (backgroundwork.StepResult, backgroundwork.Usage, error) {
	usage := backgroundwork.Usage{MetadataReads: 1}
	if h.api.compoundPolicy == nil {
		return backgroundwork.Complete("compound_policy_disabled"), usage, nil
	}
	records, err := h.store.GetAutomaticRelationships(ctx, claim.Spec.Tenant, []string{claim.Spec.Target})
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	if len(records) != 1 || compoundParentRevision(records[0]) != claimInput(claim, "parent") || records[0].State != schemacatalog.AutomaticInferredState {
		return backgroundwork.Complete("compound_parent_superseded"), usage, nil
	}
	parent := records[0]
	left := jsonprofile.Collection{TenantID: claim.Spec.Tenant, CollectionID: parent.Evidence.Definition.Left.Collection}
	suggestions, err := h.api.CompoundSuggestions(ctx, left, parent.Evidence.Definition)
	usage.MetadataReads += 8
	if errors.Is(err, collectionapi.ErrConflict) || errors.Is(err, collectionapi.ErrNotReady) || errors.Is(err, collectionapi.ErrMissing) {
		return backgroundwork.Complete("compound_source_superseded"), usage, nil
	}
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	if suggestions.Algorithm != "bounded_scalar_compound_v1" || len(suggestions.Extensions) > 7 || parent.Evidence.Measurement == nil {
		return backgroundwork.StepResult{}, usage, schemacatalog.ErrNotReady
	}
	refs := make([]string, 0, len(suggestions.Extensions))
	for _, extension := range suggestions.Extensions {
		definition := parent.Evidence.Definition
		definition.Pairs = canonicalCompoundPairs(append(append([]schemacatalog.RelationPair(nil), definition.Pairs...), extension...))
		definition.Description = ""
		evidence := schemacatalog.AutomaticRelationshipEvidence{
			Kind: schemacatalog.AutomaticDirect, SemanticStatus: "unknown", Definition: definition,
			Refinement: &schemacatalog.CompoundRefinementEvidence{
				Version: h.api.compoundPolicy.Version, ParentRelationship: parent.ID,
				SuggestionAlgorithm: suggestions.Algorithm,
				BaseDefinition:      parent.Evidence.Definition, BaseExact: parent.Evidence.Exact,
				BaseMeasurement: *parent.Evidence.Measurement,
			},
		}
		input := fmt.Sprintf("%s:%d|%s:%d|compound:%s", suggestions.LeftSource, definition.Left.Generation, suggestions.RightSource, definition.Right.Generation, h.api.compoundPolicy.Digest())
		child, scheduleErr := h.api.scheduleAutomaticRelationship(ctx, claim.Spec.Tenant, input, evidence, 0)
		usage.MetadataReads += 2
		if scheduleErr != nil {
			return backgroundwork.StepResult{}, usage, scheduleErr
		}
		refs = append(refs, child.ID)
		raw, _ := json.Marshal(child)
		usage.OutputBytes += int64(len(raw))
	}
	if len(refs) == 0 {
		refs = append(refs, "compound_no_extensions")
	}
	return backgroundwork.Complete(refs...), usage, nil
}

var _ backgroundwork.Handler = relationshipCandidateHandler{}
var _ backgroundwork.Handler = relationshipValidationHandler{}
var _ backgroundwork.Handler = relationshipCompoundHandler{}
