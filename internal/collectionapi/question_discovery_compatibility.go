package collectionapi

import (
	"context"
	"maps"
	"reflect"
	"sort"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Revalidate only evidence actually admitted to discovery: policy-bounded search
// pages, bounded inspections (including missing neighbors), and compact candidate
// fields. New matches invalidate prior absence even if no known generation moved.
// This is not a catalog snapshot or an exhaustive tenant-inventory guarantee.
func (s *Server) refreshDiscoveryEvidence(ctx context.Context, tenant string, searches []DiscoverySearch, inspections []discoveryInspection, known map[string]int64, observed map[string]Schema, fields map[string]QuestionCollection) error {
	// The caller owns the three-attempt publication allowance so it also
	// rechecks meaning and authority. Do not multiply it with an inner retry.
	if err := ctx.Err(); err != nil {
		return err
	}
	// Model-directed searches are bounded by DiscoveryCalls. Exact identifier
	// probes are separately bounded by MaxCollections and are also replayed here,
	// so a complete explicit wide tree legitimately carries both populations.
	if len(searches) > s.questionPolicy().DiscoveryCalls+s.questionPolicy().MaxCollections || len(inspections) > s.questionPolicy().DiscoveryCalls+s.questionPolicy().MaxCollections-1 || len(observed) > discoveryPreparationCandidates {
		return ErrBudget
	}
	nextKnown := maps.Clone(known)
	accept := func(entries []schemacatalog.CollectionEntry) error {
		for _, entry := range entries {
			if entry.Generation < 1 || entry.Generation < nextKnown[entry.Collection] {
				return ErrConflict
			}
			nextKnown[entry.Collection] = entry.Generation
		}
		return nil
	}
	for _, prior := range searches {
		page, err := s.options.Collections.Collections(ctx, tenant, prior.Request)
		if err != nil {
			return err
		}
		if !sameDiscoveryPage(prior.Page, page) {
			return ErrConflict
		}
		if err := accept(page.Collections); err != nil {
			return err
		}
	}
	for _, prior := range inspections {
		fresh, err := s.replayDiscoveryInspection(ctx, tenant, prior)
		if err != nil {
			return err
		}
		// Replaying with the original known IDs also rechecks previously missing
		// endpoints; using today's known set would silently skip that evidence.
		if !sameDiscoveryInspection(prior, fresh) {
			return ErrConflict
		}
		if err := accept(fresh.RelatedCollections); err != nil {
			return err
		}
	}
	nextObserved := maps.Clone(observed)
	ids := make([]string, 0, len(observed))
	for col := range observed {
		ids = append(ids, col)
	}
	sort.Strings(ids)
	for _, col := range ids {
		prior := observed[col]
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: col}
		fresh, err := s.readyQuestionSchema(ctx, c, nil)
		if err != nil {
			return err
		}
		if fresh.State != "ready" || !fresh.Complete {
			return ErrNotReady
		}
		if fresh.Generation < prior.Generation || (fresh.Generation == prior.Generation && fresh.Source != prior.Source) {
			return ErrConflict
		}
		if fresh.Generation > nextKnown[col] {
			return errQuestionPublicationRace
		}
		if fresh.Generation != nextKnown[col] {
			return ErrConflict
		}
		if fresh.Generation != prior.Generation {
			page, err := s.questionFields(ctx, c, FieldSearch{Generation: fresh.Generation, Limit: 64})
			if err != nil {
				return err
			}
			if !page.CoverageComplete || page.Generation != fresh.Generation || page.Source != fresh.Source {
				return ErrConflict
			}
			old, ok := fields[col]
			if !ok || old.FieldsPartial || !preservesQuestionFields(old.Fields, page.Fields) {
				return errQuestionSchemaChanged
			}
		}
		nextObserved[col] = fresh
	}
	// Atomic adoption: a failed page must not advance another candidate's cut.
	maps.Copy(known, nextKnown)
	maps.Copy(observed, nextObserved)
	return nil
}

// A compact candidate schema may gain unrelated fields while a question is in
// flight. Ranked navigation is revalidated separately and detects additions that
// affect retrieval. Here, retain the older field contract when every field the
// model actually saw still exists with the same executable shape. Removal, ID,
// path, array or non-null type changes remain schema-changing.
func preservesQuestionFields(observed []QuestionField, current []jsonprofile.Field) bool {
	if len(current) < len(observed) {
		return false
	}
	byID := make(map[string]jsonprofile.Field, len(current))
	for _, field := range current {
		if field.ID == "" {
			return false
		}
		if _, exists := byID[field.ID]; exists {
			return false
		}
		byID[field.ID] = field
	}
	for _, field := range observed {
		actual, ok := byID[field.ID]
		if !ok || !compatibleQuestionField(field, actual) {
			return false
		}
	}
	return true
}

func sameDiscoveryPage(a, b schemacatalog.CollectionPage) bool {
	if a.Coverage != b.Coverage || a.Freshness != b.Freshness || a.NextCollection != b.NextCollection || len(a.Collections) != len(b.Collections) {
		return false
	}
	for i, entry := range a.Collections {
		if entry.Collection != b.Collections[i].Collection || b.Collections[i].Generation < entry.Generation {
			return false
		}
	}
	return true
}

// Field verification can wait for profiling and finish ahead of the preceding
// discovery reads. Replay that bounded discovery evidence against the fields we
// JUST verified before restarting header reads. Otherwise each retry chases a
// newer publication even when every admitted field contract is unchanged.
// Equality is still required; changed membership/meaning and regressing sources
// retain their existing errors. This neither reuses unchecked fields nor adds
// inference, a retry allowance, or a new deadline.
func reconcileDiscoveryFieldGenerations(known map[string]int64, schemas map[string]Schema, replay func() error) error {
	forward := false
	for col, g := range schemas {
		if g.Generation < known[col] {
			return ErrConflict
		}
		forward = forward || g.Generation > known[col]
	}
	if !forward {
		return nil
	}
	if err := replay(); err != nil {
		return err
	}
	for col, g := range schemas {
		if g.Generation != known[col] {
			// Discovery may itself have advanced beyond the verified pages. The
			// existing outer allowance must reverify those pages, not accept them.
			return errQuestionPublicationRace
		}
	}
	return nil
}

func sameDiscoveryInspection(a, b discoveryInspection) bool {
	if a.Collection != b.Collection || a.MoreDescriptions != b.MoreDescriptions || a.MoreRelations != b.MoreRelations ||
		!reflect.DeepEqual(a.Descriptions, b.Descriptions) || len(a.Relations) != len(b.Relations) ||
		!sameDiscoveryPage(schemacatalog.CollectionPage{Collections: a.RelatedCollections}, schemacatalog.CollectionPage{Collections: b.RelatedCollections}) {
		return false
	}
	for i := range a.Relations {
		if reflect.DeepEqual(a.Relations[i], b.Relations[i]) {
			continue
		}
		current := schemacatalog.DeclaredRelation{ID: b.Relations[i].ID, Revision: b.Relations[i].Revision, State: b.Relations[i].Origin, Definition: b.Relations[i].Definition, Bindings: b.Relations[i].Bindings, Inference: b.Relations[i].Inference}
		if !compatibleInferredRelation(a.Relations[i], current) {
			return false
		}
	}
	return true
}

// Compact query metadata can expose more mappings than the inspection's eight.
// Keep its observed dependencies valid without requiring an unchanged live list.
// A new edge is available to subsequent retrieval, not a reason to abandon an
// existing plan or silently replace the evidence used to construct that plan.
func (s *Server) checkDiscoveryCandidateRelations(ctx context.Context, tenant string, p *preparedQuestion) error {
	if p == nil || s.options.Meaning == nil {
		return nil
	}
	for _, relation := range p.relations {
		if _, err := s.observedDiscoveryRelation(ctx, tenant, relation); err != nil {
			return err
		}
	}
	return nil
}

type discoveryGuardPlanner struct {
	ModelProvider
	check func() error
}

func (p discoveryGuardPlanner) ProposeStructured(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
	if err := p.check(); err != nil {
		return nil, err
	}
	out, err := p.ModelProvider.ProposeStructured(ctx, instructions, body, schema)
	if err != nil {
		return nil, err
	}
	if err := p.check(); err != nil {
		return nil, err
	}
	return out, nil
}

type discoveryGuardExecutor struct {
	Executor
	check func() error
}

func (e discoveryGuardExecutor) Execute(ctx context.Context, col jsonprofile.Collection, q Query) (Result, error) {
	if err := e.check(); err != nil {
		return Result{}, err
	}
	return e.Executor.Execute(ctx, col, q)
}

func (e discoveryGuardExecutor) StartRecordPage(ctx context.Context, col jsonprofile.Collection, q Query) (RecordPage, error) {
	if err := e.check(); err != nil {
		return RecordPage{}, err
	}
	if p, ok := e.Executor.(RecordPager); ok {
		return p.StartRecordPage(ctx, col, q)
	}
	return RecordPage{}, ErrBudget
}
func (e discoveryGuardExecutor) ContinueRecordPage(ctx context.Context, col jsonprofile.Collection, token string) (RecordPage, error) {
	if err := e.check(); err != nil {
		return RecordPage{}, err
	}
	if p, ok := e.Executor.(RecordPager); ok {
		return p.ContinueRecordPage(ctx, col, token)
	}
	return RecordPage{}, ErrUnsupported
}
func (e discoveryGuardExecutor) CloseRecordPage(ctx context.Context, col jsonprofile.Collection, token string) error {
	if p, ok := e.Executor.(RecordPager); ok {
		return p.CloseRecordPage(ctx, col, token)
	}
	return ErrUnsupported
}
