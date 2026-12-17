package collectionapi

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sort"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Retain only already-admitted page contracts, never a full schema or examples.
// There are at most 20 field reads (16 fields each), including note hydration.
// Empty pages are evidence too: absence cannot be carried across unchecked drift.
type questionFieldEvidence struct {
	lookup   QuestionFieldLookup
	anyText  []string
	fieldID  string
	fields   []QuestionField
	nextPath string
}

type questionTreeEvidence struct {
	lookup   QuestionFieldNodeLookup
	nodes    []schemacatalog.FieldNode
	nextPath string
}

func newQuestionFieldEvidence(q QuestionFieldLookup, page FieldPage, meta QuestionContext) questionFieldEvidence {
	e := questionFieldEvidence{lookup: q, nextPath: page.NextPath}
	if q.DescriptionID != "" {
		if note := describedQuestionField(meta, q); note != nil {
			e.fieldID = note.Scope.Field
		}
	}
	for _, f := range page.Fields {
		e.fields = append(e.fields, QuestionField{ID: f.ID, Path: f.Path, Arrays: slices.Clone(f.ArrayAncestors), Types: maps.Clone(f.Types), ExactInt64: f.ExactInt64()})
	}
	return e
}

func (s *Server) refreshQuestionFieldMetadata(ctx context.Context, tenant string, p *preparedQuestion) error {
	// Schema publication and page reads can race. Retry only those transient
	// checks, with no new inference and no reset of the caller's deadline/budgets.
	var last error
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.checkFieldAuthority(ctx, tenant, p); err != nil {
			return err
		}
		last = s.refreshQuestionFieldPages(ctx, tenant, p)
		if last == nil {
			return nil
		}
		if errors.Is(last, errQuestionSchemaChanged) || !errors.Is(last, ErrConflict) {
			return last
		}
	}
	return last
}

func (s *Server) refreshQuestionFieldPages(ctx context.Context, tenant string, p *preparedQuestion) error {
	if len(p.fieldEvidence) > 20 {
		return ErrBudget
	}
	next := maps.Clone(p.schemas)
	collections := make([]string, 0, len(next))
	for col := range next {
		collections = append(collections, col)
	}
	sort.Strings(collections)
	for _, col := range collections {
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: col}
		expected := p.schemas[col]
		actual, err := s.readyQuestionSchema(ctx, c, p.scopes[col].After)
		if err != nil {
			return err
		}
		if actual.State != "ready" || !actual.Complete || actual.Generation < 1 {
			return ErrNotReady
		}
		if actual.Generation == expected.Generation && actual.Source == expected.Source {
			continue
		}
		// One immutable generation cannot refer to two sources, nor move backward.
		if actual.Generation <= expected.Generation {
			return ErrConflict
		}
		for _, evidence := range p.fieldEvidence {
			if evidence.lookup.Collection != col {
				continue
			}
			page, err := s.readQuestionFieldEvidence(ctx, c, actual, evidence)
			if err != nil {
				return err
			}
			if page.Generation != actual.Generation || page.Source != actual.Source || !page.CoverageComplete {
				return ErrConflict
			}
			if !sameQuestionFieldPage(evidence, page) {
				return errQuestionSchemaChanged
			}
		}
		for _, evidence := range p.treeEvidence {
			if evidence.lookup.Collection != col {
				continue
			}
			page, err := s.readQuestionTreeEvidence(ctx, c, actual, evidence)
			if err != nil {
				return err
			}
			if page.Header.Revision != actual.Generation || page.Header.Profile.Source.Snapshot != actual.Source || !page.Header.Profile.Complete {
				return ErrConflict
			}
			if !sameQuestionTreePage(evidence, page) {
				return errQuestionSchemaChanged
			}
		}
		next[col] = actual
	}
	if err := s.checkFieldAuthority(ctx, tenant, p); err != nil {
		return err
	}
	// Commit the refreshed vector only after every page and live authority check
	// passes. Original trace generations remain the provenance of the reads, not
	// a claim that old data is being queried; executed_queries reports rebinding.
	p.schemas = next
	return nil
}

func (s *Server) readQuestionTreeEvidence(ctx context.Context, c jsonprofile.Collection, header Schema, evidence questionTreeEvidence) (schemacatalog.ChildPage, error) {
	lookup, ok := s.catalog.(FieldTreeLookup)
	if !ok {
		return schemacatalog.ChildPage{}, ErrUnsupported
	}
	return lookup.FieldChildren(ctx, c, schemacatalog.ChildSearch{
		Revision: header.Generation, Parent: evidence.lookup.Parent,
		AfterPath: evidence.lookup.AfterPath, Limit: questionFieldPageSize,
	})
}

func sameQuestionTreePage(evidence questionTreeEvidence, page schemacatalog.ChildPage) bool {
	if evidence.nextPath != page.NextPath || len(evidence.nodes) != len(page.Nodes) {
		return false
	}
	for i, old := range evidence.nodes {
		actual := page.Nodes[i]
		if old.FieldID != actual.FieldID || old.Path != actual.Path || old.Parent != actual.Parent ||
			old.Label != actual.Label || old.Depth != actual.Depth || old.ChildCount != actual.ChildCount ||
			old.Array != actual.Array || old.Leaf != actual.Leaf || old.Nullable != actual.Nullable ||
			!samePositiveKeys(old.Types, actual.Types) || !samePositiveKeys(old.Formats, actual.Formats) ||
			!slices.Equal(old.ArrayAncestors, actual.ArrayAncestors) {
			return false
		}
	}
	return true
}

func samePositiveKeys(left, right map[string]int64) bool {
	for key, count := range left {
		if (count > 0) != (right[key] > 0) {
			return false
		}
	}
	for key, count := range right {
		if (count > 0) != (left[key] > 0) {
			return false
		}
	}
	return true
}

func (s *Server) readQuestionFieldEvidence(ctx context.Context, c jsonprofile.Collection, header Schema, e questionFieldEvidence) (FieldPage, error) {
	if len(e.anyText) > 0 {
		lookup, ok := s.catalog.(FieldTermLookup)
		if !ok {
			return FieldPage{}, ErrUnsupported
		}
		return lookup.FieldsAnyText(ctx, c, header.Generation, e.anyText, questionFieldPageSize)
	}
	if e.fieldID == "" {
		return s.questionFields(ctx, c, FieldSearch{Generation: header.Generation, Limit: questionFieldPageSize, Text: e.lookup.Text, AfterPath: e.lookup.AfterPath})
	}
	lookup, ok := s.catalog.(FieldLookup)
	if !ok {
		return FieldPage{}, ErrUnsupported
	}
	page, err := lookup.FieldByID(ctx, c, header.Generation, e.fieldID)
	if errors.Is(err, ErrMissing) {
		return FieldPage{Generation: header.Generation, Source: header.Source, CoverageComplete: true}, nil
	}
	return page, err
}

func sameQuestionFieldPage(e questionFieldEvidence, page FieldPage) bool {
	if len(e.fields) != len(page.Fields) || e.nextPath != page.NextPath {
		return false
	}
	for i, old := range e.fields {
		if !compatibleQuestionField(old, page.Fields[i]) {
			return false
		}
	}
	return true
}
