package metanav

import (
	"context"
	"errors"
	"math"
	"sort"
	"strings"
	"unicode"
)

type Source string

const (
	ExactSource    Source = "exact"
	LexicalSource  Source = "lexical"
	SemanticSource Source = "semantic"
)

type Hit struct {
	Document Document `json:"document"`
	Score    float64  `json:"score"`
	Sources  []Source `json:"sources"`
}

type SemanticCoverage string

const (
	SemanticUnavailable SemanticCoverage = "unavailable"
	SemanticReady       SemanticCoverage = "ready"
	SemanticPartial     SemanticCoverage = "partial"
	SemanticStale       SemanticCoverage = "stale"
	SemanticBudget      SemanticCoverage = "budget_exhausted"
)

// SemanticSearcher ranks metadata documents only. Implementations must enforce
// tenant isolation before returning hits; Index verifies every returned ID.
type SemanticSearcher interface {
	SearchMetadata(context.Context, string, string, int) ([]Hit, SemanticCoverage, error)
}

type SearchResult struct {
	Hits             []Hit            `json:"hits"`
	SemanticCoverage SemanticCoverage `json:"semantic_coverage"`
}

// Index is immutable after construction and safe for concurrent searches.
type Index struct {
	documents map[string]Document
	ordered   []Document
	semantic  SemanticSearcher
}

func NewIndex(documents []Document, semantic SemanticSearcher) (*Index, error) {
	idx := &Index{documents: map[string]Document{}, semantic: semantic}
	for _, d := range documents {
		if d.ID == "" || d.Tenant == "" || d.Collection == "" || d.Digest == "" {
			return nil, errors.New("invalid navigation document")
		}
		if _, exists := idx.documents[d.ID]; exists {
			return nil, errors.New("duplicate navigation document")
		}
		idx.documents[d.ID] = d
		idx.ordered = append(idx.ordered, d)
	}
	sort.Slice(idx.ordered, func(i, j int) bool { return idx.ordered[i].ID < idx.ordered[j].ID })
	return idx, nil
}

func (i *Index) Search(ctx context.Context, tenant, query string, limit int) (SearchResult, error) {
	out := SearchResult{SemanticCoverage: SemanticUnavailable}
	if tenant == "" || canonicalText(query) == "" || limit < 1 || limit > 100 {
		return out, errors.New("invalid navigation search")
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	lexical := i.lexical(tenant, query, min(100, limit*4))
	rankings := [][]Hit{lexical}
	if i.semantic != nil {
		semantic, coverage, err := i.semantic.SearchMetadata(ctx, tenant, query, min(100, limit*4))
		if err != nil {
			return out, err
		}
		out.SemanticCoverage = coverage
		verified := make([]Hit, 0, len(semantic))
		for _, hit := range semantic {
			d, ok := i.documents[hit.Document.ID]
			if !ok || d.Tenant != tenant || !d.Semantic {
				return out, errors.New("invalid semantic result")
			}
			hit.Document = d
			hit.Sources = []Source{SemanticSource}
			verified = append(verified, hit)
		}
		rankings = append(rankings, onePerCollection(verified, min(100, limit*4)))
	}
	out.Hits = Fuse(rankings, limit)
	return out, nil
}

func (i *Index) lexical(tenant, query string, limit int) []Hit {
	terms := QuestionTerms(query, 8)
	type scored struct {
		document Document
		score    float64
		exact    bool
	}
	var matches []scored
	for _, d := range i.ordered {
		if d.Tenant != tenant {
			continue
		}
		textTerms := tokens(d.Text)
		present := map[string]int{}
		for _, term := range textTerms {
			present[term]++
		}
		score := 0.0
		for _, term := range terms {
			if n := present[term]; n > 0 {
				score += 2 + math.Log1p(float64(n))
				continue
			}
			for candidate := range present {
				if len(term) >= 3 && strings.Contains(candidate, term) {
					score += 0.5
					break
				}
			}
		}
		exact := strings.EqualFold(canonicalText(query), d.Collection) || strings.EqualFold(canonicalText(query), d.Text)
		if exact {
			score += 1000
		}
		if score > 0 {
			matches = append(matches, scored{document: d, score: score, exact: exact})
		}
	}
	sort.Slice(matches, func(a, b int) bool {
		if matches[a].score != matches[b].score {
			return matches[a].score > matches[b].score
		}
		return matches[a].document.ID < matches[b].document.ID
	})
	out := make([]Hit, 0, len(matches))
	seenCollections := map[string]bool{}
	for _, match := range matches {
		if seenCollections[match.document.Collection] {
			continue
		}
		seenCollections[match.document.Collection] = true
		source := LexicalSource
		if match.exact {
			source = ExactSource
		}
		out = append(out, Hit{Document: match.document, Score: match.score, Sources: []Source{source}})
		if len(out) == limit {
			break
		}
	}
	return out
}

func onePerCollection(hits []Hit, limit int) []Hit {
	out := make([]Hit, 0, min(limit, len(hits)))
	seen := map[string]bool{}
	for _, hit := range hits {
		key := hit.Document.Tenant + "\x00" + hit.Document.Collection
		if hit.Document.Collection == "" {
			key = hit.Document.ID
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, hit)
		if len(out) == limit {
			break
		}
	}
	return out
}

// Fuse uses reciprocal-rank fusion so scores from different retrieval systems
// need not share a calibration. Exact identity remains dominant.
func Fuse(rankings [][]Hit, limit int) []Hit {
	type combined struct {
		hit   Hit
		score float64
		seen  map[Source]bool
	}
	all := map[string]*combined{}
	for _, ranking := range rankings {
		// Retrieval is selecting collection candidates. Multiple matching field,
		// description or structural documents from one collection are supporting
		// evidence, not extra candidate slots or extra RRF votes.
		seenRanking := map[string]bool{}
		for rank, hit := range ranking {
			if hit.Document.ID == "" {
				continue
			}
			key := hit.Document.Tenant + "\x00" + hit.Document.Collection
			if hit.Document.Collection == "" {
				key = hit.Document.ID
			}
			if seenRanking[key] {
				continue
			}
			seenRanking[key] = true
			c := all[key]
			if c == nil {
				c = &combined{hit: hit, seen: map[Source]bool{}}
				all[key] = c
			}
			c.score += 1 / float64(60+rank+1)
			for _, source := range hit.Sources {
				c.seen[source] = true
				if source == ExactSource {
					c.score += 10
					c.hit = hit
				}
			}
		}
	}
	out := make([]Hit, 0, len(all))
	for _, c := range all {
		c.hit.Score = c.score
		c.hit.Sources = c.hit.Sources[:0]
		for _, source := range []Source{ExactSource, LexicalSource, SemanticSource} {
			if c.seen[source] {
				c.hit.Sources = append(c.hit.Sources, source)
			}
		}
		out = append(out, c.hit)
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].Score != out[b].Score {
			return out[a].Score > out[b].Score
		}
		return out[a].Document.ID < out[b].Document.ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

func tokens(s string) []string {
	seen := map[string]bool{}
	var out []string
	for _, token := range strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}) {
		if len(token) < 2 || seen[token] {
			continue
		}
		seen[token] = true
		out = append(out, token)
	}
	return out
}

// QuestionTerms supplies a bounded lexical fallback when semantic retrieval is
// disabled or behind. It is intentionally not a language model.
func QuestionTerms(question string, limit int) []string {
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
		"out": true, "all": true, "any": true,
	}
	type term struct {
		value string
		order int
	}
	var selected []term
	for order, value := range tokens(question) {
		if stop[value] || len(value) < 3 {
			continue
		}
		selected = append(selected, term{value: value, order: order})
	}
	sort.SliceStable(selected, func(i, j int) bool {
		if len(selected[i].value) != len(selected[j].value) {
			return len(selected[i].value) > len(selected[j].value)
		}
		return selected[i].order < selected[j].order
	})
	if len(selected) > limit {
		selected = selected[:limit]
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].order < selected[j].order })
	out := make([]string, len(selected))
	for i := range selected {
		out[i] = selected[i].value
	}
	return out
}
