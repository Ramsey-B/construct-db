package records

import (
	"context"
	"encoding/json"
	"math"
	"sort"
	"strings"
	"unicode"
)

const retrievalVersion = "lexical-bm25-v1"
const maxCatalogResponseBytes = 256 * 1024

// Matches identify ranked seeds; Fields also includes structural context.
// Score is a lexical ranking value, never a probability or semantic confidence.
type FieldMatch struct {
	FieldID string  `json:"field_id"`
	Kind    string  `json:"kind"`
	Score   float64 `json:"score"`
}
type rankedField struct {
	field Field
	match FieldMatch
	tier  int
}

// Unicode alphanumeric runs plus camelCase/acronym boundaries. Retain the full
// run too, so both "display name" and "displayName" can retrieve displayName.
// No stemming, synonyms, values, or inferred business meaning are involved.
func lexicalTokens(text string) []string {
	var out []string
	for _, run := range strings.FieldsFunc(text, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r) }) {
		runes := []rune(run)
		start := 0
		var parts []string
		for i := 1; i < len(runes); i++ {
			previous, current := runes[i-1], runes[i]
			boundary := unicode.IsLower(previous) && unicode.IsUpper(current) ||
				unicode.IsUpper(previous) && unicode.IsUpper(current) && i+1 < len(runes) && unicode.IsLower(runes[i+1]) ||
				unicode.IsDigit(previous) != unicode.IsDigit(current) && (unicode.IsDigit(previous) || unicode.IsDigit(current))
			if boundary {
				parts = append(parts, strings.ToLower(string(runes[start:i])))
				start = i
			}
		}
		parts = append(parts, strings.ToLower(string(runes[start:])))
		out = append(out, parts...)
		if len(parts) > 1 {
			out = append(out, strings.ToLower(run))
		}
	}
	return out
}

func rankFields(ctx context.Context, fields []Field, query string) ([]rankedField, error) {
	query = strings.TrimSpace(query)
	lower := strings.ToLower(query)
	terms := map[string]bool{}
	for _, term := range lexicalTokens(query) {
		terms[term] = true
	}
	// Sort query terms so floating-point summation and tie ordering are stable.
	var queryTerms []string
	for term := range terms {
		queryTerms = append(queryTerms, term)
	}
	sort.Strings(queryTerms)
	type document struct {
		length int
		tf     map[string]int
	}
	docs := make([]document, len(fields))
	df := map[string]int{}
	total := 0
	if query != "" {
		for i, f := range fields {
			if i%64 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			tokens := []string{}
			for _, segment := range f.Segments {
				if !segment.Array {
					tokens = append(tokens, lexicalTokens(segment.Key)...)
				}
			}
			for typ, count := range f.Types {
				if count > 0 {
					tokens = append(tokens, typ)
				}
			}
			d := document{length: len(tokens), tf: map[string]int{}}
			for _, token := range tokens {
				if terms[token] {
					d.tf[token]++
				}
			}
			for token := range d.tf {
				df[token]++
			}
			docs[i] = d
			total += d.length
		}
	}
	average := float64(total) / math.Max(1, float64(len(fields)))
	var ranked []rankedField
	for i, f := range fields {
		if i%64 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		r := rankedField{field: f, match: FieldMatch{FieldID: f.FieldID, Kind: "browse"}}
		if query != "" {
			// BM25, k1=1.2, b=.75, positive smoothed Robertson IDF.
			for _, term := range queryTerms {
				tf := float64(docs[i].tf[term])
				if tf == 0 {
					continue
				}
				idf := math.Log1p((float64(len(fields)-df[term]) + .5) / (float64(df[term]) + .5))
				r.match.Score += idf * tf * 2.2 / (tf + 1.2*(.25+.75*float64(docs[i].length)/average))
			}
			switch {
			case query == f.FieldID:
				r.tier, r.match.Kind = 5, "exact_id"
			case lower == strings.ToLower(f.Path):
				r.tier, r.match.Kind = 4, "exact_path"
			default:
				if len(f.Segments) > 0 && !f.Segments[len(f.Segments)-1].Array && strings.EqualFold(query, f.Segments[len(f.Segments)-1].Key) {
					r.tier, r.match.Kind = 3, "exact_key"
				} else if r.match.Score > 0 {
					r.tier, r.match.Kind = 2, "bm25"
				} else if strings.Contains(strings.ToLower(f.Path), lower) {
					r.tier, r.match.Kind = 1, "substring"
				} else {
					continue
				}
			}
		}
		ranked = append(ranked, r)
	}
	sort.Slice(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		if a.tier != b.tier {
			return a.tier > b.tier
		}
		if a.match.Score != b.match.Score {
			return a.match.Score > b.match.Score
		}
		if a.field.RecordCount != b.field.RecordCount {
			return a.field.RecordCount > b.field.RecordCount
		}
		if a.field.Path != b.field.Path {
			return a.field.Path < b.field.Path
		}
		return a.field.FieldID < b.field.FieldID
	})
	return ranked, ctx.Err()
}

func retrieveFields(ctx context.Context, out Catalog, query string, limit int) (Catalog, error) {
	return retrieveSeededFields(ctx, out, query, limit, nil)
}

// Explicitly bound description fields precede lexical seeds, using the same
// bounded structural expansion. This is internal planner retrieval, not an
// unscoped alias added to ordinary field search.
func retrieveSeededFields(ctx context.Context, out Catalog, query string, limit int, seeds []string) (Catalog, error) {
	all := out.Fields
	ranked, err := rankFields(ctx, all, query)
	if err != nil {
		return Catalog{}, err
	}
	if len(seeds) > 0 {
		byID := map[string]Field{}
		for _, f := range all {
			byID[f.FieldID] = f
		}
		seen := map[string]bool{}
		withSeeds := []rankedField{}
		for _, id := range seeds {
			f, ok := byID[id]
			if !ok {
				return Catalog{}, problem("unknown_field", "description field is no longer in the catalog")
			}
			if seen[id] {
				continue
			}
			seen[id] = true
			withSeeds = append(withSeeds, rankedField{field: f, match: FieldMatch{FieldID: id, Kind: "description"}})
		}
		for _, r := range ranked {
			if !seen[r.field.FieldID] {
				withSeeds = append(withSeeds, r)
			}
		}
		ranked = withSeeds
	}
	out.Fields = []Field{}
	out.Matches = nil
	out.RetrievalVersion = retrievalVersion
	out.HasMore = len(ranked) > limit
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}
	byID := map[string]Field{}
	for _, f := range all {
		byID[f.FieldID] = f
	}
	selected, groups := map[string]bool{}, map[string]bool{}
	// Reserve a conservative envelope for metadata, array syntax, and commas.
	used := 1024
	add := func(f Field, match *FieldMatch) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		bundle := []Field{}
		seen := map[string]bool{}
		for !selected[f.FieldID] {
			if seen[f.FieldID] {
				out.HasMore = true
				return nil
			}
			seen[f.FieldID] = true
			bundle = append(bundle, f)
			if f.ParentArrayID == "" {
				break
			}
			var ok bool
			f, ok = byID[f.ParentArrayID]
			if !ok {
				out.HasMore = true
				return nil
			}
		}
		cost := 0
		for _, card := range bundle {
			raw, err := json.Marshal(card)
			if err != nil {
				return err
			}
			cost += len(raw) + 1
		}
		if match != nil {
			raw, err := json.Marshal(match)
			if err != nil {
				return err
			}
			cost += len(raw) + 1
		}
		if len(out.Fields)+len(bundle) > 200 || used+cost > maxCatalogResponseBytes {
			out.HasMore = true
			return nil
		}
		used += cost
		for _, card := range bundle {
			out.Fields = append(out.Fields, card)
			selected[card.FieldID] = true
			if card.ParentArrayID != "" {
				groups[card.ParentArrayID] = true
			}
			if card.Types["array"] > 0 {
				groups[card.FieldID] = true
			}
		}
		if match != nil {
			out.Matches = append(out.Matches, *match)
		}
		return nil
	}
	for _, r := range ranked {
		if err := add(r.field, &r.match); err != nil {
			return Catalog{}, err
		}
	}
	// Expand only the seed groups and their ancestry, never recursively discover
	// new sibling arrays. All cards keep cohort-specific IDs and complete ancestry.
	seedGroups := map[string]bool{}
	for id := range groups {
		seedGroups[id] = true
	}
	for _, f := range all {
		if selected[f.FieldID] {
			continue
		}
		if seedGroups[f.FieldID] || seedGroups[f.ParentArrayID] {
			if err := add(f, nil); err != nil {
				return Catalog{}, err
			}
		}
	}
	return out, ctx.Err()
}
