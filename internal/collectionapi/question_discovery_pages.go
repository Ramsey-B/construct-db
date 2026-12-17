package collectionapi

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"jsonstorage/internal/schemacatalog"
)

// This is a request-local working set, not catalog truncation or a cache TTL.
// Small contexts retain their existing complete representation. Dense contexts
// expose a directory of all retained inspections plus one bounded detail page.
const discoveryInspectionPageSize = 4
const discoveryInspectionWorkingBytes = 12 << 10

const discoveryInspectionPageInstructions = `inspection_pages, when present, indexes retained metadata, not a selected query scope.
Only active_inspection_page has inspection details here. Use inspection_page with
an advertised page token to view another page (including an earlier collection).
Directory edges are navigation hints, not full definitions or executable authority.
Bindings preserve literal keys, array ancestry and transforms. Scores are measured
association strength, not proof of business meaning. The default detail page uses
question-term coverage, not approval or source selection. All pages remain available.
Read relevant pages or use select/select_fields for the scoped planner's full metadata.
Missing details are NOT evidence of absence. Source-more flags mean the underlying
catalog inspection is also incomplete; these pages cover retained evidence only.
All candidates remain available. Never discard a requested hop or competing meaning.

`

type discoveryInspectionEdge struct {
	ID          string                          `json:"id"`
	Revision    int64                           `json:"revision"`
	Left        string                          `json:"left"`
	Right       string                          `json:"right"`
	Bindings    []schemacatalog.RelationBinding `json:"bindings,omitempty"`
	Description string                          `json:"description,omitempty"`
	Origin      string                          `json:"origin,omitempty"`
	Score       *float64                        `json:"association_score,omitempty"`
	Mode        string                          `json:"mode,omitempty"`
}

type discoveryInspectionPage struct {
	Page                   string                    `json:"page"`
	Collection             string                    `json:"collection"`
	Descriptions           int                       `json:"descriptions"`
	Edges                  []discoveryInspectionEdge `json:"edges"`
	SourceMoreDescriptions bool                      `json:"source_more_descriptions"`
	SourceMoreRelations    bool                      `json:"source_more_relations"`
}

func addDiscoveryInspectionPageSchema(schema map[string]any, body []byte) {
	var view struct {
		Pages []discoveryInspectionPage `json:"inspection_pages"`
	}
	if json.Unmarshal(body, &view) != nil || len(view.Pages) == 0 {
		return
	}
	decision := schema["properties"].(map[string]any)["decision"].(map[string]any)
	for _, branch := range decision["anyOf"].([]any) {
		props := branch.(map[string]any)["properties"].(map[string]any)
		if _, exists := props["page"]; exists {
			return // schema finalization is idempotent
		}
	}
	tokens := make([]string, 0, len(view.Pages))
	for _, page := range view.Pages {
		tokens = append(tokens, page.Page)
	}
	decision["anyOf"] = append(decision["anyOf"].([]any), map[string]any{
		"type": "object", "additionalProperties": false, "required": []string{"action", "page"},
		"properties": map[string]any{"action": map[string]any{"type": "string", "enum": []string{"inspection_page"}}, "page": map[string]any{"type": "string", "enum": tokens}},
	})
}

func discoveryInspectionView(meta discoveryContext) discoveryContext {
	if !meta.pageInspections || len(meta.Inspections) == 0 {
		return meta
	}
	if meta.inspectionPage == "" {
		encoded, _ := json.Marshal(meta.Inspections)
		dense := false
		for _, inspection := range meta.Inspections {
			dense = dense || len(inspection.Relations) > discoveryInspectionPageSize || len(inspection.Descriptions) > discoveryInspectionPageSize
		}
		if !dense && len(encoded) <= discoveryInspectionWorkingBytes {
			return meta
		}
	}
	// Paging must not make contradictory definitions look like a single
	// uncontested meaning. Retain the full conflict (and normal budget refusal)
	// rather than hiding one side off-screen. No trust in backend consistency.
	notes, edges := map[string]QuestionDescription{}, map[string]QuestionRelation{}
	inspections := meta.Inspections
	if meta.QueryMetadata != nil {
		inspections = append(append([]discoveryInspection(nil), inspections...), discoveryInspection{Descriptions: meta.QueryMetadata.Descriptions, Relations: meta.QueryMetadata.Relations})
	}
	for _, inspection := range inspections {
		for _, d := range inspection.Descriptions {
			if prior, ok := notes[d.ID]; ok && !reflect.DeepEqual(prior, d) {
				return meta
			}
			notes[d.ID] = d
		}
		for _, r := range inspection.Relations {
			if prior, ok := edges[r.ID]; ok && !reflect.DeepEqual(prior, r) {
				return meta
			}
			edges[r.ID] = r
		}
	}
	view := meta
	view.InspectionPages = nil
	view.Inspections = nil
	wanted := meta.inspectionPage
	if wanted == "" {
		wanted = discoveryRelevantInspectionPage(meta)
	}
	for i, inspection := range meta.Inspections {
		pages := max(1, (max(len(inspection.Relations), len(inspection.Descriptions))+discoveryInspectionPageSize-1)/discoveryInspectionPageSize)
		for p := 0; p < pages; p++ {
			start := p * discoveryInspectionPageSize
			relations := inspection.Relations[min(start, len(inspection.Relations)):min(start+discoveryInspectionPageSize, len(inspection.Relations))]
			descriptions := inspection.Descriptions[min(start, len(inspection.Descriptions)):min(start+discoveryInspectionPageSize, len(inspection.Descriptions))]
			entry := discoveryInspectionPage{Page: fmt.Sprintf("i%d:p%d", i, p), Collection: inspection.Collection,
				Descriptions: len(descriptions), Edges: []discoveryInspectionEdge{}, SourceMoreDescriptions: inspection.MoreDescriptions, SourceMoreRelations: inspection.MoreRelations}
			for _, r := range relations {
				edge := discoveryInspectionEdge{ID: r.ID, Revision: r.Revision, Left: r.Definition.Left.Collection, Right: r.Definition.Right.Collection,
					Bindings: r.Bindings, Description: r.Definition.Description, Origin: r.Origin}
				if r.Inference != nil {
					score := r.Inference.Score
					edge.Score = &score
				}
				entry.Edges = append(entry.Edges, edge)
			}
			view.InspectionPages = append(view.InspectionPages, entry)
			if entry.Page == wanted {
				page := inspection
				page.Relations, page.Descriptions = relations, descriptions
				page.RelationRefs, page.DescriptionRefs = nil, nil
				page.MoreRelations = inspection.MoreRelations || len(relations) != len(inspection.Relations)
				page.MoreDescriptions = inspection.MoreDescriptions || len(descriptions) != len(inspection.Descriptions)
				view.Inspections = []discoveryInspection{page}
				view.ActiveInspectionPage = wanted
			}
		}
	}
	return view
}

// Select a detail page, never a source or executable relationship. Use literal
// binding/description terms (not opaque IDs or overlap alone); ties keep source
// order. Tokens remain stable because the underlying pages are never reordered.
func discoveryRelevantInspectionPage(meta discoveryContext) string {
	i := len(meta.Inspections) - 1
	inspection := meta.Inspections[i]
	terms := retrievalPhraseTerms([]string{meta.Question})
	bestPage, bestScore := 0, -1
	pages := max(1, (max(len(inspection.Relations), len(inspection.Descriptions))+discoveryInspectionPageSize-1)/discoveryInspectionPageSize)
	for p := 0; p < pages; p++ {
		start := p * discoveryInspectionPageSize
		var text strings.Builder
		for _, r := range inspection.Relations[min(start, len(inspection.Relations)):min(start+discoveryInspectionPageSize, len(inspection.Relations))] {
			// Bindings include compound/constructed inputs and array ancestry.
			b, _ := json.Marshal(r.Bindings)
			text.Write(b)
			text.WriteString(" " + r.Definition.Description + " ")
		}
		for _, d := range inspection.Descriptions[min(start, len(inspection.Descriptions)):min(start+discoveryInspectionPageSize, len(inspection.Descriptions))] {
			text.WriteString(d.Text + " " + strings.Join(d.Aliases, " ") + " ")
		}
		content := strings.ToLower(text.String())
		score := 0
		for _, term := range terms {
			if strings.Contains(content, term) {
				score++
			}
		}
		if score > bestScore {
			bestPage, bestScore = p, score
		}
	}
	return fmt.Sprintf("i%d:p%d", i, bestPage)
}
