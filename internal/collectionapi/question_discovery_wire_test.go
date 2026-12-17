package collectionapi

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestDiscoveryWireMeaningReferences(t *testing.T) {
	r := QuestionRelation{ID: "edge", Revision: 2, Definition: schemacatalog.RelationDefinition{
		Left:        schemacatalog.RelationEndpoint{Collection: "a", Generation: 1},
		Right:       schemacatalog.RelationEndpoint{Collection: "b", Generation: 3},
		Pairs:       []schemacatalog.RelationPair{{Left: strings.Repeat("a", 64), Right: strings.Repeat("b", 64), Type: "string"}},
		Description: strings.Repeat("a compound relationship; ", 10),
	}}
	d := QuestionDescription{ID: "note", Revision: 4, Scope: schemacatalog.DescriptionScope{Collections: []string{"a", "b"}}, Text: strings.Repeat("Scoped meaning. ", 30)}
	for _, combined := range []bool{false, true} {
		t.Run(map[bool]string{false: "inspection-only", true: "combined"}[combined], func(t *testing.T) {
			meta := discoveryContext{Version: discoveryVersion, Question: "original question", Inspections: []discoveryInspection{
				{Collection: "a", Relations: []QuestionRelation{r}, Descriptions: []QuestionDescription{d}},
				{Collection: "b", Relations: []QuestionRelation{r}, Descriptions: []QuestionDescription{d}, MoreRelations: true, MoreDescriptions: true, RelatedCollections: []schemacatalog.CollectionEntry{{Collection: "a", Generation: 1}}},
			}}
			if combined {
				meta.QueryMetadata = &QuestionContext{Relations: []QuestionRelation{r}, Descriptions: []QuestionDescription{d}}
			}
			before, _ := json.Marshal(meta)
			wire, err := marshalDiscoveryContext(meta)
			if err != nil || len(wire) >= len(before) {
				t.Fatal("no lossless savings", len(before), len(wire), err)
			}
			after, _ := json.Marshal(meta)
			if string(before) != string(after) || len(meta.Inspections[1].Relations) != 1 {
				t.Fatal("wire compaction mutated retained evidence")
			}
			var got discoveryContext
			if err := json.Unmarshal(wire, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(meta.QueryMetadata, got.QueryMetadata) || got.Question != meta.Question || !got.Inspections[1].MoreRelations || !got.Inspections[1].MoreDescriptions || !reflect.DeepEqual(meta.Inspections[1].RelatedCollections, got.Inspections[1].RelatedCollections) {
				t.Fatal("nonredundant metadata changed")
			}
			relations := map[discoveryMeaningRef]QuestionRelation{}
			notes := map[discoveryMeaningRef]QuestionDescription{}
			if combined {
				relations[discoveryMeaningRef{r.ID, r.Revision}] = r
				notes[discoveryMeaningRef{d.ID, d.Revision}] = d
			}
			for _, inspection := range got.Inspections {
				resolvedR := append([]QuestionRelation(nil), inspection.Relations...)
				resolvedD := append([]QuestionDescription(nil), inspection.Descriptions...)
				for _, full := range inspection.Relations {
					relations[discoveryMeaningRef{full.ID, full.Revision}] = full
				}
				for _, full := range inspection.Descriptions {
					notes[discoveryMeaningRef{full.ID, full.Revision}] = full
				}
				for _, ref := range inspection.RelationRefs {
					full, ok := relations[ref]
					if !ok {
						t.Fatal("dangling relation reference")
					}
					resolvedR = append(resolvedR, full)
				}
				for _, ref := range inspection.DescriptionRefs {
					full, ok := notes[ref]
					if !ok {
						t.Fatal("dangling note reference")
					}
					resolvedD = append(resolvedD, full)
				}
				if !reflect.DeepEqual(resolvedR, []QuestionRelation{r}) || !reflect.DeepEqual(resolvedD, []QuestionDescription{d}) {
					t.Fatal("meaning lost on reconstruction")
				}
			}
			// No cross-request cache: the same definition in a fresh request
			// must remain complete, regardless of earlier serialization.
			fresh, _ := marshalDiscoveryContext(discoveryContext{Inspections: meta.Inspections[:1]})
			if strings.Contains(string(fresh), "_refs") {
				t.Fatal("cross-request reference")
			}
		})
	}
}

func TestDiscoveryWirePreservesConflictsAndRevisions(t *testing.T) {
	for _, sameRevision := range []bool{false, true} {
		r1 := QuestionRelation{ID: "edge", Revision: 1, Definition: schemacatalog.RelationDefinition{Description: "first"}}
		r2 := r1
		r2.Definition.Description = "contradictory"
		d1 := QuestionDescription{ID: "note", Revision: 1, Text: "first"}
		d2 := d1
		d2.Text = "contradictory"
		if !sameRevision {
			r2.Revision++
			d2.Revision++
		}
		meta := discoveryContext{QueryMetadata: &QuestionContext{Relations: []QuestionRelation{r1}, Descriptions: []QuestionDescription{d1}}, Inspections: []discoveryInspection{
			{Relations: []QuestionRelation{r2}, Descriptions: []QuestionDescription{d2}},
		}}
		wire, err := marshalDiscoveryContext(meta)
		if err != nil {
			t.Fatal(err)
		}
		var got discoveryContext
		if json.Unmarshal(wire, &got) != nil || !reflect.DeepEqual(got.QueryMetadata, meta.QueryMetadata) || !reflect.DeepEqual(got.Inspections[0].Relations, meta.Inspections[0].Relations) || !reflect.DeepEqual(got.Inspections[0].Descriptions, meta.Inspections[0].Descriptions) || len(got.Inspections[0].RelationRefs) != 0 || len(got.Inspections[0].DescriptionRefs) != 0 {
			t.Fatal("hidden conflicting meaning", string(wire))
		}
	}
}

func TestDiscoveryWireLaterConflictPreventsEarlierReferences(t *testing.T) {
	r := QuestionRelation{ID: "edge", Revision: 1}
	d := QuestionDescription{ID: "note", Revision: 1, Text: "original"}
	conflictR, conflictD := r, d
	conflictR.Definition.Description = "conflict"
	conflictD.Text = "conflict"
	meta := discoveryContext{Inspections: []discoveryInspection{
		{Relations: []QuestionRelation{r}, Descriptions: []QuestionDescription{d}},
		{Relations: []QuestionRelation{r}, Descriptions: []QuestionDescription{d}},
		{Relations: []QuestionRelation{conflictR}, Descriptions: []QuestionDescription{conflictD}},
	}}
	wire, err := marshalDiscoveryContext(meta)
	if err != nil {
		t.Fatal(err)
	}
	var got discoveryContext
	if json.Unmarshal(wire, &got) != nil {
		t.Fatal("decode")
	}
	for i, inspection := range got.Inspections {
		if len(inspection.RelationRefs)+len(inspection.DescriptionRefs) != 0 || !reflect.DeepEqual(inspection.Relations, meta.Inspections[i].Relations) || !reflect.DeepEqual(inspection.Descriptions, meta.Inspections[i].Descriptions) {
			t.Fatal("ambiguous definition referenced instead of retained", i)
		}
	}
}
