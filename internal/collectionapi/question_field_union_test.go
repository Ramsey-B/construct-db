package collectionapi

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type unionPreparationCatalog struct {
	*preparationCatalog
	mode string
}

func (c *unionPreparationCatalog) FieldsAnyText(_ context.Context, col jsonprofile.Collection, generation int64, terms []string, limit int) (FieldPage, error) {
	c.reads++
	if generation != c.generation {
		return FieldPage{}, ErrConflict
	}
	out := FieldPage{Generation: generation, Source: fmt.Sprint(generation), CoverageComplete: true}
	if col.CollectionID == "things" || c.changed {
		for _, f := range c.page.Fields {
			for _, term := range terms {
				if strings.Contains(strings.ToLower(f.Path), strings.ToLower(term)) {
					if len(out.Fields) == limit {
						out.NextPath = out.Fields[limit-1].Path
						return out, nil
					}
					out.Fields = append(out.Fields, f)
					break
				}
			}
		}
	}
	switch c.mode {
	case "partial":
		out.NextPath = "next"
	case "source":
		out.Source = "foreign"
	case "unrelated":
		out.Fields = append(out.Fields, c.page.Fields[0])
	}
	return out, nil
}

func TestDiscoveryUnionPreservesAllCandidateEvidence(t *testing.T) {
	for _, mode := range []string{"ready", "changed-unused", "partial", "source", "unrelated", "missing-term"} {
		t.Run(mode, func(t *testing.T) {
			base, _ := wideQuestionFixture(t)
			c := &unionPreparationCatalog{preparationCatalog: &preparationCatalog{movingWideCatalog: &movingWideCatalog{wideQuestionCatalog: base, generation: 7}}, mode: mode}
			s := questionServer(t, base.questionPorts, nil)
			s.catalog = c
			known := map[string]int64{"things": 7}
			for i := 0; i < 10; i++ {
				known[fmt.Sprintf("other%d", i)] = 7
			}
			question := "Compare zzReadings and zReadings"
			if mode == "missing-term" {
				question += " absentCode"
			}
			p, err := s.prepareDiscoveryFields(context.Background(), "tenant", QuestionRequest{Question: question}, known)
			if mode != "ready" && mode != "changed-unused" {
				if err == nil || p != nil {
					t.Fatal("unsafe union admitted")
				}
				return
			}
			if err != nil || c.reads != 11 || len(p.fieldEvidence) != 11 || len(p.prefetchedFields.Searches) != 11 {
				t.Fatal(p, err, c.reads)
			}
			for _, e := range p.fieldEvidence {
				if len(e.anyText) != 2 {
					t.Fatal("union evidence lost")
				}
			}
			c.generation++
			c.changed = mode == "changed-unused"
			err = s.checkFieldMetadata(context.Background(), "tenant", p)
			if c.changed {
				if !errors.Is(err, errQuestionSchemaChanged) {
					t.Fatal("unused negative union not replayed", err)
				}
			} else if err != nil {
				t.Fatal("compatible union rejected", err)
			}
		})
	}
}
