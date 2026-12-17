package collectionapi

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type preparationCatalog struct {
	*movingWideCatalog
	reads   int
	changed bool
}

func (c *preparationCatalog) Fields(ctx context.Context, col jsonprofile.Collection, q FieldSearch) (FieldPage, error) {
	c.reads++
	if col.CollectionID != "things" {
		col.CollectionID = "related"
		if c.changed {
			col.CollectionID = "things"
		}
	}
	return c.movingWideCatalog.Fields(ctx, col, q)
}

func TestDiscoveryPreparationCandidateBudgetIsNotExecutionScope(t *testing.T) {
	for _, mode := range []string{"complete", "too-many-searches", "too-many-candidates", "changed-unused-page"} {
		t.Run(mode, func(t *testing.T) {
			base, _ := wideQuestionFixture(t)
			catalog := &preparationCatalog{movingWideCatalog: &movingWideCatalog{wideQuestionCatalog: base, generation: 7}}
			s := questionServer(t, base.questionPorts, nil)
			s.catalog = catalog
			known := map[string]int64{"things": 7}
			count := 10
			if mode == "too-many-candidates" {
				count = 20
			}
			for i := 0; i < count; i++ {
				known[fmt.Sprintf("other%02d", i)] = 7
			}
			question := "Find zzReadings"
			if mode == "too-many-searches" {
				question = "Compare zzReadings and zReadings"
			}
			p, err := s.prepareDiscoveryFields(context.Background(), "tenant", QuestionRequest{Question: question}, known)
			if mode == "too-many-searches" || mode == "too-many-candidates" {
				if err == nil || p != nil || catalog.reads > 20 {
					t.Fatal("unbounded or partial preparation admitted", p, err, catalog.reads)
				}
				return
			}
			if err != nil || len(p.metadata.Collections) != 11 || len(p.fieldEvidence) != 11 || catalog.reads != 11 {
				t.Fatal("bounded candidate preparation failed", p, err, catalog.reads)
			}
			if s.questionPolicy().MaxCollections != 8 {
				t.Fatal("preparation enlarged selected scope")
			}
			catalog.generation++
			catalog.changed = mode == "changed-unused-page"
			err = s.checkFieldMetadata(context.Background(), "tenant", p)
			if catalog.changed {
				if !errors.Is(err, errQuestionSchemaChanged) {
					t.Fatal("unused negative-page evidence was not replayed", err)
				}
			} else if err != nil {
				t.Fatal("compatible candidate publications blocked", err)
			}
		})
	}
}

func TestDiscoveryDescriptionPreparationBeyondSelectedScope(t *testing.T) {
	catalog, meaning, id := termMeaningFixture(t)
	s := questionServer(t, catalog.questionPorts, nil)
	s.catalog, s.options.Meaning = catalog, meaning
	known := map[string]int64{"things": 7}
	for i := 0; i < 8; i++ {
		known[fmt.Sprintf("other%02d", i)] = 7
	}
	p, err := s.prepareDiscoveryDescriptions(context.Background(), "tenant", QuestionRequest{Question: "Find temperature"}, known)
	if err != nil || len(p.metadata.Collections) != 9 || !p.fields["things"][id] || len(p.metadata.Descriptions) != 2 || !descriptionSearchesComplete(p) {
		t.Fatal("candidate preparation lost all-match/conflicting-note evidence", p, err)
	}
	if s.questionPolicy().MaxCollections != 8 {
		t.Fatal("preparation changed execution policy")
	}
	meaning.revision++
	if err := s.checkFieldMetadata(context.Background(), "tenant", p); err == nil {
		t.Fatal("meaning drift accepted")
	}
}
