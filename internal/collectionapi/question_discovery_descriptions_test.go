package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type termMeaning struct {
	*pagedMeaning
	mode           string
	reads          int
	failInspection bool
}

func (m *termMeaning) Descriptions(ctx context.Context, tenant string, q schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error) {
	if m.failInspection && q.Limit == 8 && q.Revision == 0 {
		m.failInspection = false
		return schemacatalog.DescriptionPage{}, errors.New("transient optional inspection failure")
	}
	return m.pagedMeaning.Descriptions(ctx, tenant, q)
}

func (m *termMeaning) SearchDescriptionTerms(ctx context.Context, tenant string, q schemacatalog.DescriptionSearch, terms []string) (schemacatalog.DescriptionPage, error) {
	m.reads++
	copy := *m.pagedMeaning
	copy.notes = nil
	for _, d := range m.notes {
		if matchesDescriptionTerms(d.Text, terms) {
			copy.notes = append(copy.notes, d)
		}
	}
	page, err := copy.Descriptions(ctx, tenant, q)
	switch m.mode {
	case "paged":
		page.NextID = "next"
	case "revision":
		page.Revision++
	case "foreign":
		page.Descriptions[0].Scope.Collections = []string{"foreign"}
	case "nonmatch":
		page.Descriptions[0].Text = "Unrelated"
	case "changed":
		m.revision++
	}
	return page, err
}

func termMeaningFixture(t *testing.T) (*movingWideCatalog, *termMeaning, string) {
	t.Helper()
	base, id := wideQuestionFixture(t)
	c := &movingWideCatalog{wideQuestionCatalog: base, generation: 7}
	m := &termMeaning{pagedMeaning: &pagedMeaning{revision: 51}}
	for i := 0; i < 48; i++ {
		m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("a%03d", i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: base.page.Fields[i].ID}, Text: "Archival attribute"})
	}
	m.notes = append(m.notes,
		schemacatalog.Description{ID: "target", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Temperature measurement"},
		schemacatalog.Description{ID: "unmatched-conflict", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Actually this is pressure"})
	return c, m, id
}

func TestDiscoveryDescriptionTerms(t *testing.T) {
	if got := discoveryDescriptionTerms("Temperature temperature, Métrique, a X id 12"); !reflect.DeepEqual(got, []string{"temperature", "métrique"}) {
		t.Fatal(got)
	}
	for _, question := range []string{"a b 12", strings.Repeat("x", 129)} {
		if got := discoveryDescriptionTerms(question); got != nil {
			t.Fatal(got)
		}
	}
	var many []string
	for i := 0; i < 33; i++ {
		many = append(many, fmt.Sprintf("term%d", i))
	}
	if discoveryDescriptionTerms(strings.Join(many, " ")) != nil {
		t.Fatal("truncated term coverage")
	}
}

func TestDiscoveryDescriptionPreparation(t *testing.T) {
	for _, mode := range []string{"ready", "paged", "revision", "foreign", "nonmatch", "changed", "cancelled", "miss", "absent-field", "unsupported"} {
		t.Run(mode, func(t *testing.T) {
			c, m, id := termMeaningFixture(t)
			m.mode = mode
			s := questionServer(t, c.questionPorts, nil)
			s.catalog, s.options.Meaning = c, m
			question := "Find temperature"
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "cancelled" {
				cancel()
			}
			if mode == "miss" {
				question = "Find unmentioned"
			}
			if mode == "unsupported" {
				s.options.Meaning = m.pagedMeaning
			}
			if mode == "absent-field" {
				m.notes[48].Scope.Field = strings.Repeat("f", 64)
			}
			p, err := s.prepareDiscoveryDescriptions(ctx, "tenant", QuestionRequest{Question: question}, map[string]int64{"things": 7})
			if mode != "ready" {
				if err == nil || p != nil {
					t.Fatal("speculative incomplete evidence admitted", p, err)
				}
				return
			}
			if err != nil || len(p.metadata.Collections[0].Fields) != 1 || p.metadata.Collections[0].Fields[0].ID != id || !p.metadata.Collections[0].FieldsPartial || !descriptionSearchesComplete(p) {
				t.Fatal(p, err)
			}
			nav := p.metadata.DescriptionNavigation
			if len(nav.Searches) != 1 || len(nav.Searches[0].AnyText) != 2 || len(nav.Searches[0].DescriptionIDs) != 1 || len(p.metadata.Descriptions) != 2 || len(p.fieldEvidence) != 1 {
				t.Fatal("trace or conflicting note missing", p.metadata)
			}
		})
	}
}

func TestDiscoveryDescriptionQueryKeepsGuards(t *testing.T) {
	for _, mode := range []string{"answer", "inspection-recovery", "meaning-drift", "field-drift", "forged", "clarify"} {
		t.Run(mode, func(t *testing.T) {
			c, m, id := termMeaningFixture(t)
			m.failInspection = mode == "inspection-recovery"
			calls := 0
			s := questionServer(t, c.questionPorts, proposalFunc(func(_ context.Context, instructions string, b []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
				}
				if mode == "inspection-recovery" && calls == 2 {
					return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "things"}), nil
				}
				var meta discoveryContext
				if json.Unmarshal(b, &meta) != nil || meta.QueryMetadata == nil || meta.FieldNavigation == nil || instructions != discoveryDescriptionQueryInstructions || !strings.Contains(string(b), "Actually this is pressure") {
					t.Fatal("prose fast path or contradiction lost", string(b))
				}
				if mode == "meaning-drift" {
					m.revision++
				}
				if mode == "field-drift" {
					c.generation++
					for i := range c.page.Fields {
						if c.page.Fields[i].ID == id {
							c.page.Fields[i].Types = map[string]int64{"boolean": 1}
						}
					}
				}
				if mode == "clarify" {
					return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Temperature or pressure?"}), nil
				}
				field := id
				if mode == "forged" {
					field = strings.Repeat("f", 64)
				}
				plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: field, Op: "gt", Value: json.RawMessage("10")}}})
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
			}))
			s.catalog, s.executor, s.options.Meaning = c, c, m
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: c.generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", `{"question":"Count things with temperature above 10","discover":true,"limits":{"rows":10,"bytes":4096}}`, nil)
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			wantCalls := 2
			if mode == "inspection-recovery" || mode == "forged" {
				wantCalls = 3
			}
			if calls != wantCalls {
				t.Fatal("extra metadata-selection inference", calls)
			}
			if mode == "answer" || mode == "inspection-recovery" {
				if w.Code != 200 || out.Status != "answered" || out.DescriptionNavigation == nil || len(out.DescriptionNavigation.Searches[0].AnyText) == 0 || !out.Discovery.CombinedPlanning {
					t.Fatal(w.Code, w.Body.String())
				}
			} else if c.executions != 0 || out.Status == "answered" {
				t.Fatal("invalid fast-path answer", w.Code, w.Body.String())
			}
			if strings.Contains(mode, "drift") && w.Code != 409 {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
}

func TestDiscoveryDescriptionPrefetchKeepsCompetingFields(t *testing.T) {
	c, m, target := termMeaningFixture(t)
	other := c.page.Fields[5].ID
	m.notes = append(m.notes, schemacatalog.Description{ID: "z-alternative", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: other}, Text: "An alternative temperature measurement"})
	s := questionServer(t, c.questionPorts, nil)
	s.catalog, s.options.Meaning = c, m
	p, err := s.prepareDiscoveryDescriptions(context.Background(), "tenant", QuestionRequest{Question: "temperature"}, map[string]int64{"things": 7})
	if err != nil || p == nil || !p.fields["things"][target] || !p.fields["things"][other] || len(p.fields["things"]) != 2 {
		t.Fatal("competing fields were ranked away", p, err)
	}
}

func TestDescriptionEnumerationAfterTermPrefetch(t *testing.T) {
	c, m, _ := termMeaningFixture(t)
	s := questionServer(t, c.questionPorts, nil)
	s.catalog, s.options.Meaning = c, m
	ctx := context.Background()
	p, err := s.prepareDiscoveryDescriptions(ctx, "tenant", QuestionRequest{Question: "temperature"}, map[string]int64{"things": 7})
	if err != nil {
		t.Fatal(err)
	}
	q := QuestionDescriptionLookup{Collection: "things"}
	noExamples := func(jsonprofile.Collection, string) bool { return false }
	if err := s.loadQuestionDescriptions(ctx, "tenant", p, []QuestionDescriptionLookup{q}, p.prefetchedFields, noExamples); err != nil {
		t.Fatal("term prefetch blocked ordinary enumeration", err)
	}
	nav := p.metadata.DescriptionNavigation
	if len(nav.Searches) != 2 || nav.Searches[1].NextID == "" || descriptionSearchesComplete(p) {
		t.Fatal("enumeration continuation was not retained", nav)
	}
	if err := s.loadQuestionDescriptions(ctx, "tenant", p, []QuestionDescriptionLookup{q}, p.prefetchedFields, noExamples); err != ErrInvalid {
		t.Fatal("duplicate ordinary enumeration accepted", err)
	}
	q.AfterID = nav.Searches[1].NextID
	if err := s.loadQuestionDescriptions(ctx, "tenant", p, []QuestionDescriptionLookup{q}, p.prefetchedFields, noExamples); err != nil {
		t.Fatal("ordinary continuation blocked", err)
	}
}
