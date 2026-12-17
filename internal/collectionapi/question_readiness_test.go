package collectionapi

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type readinessCatalog struct {
	Catalog
	read  func() (Schema, error)
	after []After
	reads int
}

func (c *readinessCatalog) Schema(_ context.Context, _ jsonprofile.Collection, after []After) (Schema, error) {
	c.reads++
	c.after = after
	return c.read()
}

func TestQuestionReadinessBoundaries(t *testing.T) {
	for _, kind := range []string{"ready", "stale", "missing", "incomplete", "error", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			c := &readinessCatalog{read: func() (Schema, error) {
				if kind == "error" {
					return Schema{}, ErrVisibility
				}
				return Schema{State: kind, Complete: kind != "incomplete", Generation: 7}, nil
			}}
			s := &Server{catalog: c}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if kind == "canceled" {
				cancel()
			}
			after := []After{{RecordID: "r", OperationID: "op"}}
			_, err := s.readyQuestionSchema(ctx, jsonprofile.Collection{}, after)
			wantReads := 1
			if kind == "canceled" {
				wantReads = 0
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			}
			if kind == "error" && !errors.Is(err, ErrVisibility) {
				t.Fatal(err)
			}
			if c.reads != wantReads || wantReads > 0 && !reflect.DeepEqual(c.after, after) {
				t.Fatal("read budget or receipt lost", c.reads)
			}
		})
	}
}

func TestQuestionProfileLagDoesNotWaitOrSpendInference(t *testing.T) {
	base, id := questionFixture(t)
	c := &readinessCatalog{Catalog: base}
	c.read = func() (Schema, error) {
		// Profiling NEVER catches up in this request. The published schema is
		// nevertheless usable; data visibility is the executor's responsibility.
		return Schema{State: "stale", Complete: true, Generation: 7, Source: "new-data", CatalogSource: base.page.Source}, nil
	}
	calls := 0
	s := questionServer(t, base, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "sum", SumField: id}), nil
	}))
	s.catalog = c
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 200 || calls != 1 || base.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
	if c.reads > 3 {
		t.Fatal("metadata polling", c.reads)
	}
}

func TestQuestionPublicationRetryClassification(t *testing.T) {
	for _, err := range []error{ErrConflict, ErrNotReady, ErrVisibility, errQuestionSchemaChanged, errQuestionPublicationRace} {
		calls := 0
		got := retryQuestionPublication(context.Background(), func() error { calls++; return err })
		want := 1
		if err == errQuestionPublicationRace {
			want = 3
		}
		if calls != want || !errors.Is(got, err) {
			t.Fatal(calls, got)
		}
	}
}

func TestDiscoveryPublicationReplayPreservesEvidence(t *testing.T) {
	for _, changedPage := range []bool{false, true} {
		base, _ := questionFixture(t)
		original := Schema{State: "ready", Complete: true, Generation: 7, Source: base.page.Source}
		prior := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}}
		known := map[string]int64{"things": 7}
		observed := map[string]Schema{"things": original}
		col := QuestionCollection{Collection: "things"}
		for _, f := range base.page.Fields {
			col.Fields = append(col.Fields, QuestionField{ID: f.ID, Path: f.Path, Arrays: f.ArrayAncestors, Types: f.Types, ExactInt64: f.ExactInt64()})
		}
		fields := map[string]QuestionCollection{"things": col}
		base.page.Generation, base.page.Source = 8, "new-cut"
		c := &readinessCatalog{Catalog: base, read: func() (Schema, error) {
			return Schema{State: "ready", Complete: true, Generation: 8, Source: "new-cut"}, nil
		}}
		s := questionServer(t, base, nil)
		s.catalog = c
		reads := 0
		s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
			reads++
			if reads == 1 {
				return prior, nil // The header advances after this page read.
			}
			page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 8}}}
			if changedPage {
				page.Collections = append(page.Collections, schemacatalog.CollectionEntry{Collection: "new-candidate", Generation: 1})
			}
			return page, nil
		})
		err := retryQuestionPublication(context.Background(), func() error {
			return s.refreshDiscoveryEvidence(context.Background(), "tenant", []DiscoverySearch{{Page: prior}}, nil, known, observed, fields)
		})
		if reads != 2 {
			t.Fatal("publication recheck not bounded", reads)
		}
		if changedPage {
			if !errors.Is(err, ErrConflict) || known["things"] != 7 || !reflect.DeepEqual(observed["things"], original) {
				t.Fatal("candidate drift adopted partial evidence", err, known, observed)
			}
		} else if err != nil || known["things"] != 8 || observed["things"].Source != "new-cut" {
			t.Fatal("compatible publication did not catch up", err, known, observed)
		}
	}
}

func TestQuestionCatchupDoesNotHideDriftOrVisibility(t *testing.T) {
	for _, change := range []string{"type", "meaning", "visibility"} {
		t.Run(change, func(t *testing.T) {
			base, id := questionFixture(t)
			meaning := &pagedMeaning{revision: 1}
			pending, waited, calls := false, false, 0
			c := &readinessCatalog{Catalog: base}
			c.read = func() (Schema, error) {
				g := Schema{State: "ready", Complete: true, Generation: base.page.Generation, Source: base.page.Source}
				if !pending {
					return g, nil
				}
				waited = true
				pending = false
				switch change {
				case "visibility":
					return Schema{}, ErrVisibility
				case "meaning":
					meaning.revision++
				case "type":
					base.page.Generation++
					base.page.Source = "changed"
					g.Generation, g.Source = base.page.Generation, base.page.Source
					for i := range base.page.Fields {
						if base.page.Fields[i].ID == id {
							base.page.Fields[i].Types = map[string]int64{"string": 1}
						}
					}
				}
				return g, nil
			}
			s := questionServer(t, base, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				calls++
				if calls > 1 {
					return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"insufficient_context"}}`), nil
				}
				pending = true
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "sum", SumField: id}), nil
			}))
			s.catalog, s.options.Meaning = c, meaning
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			if !waited || strings.Contains(w.Body.String(), `"status":"answered"`) || strings.Contains(w.Body.String(), "executed_queries") {
				t.Fatal("catch-up released an invalid answer", w.Code, w.Body.String())
			}
			if change == "type" {
				if w.Code != 200 || calls != 2 || base.executions != 0 {
					t.Fatal("field drift did not take bounded replan", w.Code, w.Body.String(), calls)
				}
			} else if w.Code != 409 || calls != 1 {
				t.Fatal("visibility/meaning became inference-retryable", w.Code, w.Body.String(), calls)
			}
		})
	}
}
