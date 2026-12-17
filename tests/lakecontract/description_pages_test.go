package lakecontract

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Real SQL coverage: literal text, scoped ID cursors, and transactional mutation
// epochs. Uses the existing isolated catalog, no hosted provider or new service.
func TestLakeDescriptionPages(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, _, _ := queueFixture(t)
	r, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const tenant = "description-pages"
	for i := 0; i < 41; i++ {
		d := schemacatalog.Description{ID: fmt.Sprintf("note-%03d", i), Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}}, Text: `Literal 50% under_score back\slash temperature`, Actor: "fixture"}
		if _, err = r.SaveDescription(ctx, tenant, 0, d); err != nil {
			t.Fatal(err)
		}
	}
	first, err := r.SearchDescriptions(ctx, tenant, schemacatalog.DescriptionSearch{Collection: "things", Text: "TEMPERATURE", Limit: 8})
	if err != nil || len(first.Descriptions) != 8 || first.NextID != "note-007" || first.Revision != 41 {
		t.Fatal(first, err)
	}
	for _, text := range []string{"50%", "under_score", `back\slash`} {
		page, e := r.SearchDescriptions(ctx, tenant, schemacatalog.DescriptionSearch{Collection: "things", Text: text, Limit: 100})
		if e != nil || len(page.Descriptions) != 41 {
			t.Fatal("literal escaping", text, len(page.Descriptions), e)
		}
	}
	for _, text := range []string{"50_", "under%score"} {
		page, e := r.SearchDescriptions(ctx, tenant, schemacatalog.DescriptionSearch{Collection: "things", Text: text, Limit: 100})
		if e != nil || len(page.Descriptions) != 0 {
			t.Fatal("wildcard interpreted", text, e)
		}
	}
	// Optional question-term union has the same literal escaping, scope, epoch
	// and stable keyset pagination semantics, without duplicate rows per match.
	termQuery := schemacatalog.DescriptionSearch{Collection: "things", Limit: 8, Revision: first.Revision}
	union, err := r.SearchDescriptionTerms(ctx, tenant, termQuery, []string{"absent", "TEMPERATURE", "under_score"})
	if err != nil || len(union.Descriptions) != 8 || union.NextID != "note-007" || union.Revision != first.Revision {
		t.Fatal("term union", union, err)
	}
	termQuery.AfterID = union.NextID
	union, err = r.SearchDescriptionTerms(ctx, tenant, termQuery, []string{"TEMPERATURE", "under_score"})
	if err != nil || len(union.Descriptions) != 8 || union.Descriptions[0].ID != "note-008" {
		t.Fatal("term cursor", union, err)
	}
	termQuery.AfterID = ""
	for _, terms := range [][]string{{"50_", "under%score"}, {"' OR true --", "unmatched"}} {
		page, e := r.SearchDescriptionTerms(ctx, tenant, termQuery, terms)
		if e != nil || len(page.Descriptions) != 0 {
			t.Fatal("term wildcard/injection", page, e)
		}
	}
	for _, terms := range [][]string{nil, {"ab"}, {"bad\x00"}, make([]string, 33)} {
		if _, e := r.SearchDescriptionTerms(ctx, tenant, termQuery, terms); !errors.Is(e, schemacatalog.ErrSearch) {
			t.Fatal("term bound", e)
		}
	}
	q := schemacatalog.DescriptionSearch{Collection: "things", Text: "temperature", Limit: 8, Revision: first.Revision, AfterID: first.NextID}
	page, err := r.SearchDescriptions(ctx, tenant, q)
	if err != nil || len(page.Descriptions) != 8 || page.Descriptions[0].ID != "note-008" {
		t.Fatal(page, err)
	}
	for _, other := range []struct{ tenant, collection string }{{"other", "things"}, {tenant, "other"}} {
		page, e := r.SearchDescriptions(ctx, other.tenant, schemacatalog.DescriptionSearch{Collection: other.collection, Limit: 8})
		if e != nil || len(page.Descriptions) != 0 {
			t.Fatal("scope leak", e)
		}
		page, e = r.SearchDescriptionTerms(ctx, other.tenant, schemacatalog.DescriptionSearch{Collection: other.collection, Limit: 8}, []string{"temperature"})
		if e != nil || len(page.Descriptions) != 0 {
			t.Fatal("term scope leak", e)
		}
	}
	other, _ := schemapg.New(db, warehouse+"-other")
	if rev, e := other.DescriptionRevision(ctx, tenant); e != nil || rev != 0 {
		t.Fatal("namespace leak", rev, e)
	}
	// Newly inserted notes invalidate an older page even if no loaded note changed.
	d, err := r.SaveDescription(ctx, tenant, 0, schemacatalog.Description{ID: "later", Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}}, Text: "Contradictory new guidance", Actor: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.SearchDescriptions(ctx, tenant, q); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("unseen insert not fenced", err)
	}
	if _, err = r.SearchDescriptionTerms(ctx, tenant, termQuery, []string{"temperature"}); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("term epoch not fenced", err)
	}
	if _, err = r.SaveDescription(ctx, tenant, 0, d); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("CAS", err)
	}
	if rev, e := r.DescriptionRevision(ctx, tenant); e != nil || rev != 42 {
		t.Fatal("failed CAS advanced epoch", rev, e)
	}
	d.Text = "Changed guidance"
	d, err = r.SaveDescription(ctx, tenant, d.Revision, d)
	if err != nil {
		t.Fatal(err)
	}
	d.Deleted = true
	d.Text = ""
	_, err = r.SaveDescription(ctx, tenant, d.Revision, d)
	if err != nil {
		t.Fatal(err)
	}
	if rev, e := r.DescriptionRevision(ctx, tenant); e != nil || rev != 44 {
		t.Fatal("edit/delete epoch", rev, e)
	}
}
