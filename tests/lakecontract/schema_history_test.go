package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Catalog-only history qualification, separate from the default-ingestion tests
// in TestLakeFieldRangeIngestion. No production default/resource limit is raised.
func TestLakeSchemaHistoryWide(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated metadata database")
	}
	db := queueControl(t)
	ctx := context.Background()
	namespace := fmt.Sprintf("schema-history-%d", time.Now().UnixNano())
	repo, err := schemapg.New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "synthetic", CollectionID: "wide"}
	limits := jsonprofile.DefaultLimits()
	limits.Fields = 1024
	limits.MetadataBytes = 2 << 20
	profile := func(snapshot string, numeric bool) jsonprofile.Summary {
		p, e := jsonprofile.New(jsonprofile.Source{Collection: c, Slice: "test", Snapshot: snapshot}, limits)
		if e != nil {
			t.Fatal(e)
		}
		m := map[string]any{}
		for i := 0; i < 512; i++ {
			if numeric {
				m[fmt.Sprintf("field%04d", i)] = i
			} else {
				m[fmt.Sprintf("field%04d", i)] = "replacement"
			}
		}
		b, _ := json.Marshal(m)
		if e = p.Observe(b); e != nil || !p.Summary().Complete {
			t.Fatal("component fixture budget", e)
		}
		return p.SummaryWithExamples()
	}
	old, err := repo.Replace(ctx, 0, profile("old", true))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, e := repo.RetainGeneration(ctx, c, old.Revision, time.Time{})
			errs <- e
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal("concurrent retention", e)
		}
	}
	var versions, fields int
	if err = db.QueryRowContext(ctx, `SELECT count(*),(SELECT count(*) FROM json_schema.history_fields f JOIN json_schema.history h ON h.id=f.generation_id WHERE h.namespace=$1) FROM json_schema.history WHERE namespace=$1`, namespace).Scan(&versions, &fields); err != nil || versions != 1 || fields != 513 {
		t.Fatal("shared immutable index", versions, fields, err)
	}
	if _, err = repo.Replace(ctx, old.Revision, profile("new", false)); err != nil {
		t.Fatal(err)
	}
	if _, _, err = repo.RetainGeneration(ctx, c, old.Revision, time.Time{}); err != schemacatalog.ErrConflict {
		t.Fatal("retained stale current revision", err)
	}
	cursor := ""
	found := 0
	for i := 0; i < 100; i++ {
		page, e := repo.SearchGeneration(ctx, c, schemacatalog.Search{Revision: old.Revision, Limit: 16, AfterPath: cursor, Type: "number"})
		if e != nil {
			t.Fatal(e)
		}
		for _, f := range page.Fields {
			if f.Types["number"] != 1 || f.Examples != nil {
				t.Fatal("old field meaning/visibility changed")
			}
			found++
		}
		if page.NextPath == "" {
			break
		}
		if page.NextPath <= cursor {
			t.Fatal("cursor")
		}
		cursor = page.NextPath
	}
	if found != 512 {
		t.Fatal("metadata truncated", found)
	}
	id := old.Profile.Fields[len(old.Profile.Fields)-1].ID
	g, err := repo.LookupGeneration(ctx, c, old.Revision, []string{id})
	if err != nil || len(g.Profile.Fields) != 1 || !g.Profile.Fields[0].ExactInt64() || g.Profile.Source.Snapshot != "old" {
		t.Fatal("exact historical lookup", err)
	}
	if _, err = repo.LookupGeneration(ctx, c, old.Revision, []string{"absent"}); err != schemacatalog.ErrField {
		t.Fatal("missing historical field", err)
	}
	other, _ := schemapg.New(db, namespace+"-other")
	if _, err = other.LookupGeneration(ctx, c, old.Revision, []string{id}); err != schemacatalog.ErrHistoryExpired {
		t.Fatal("namespace isolation", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.history SET until_at=clock_timestamp()-interval '1 second' WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.LookupGeneration(ctx, c, old.Revision, []string{id}); err != schemacatalog.ErrHistoryExpired {
		t.Fatal("expired metadata fell back", err)
	}
	if err = repo.PruneGenerations(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.history_fields f JOIN json_schema.history h ON h.id=f.generation_id WHERE h.namespace=$1`, namespace).Scan(&fields); err != nil || fields != 0 {
		t.Fatal("field cleanup", fields, err)
	}
	if g, err = repo.Header(ctx, c); err != nil || g.Revision != 2 {
		t.Fatal("current catalog damaged", err)
	}
	t.Log("512-field catalog component: eight concurrent holders share one immutable generation; exact lookup, paging, isolation, expiry and cleanup pass; ingestion evidence is separate")
}
