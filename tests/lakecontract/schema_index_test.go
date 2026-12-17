package lakecontract

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Fail the field insert after the header CAS/delete have run in a real PG
// transaction. No trigger, schema permission change or global database fault.
type schemaFaultConnector struct {
	driver.Connector
	beforeFieldRead func()
}
type schemaFaultConn struct {
	driver.Conn
	beforeFieldRead func()
}

func (c schemaFaultConnector) Connect(ctx context.Context) (driver.Conn, error) {
	x, e := c.Connector.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return schemaFaultConn{x, c.beforeFieldRead}, nil
}
func (c schemaFaultConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
}
func (c schemaFaultConn) QueryContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	if c.beforeFieldRead != nil && strings.HasPrefix(q, "SELECT field FROM json_schema.fields") {
		c.beforeFieldRead()
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, a)
}
func (c schemaFaultConn) ExecContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	if strings.HasPrefix(q, "INSERT INTO json_schema.fields") {
		return nil, errors.New("injected schema index publication failure")
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, a)
}
func (c schemaFaultConn) CheckNamedValue(v *driver.NamedValue) error {
	if x, ok := c.Conn.(driver.NamedValueChecker); ok {
		return x.CheckNamedValue(v)
	}
	return driver.ErrSkip
}

func TestLakeSchemaIndexedCatalog(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db := queueControl(t)
	namespace := fmt.Sprintf("schema-index-%d", time.Now().UnixNano())
	repo, err := schemapg.New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "indexed-tenant", CollectionID: "generic"}
	profile := func(snapshot string, doc any) jsonprofile.Summary {
		t.Helper()
		l := jsonprofile.DefaultLimits()
		l.Fields = 2048
		l.SketchEntries = 16
		l.MetadataBytes = 4 << 20
		l.PathBytes = 4096
		p, e := jsonprofile.New(jsonprofile.Source{Collection: c, Slice: "current", Snapshot: snapshot}, l)
		if e != nil {
			t.Fatal(e)
		}
		b, e := json.Marshal(doc)
		if e != nil {
			t.Fatal(e)
		}
		if e = p.Observe(b); e != nil {
			t.Fatal(e)
		}
		out := p.Summary()
		if !out.Complete {
			t.Fatal(out.Reasons)
		}
		return out
	}
	doc := map[string]any{"literal%_\\": true, "Äpfel": true, strings.Repeat("long", 750) + "a": 1, strings.Repeat("long", 750) + "b": 2}
	for i := 0; i < 600; i++ {
		doc[fmt.Sprintf("Field%04d", i)] = i
	}
	p := profile("first", doc)
	g, err := repo.Replace(ctx, 0, p)
	if err != nil {
		t.Fatal(err)
	}
	h, err := repo.Header(ctx, c)
	if err != nil || len(h.Profile.Fields) != 0 || h.Revision != g.Revision {
		t.Fatal(h, err)
	}
	// Old indexed generations cannot expose absent v3 cardinality as zero-valued
	// current evidence. Header inspection still supports explicit stale status.
	legacyHeader := h.Profile
	legacyHeader.Version = jsonprofile.NumericVersion
	oldHeader, _ := json.Marshal(legacyHeader)
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET header=$4 WHERE namespace=$1 AND tenant=$2 AND collection=$3`, namespace, c.TenantID, c.CollectionID, oldHeader); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Search(ctx, c, schemacatalog.Search{Revision: g.Revision, Limit: 1}); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("old cardinality metadata exposed", err)
	}
	currentHeader, _ := json.Marshal(h.Profile)
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET header=$4 WHERE namespace=$1 AND tenant=$2 AND collection=$3`, namespace, c.TenantID, c.CollectionID, currentHeader); err != nil {
		t.Fatal(err)
	}
	for _, s := range []schemacatalog.Search{
		{Text: ""}, {Text: "fIELd05", Type: "number"}, {Text: "%_"}, {Text: `\`}, {Text: "äPFEL"}, {Text: "missing"}, {Type: "boolean"}, {Text: "long"},
	} {
		s.Revision = g.Revision
		s.Limit = 17
		var want []jsonprofile.Field
		for _, f := range p.Fields {
			if strings.Contains(strings.ToLower(f.Path), strings.ToLower(s.Text)) && (s.Type == "" || f.Types[s.Type] > 0) {
				want = append(want, f)
			}
		}
		var got []jsonprofile.Field
		for {
			page, e := repo.Search(ctx, c, s)
			if e != nil {
				t.Fatal(s, e)
			}
			if len(page.Header.Profile.Fields) != 0 || len(page.Fields) > s.Limit {
				t.Fatal("unbounded page", page)
			}
			got = append(got, page.Fields...)
			if page.NextPath == "" {
				break
			}
			if page.NextPath <= s.AfterPath {
				t.Fatal("cursor failed to progress")
			}
			s.AfterPath = page.NextPath
		}
		gotJSON, _ := json.Marshal(got)
		wantJSON, _ := json.Marshal(want)
		if string(gotJSON) != string(wantJSON) {
			t.Fatalf("indexed search differs from independent substring/type oracle: %+v got %d want %d", s, len(got), len(want))
		}
	}
	id := p.Fields[len(p.Fields)-1].ID
	selected, err := repo.Lookup(ctx, c, g.Revision, []string{id, id})
	if err != nil || len(selected.Profile.Fields) != 1 || selected.Profile.Fields[0].ID != id {
		t.Fatal(selected, err)
	}
	if _, err = repo.Lookup(ctx, c, g.Revision, []string{id, "invented"}); !errors.Is(err, schemacatalog.ErrField) {
		t.Fatal(err)
	}
	other := c
	other.TenantID = "other"
	if _, err = repo.Header(ctx, other); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("tenant leak", err)
	}
	otherRepo, _ := schemapg.New(db, namespace+"-other")
	if _, err = otherRepo.Lookup(ctx, c, 0, []string{id}); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("namespace leak", err)
	}
	// Poison only the retained rebuild payload: bounded request reads must not
	// deserialize or fall back to it. Restore before worker/migration checks.
	encoded, _ := json.Marshal(p)
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET profile=$2 WHERE namespace=$1`, namespace, []byte("invalid-json")); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Header(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Search(ctx, c, schemacatalog.Search{Revision: g.Revision, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Lookup(ctx, c, g.Revision, []string{id}); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET profile=$2 WHERE namespace=$1`, namespace, encoded); err != nil {
		t.Fatal(err)
	}

	// Forced failure between header publication and field insertion rolls back all.
	config, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	faultDB := sql.OpenDB(schemaFaultConnector{Connector: stdlib.GetConnector(*config)})
	defer faultDB.Close()
	faultRepo, _ := schemapg.New(faultDB, namespace)
	next := profile("next", map[string]any{"new": true})
	if _, err = faultRepo.Replace(ctx, g.Revision, next); err == nil {
		t.Fatal("fault did not fire")
	}
	if h, err = repo.Header(ctx, c); err != nil || h.Revision != g.Revision {
		t.Fatal("partial publication", h, err)
	}
	if _, err = repo.Lookup(ctx, c, g.Revision, []string{id}); err != nil {
		t.Fatal("old fields lost", err)
	}

	// Simulate legacy metadata without indexed rows. Worker Load backfills the
	// same generation; endpoints refuse until the atomic index exists.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.fields WHERE catalog_id IN (SELECT catalog_id FROM json_schema.current WHERE namespace=$1)`, namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE json_schema.current SET header=NULL WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Header(ctx, c); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal(err)
	}
	if _, err = repo.Load(ctx, c); err != nil {
		t.Fatal(err)
	}
	if selected, err = repo.Lookup(ctx, c, g.Revision, []string{id}); err != nil || selected.Revision != g.Revision {
		t.Fatal(selected, err)
	}

	g2, err := repo.Replace(ctx, g.Revision, next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Replace(ctx, g.Revision, p); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale writer", err)
	}
	if _, err = repo.Search(ctx, c, schemacatalog.Search{Revision: g.Revision, Limit: 1}); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale cursor", err)
	}
	if _, err = repo.Lookup(ctx, c, g2.Revision, []string{id}); !errors.Is(err, schemacatalog.ErrField) {
		t.Fatal("retired field", err)
	}

	// Concurrent publication cannot mix a header with another generation's fields.
	a := profile("string", map[string]any{"marker": "x"})
	b := profile("boolean", map[string]any{"marker": true})
	g, err = repo.Replace(ctx, g2.Revision, a)
	if err != nil {
		t.Fatal(err)
	}
	marker := ""
	for _, f := range a.Fields {
		if f.Path == `$["marker"]` {
			marker = f.ID
		}
	}
	// Deterministically publish after Lookup read its header but before it reads
	// fields. MVCC must preserve the old field set without blocking the writer.
	oldRevision := g.Revision
	readDB := sql.OpenDB(schemaFaultConnector{Connector: stdlib.GetConnector(*config), beforeFieldRead: func() {
		g, err = repo.Replace(ctx, g.Revision, b)
		if err != nil {
			t.Fatal(err)
		}
	}})
	readRepo, _ := schemapg.New(readDB, namespace)
	held, err := readRepo.Lookup(ctx, c, oldRevision, []string{marker})
	readDB.Close()
	if err != nil || held.Revision != oldRevision || len(held.Profile.Fields) != 1 || held.Profile.Fields[0].Types["string"] != 1 {
		t.Fatal("mid-read publication mixed generations", held, err)
	}
	errs := make(chan error, 5)
	var wg sync.WaitGroup
	for j := 0; j < 4; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				x, e := repo.Lookup(ctx, c, 0, []string{marker})
				if e != nil {
					errs <- e
					return
				}
				if len(x.Profile.Fields) != 1 || x.Profile.Fields[0].Types[x.Profile.Source.Snapshot] != 1 {
					errs <- errors.New("mixed schema generation")
					return
				}
			}
		}()
	}
	for i := 0; i < 12; i++ {
		p := b
		if i%2 != 0 {
			p = a
		}
		g, err = repo.Replace(ctx, g.Revision, p)
		if err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	t.Logf("indexed catalog: %d inferred fields; literal/unicode/long-path oracle pages, bounded ID reads, isolation, rollback, migration, stale fences and 160 concurrent reads across 12 publications passed; namespace=%s", len(p.Fields), namespace)
}
