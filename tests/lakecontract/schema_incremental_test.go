package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

type schemaCountSource struct {
	schemacatalog.Source
	raw, inventory          int
	metadata, metadataPages int
}
type schemaCountSnapshot struct {
	schemacatalog.PartitionSnapshot
	owner *schemaCountSource
}

func (s *schemaCountSource) Open(ctx context.Context, c jsonprofile.Collection) (schemacatalog.Snapshot, error) {
	snap, e := s.Source.Open(ctx, c)
	if e != nil {
		return nil, e
	}
	return &schemaCountSnapshot{snap.(schemacatalog.PartitionSnapshot), s}, nil
}
func (s *schemaCountSnapshot) Inventory(ctx context.Context, limit int64) ([]schemacatalog.Partition, bool, error) {
	p, ok, e := s.PartitionSnapshot.Inventory(ctx, limit)
	s.owner.inventory++
	return p, ok, e
}
func (s *schemaCountSnapshot) InventoryPage(ctx context.Context, cursor string, limit int) (schemacatalog.InventoryPage, error) {
	// Exercise durable page boundaries using a small real bucket fixture. The
	// production adapter permits larger metadata pages independently of raw pages.
	if limit > 128 {
		limit = 128
	}
	p, e := s.PartitionSnapshot.(schemacatalog.InventorySnapshot).InventoryPage(ctx, cursor, limit)
	s.owner.metadata += len(p.Records)
	s.owner.metadataPages++
	return p, e
}
func (s *schemaCountSnapshot) Page(ctx context.Context, p schemacatalog.Partition, cursor string, limit int) (schemacatalog.RecordPage, error) {
	page, e := s.PartitionSnapshot.Page(ctx, p, cursor, limit)
	s.owner.raw += len(page.Records)
	return page, e
}

type schemaReplyLoss struct {
	*schemapg.Repository
	fail          bool
	failInventory bool
}

func (r *schemaReplyLoss) SaveInventory(ctx context.Context, expected int64, c schemacatalog.InventoryCheckpoint) (schemacatalog.InventoryCheckpoint, error) {
	v, e := r.Repository.SaveInventory(ctx, expected, c)
	if e == nil && r.failInventory {
		r.failInventory = false
		return schemacatalog.InventoryCheckpoint{}, errors.New("injected inventory response loss")
	}
	return v, e
}

func (r *schemaReplyLoss) SaveCheckpoint(ctx context.Context, expected int64, c schemacatalog.Checkpoint) (schemacatalog.Checkpoint, error) {
	v, e := r.Repository.SaveCheckpoint(ctx, expected, c)
	if e == nil && r.fail {
		r.fail = false
		return schemacatalog.Checkpoint{}, errors.New("injected checkpoint response loss")
	}
	return v, e
}

func TestLakeIncrementalSchema(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	var ids0, ids1 []string
	for i := 0; len(ids0) < 129 || len(ids1) < 8; i++ {
		id := fmt.Sprintf("incremental-%05d", i)
		p := schemacatalog.RecordPartition(id)
		if p == "0" && len(ids0) < 129 {
			ids0 = append(ids0, id)
		}
		if p == "1" && len(ids1) < 8 {
			ids1 = append(ids1, id)
		}
	}
	docs := map[string]string{}
	var writes []lakerecords.Write
	for _, id := range append(ids0, ids1...) {
		raw := `{"n":3,"tag":"bulk"}`
		if id == ids0[0] {
			raw = `{"n":3,"tag":"bulk","retired":true}`
		}
		docs[id] = raw
		writes = append(writes, newQueueWrite(t, a, c, id, raw))
	}
	publishQueue(t, a, writes[:128]...)
	publishQueue(t, a, writes[128:]...)
	repo, e := schemapg.New(db, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	if e = repo.Init(ctx); e != nil {
		t.Fatal(e)
	}
	r := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	base, e := lakerecords.NewSchemaSource(r)
	if e != nil {
		t.Fatal(e)
	}
	source := &schemaCountSource{Source: base}
	loss := &schemaReplyLoss{Repository: repo, fail: true, failInventory: true}
	service, e := schemacatalog.New(source, loss, jsonprofile.DefaultLimits())
	if e != nil {
		t.Fatal(e)
	}
	if _, e = service.Refresh(ctx, c); e == nil || errors.Is(e, schemacatalog.ErrPending) {
		t.Fatal("fault did not fire", e)
	}
	if source.raw != 0 || source.metadata != 128 {
		t.Fatal("inventory-only lost reply", source.raw, source.metadata)
	}
	if _, e = repo.Header(ctx, c); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("partial inventory authorized", e)
	}
	// Recreate the service and repository after an already committed inventory
	// page. The response loss must not cause that page to be scanned again.
	fresh, e := schemapg.New(db, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	loss.Repository = fresh
	service, e = schemacatalog.New(source, loss, jsonprofile.DefaultLimits())
	if e != nil {
		t.Fatal(e)
	}
	if _, e = service.Refresh(ctx, c); e == nil || errors.Is(e, schemacatalog.ErrPending) {
		t.Fatal("raw checkpoint fault did not fire", e)
	}
	if source.raw != 128 {
		t.Fatal("first page", source.raw)
	}
	if _, e = repo.Header(ctx, c); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("partial profile authorized", e)
	}
	// Fresh repository, reader and service. The old protected cut is released;
	// resume relies on revalidated current partition membership, not a stale lease.
	r.Close()
	r = lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	base, e = lakerecords.NewSchemaSource(r)
	if e != nil {
		t.Fatal(e)
	}
	source.Source = base
	repo, e = schemapg.New(db, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	service, e = schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
	if e != nil {
		t.Fatal(e)
	}
	finish := func() schemacatalog.Generation {
		t.Helper()
		for i := 0; i < 24; i++ {
			_, e := service.Refresh(ctx, c)
			if errors.Is(e, schemacatalog.ErrPending) {
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			g, e := repo.Load(ctx, c) // Refresh returns a compact indexed header on reuse.
			if e != nil {
				t.Fatal(e)
			}
			return g
		}
		t.Fatal("inference did not converge")
		return schemacatalog.Generation{}
	}
	check := func(g schemacatalog.Generation) {
		t.Helper()
		p, e := jsonprofile.New(g.Profile.Source, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		for _, raw := range docs {
			if e = p.Observe([]byte(raw)); e != nil {
				t.Fatal(e)
			}
		}
		want, _ := json.Marshal(p.SummaryWithExamples())
		got, _ := json.Marshal(g.Profile)
		if string(want) != string(got) {
			t.Fatal("incremental profile differs from full raw oracle")
		}
	}
	g := finish()
	check(g)
	if source.raw != 137 {
		t.Fatal("restart reread checkpointed prefix", source.raw)
	}
	if source.metadata != 137 || source.metadataPages != 2 || source.inventory != 0 {
		t.Fatal("inventory replay", source.metadata, source.metadataPages, source.inventory)
	}
	before := source.raw
	inv := source.metadataPages
	g = finish()
	if source.raw != before || source.metadataPages != inv {
		t.Fatal("unchanged source scanned")
	}
	// Real catalog metadata-only commit: a new metadata address with the same
	// immutable data snapshot must keep the catalog generation and avoid reads.
	beforeMetadata := batchState(t, warehouse)
	engine, e := recordOpener(warehouse)(ctx)
	if e != nil {
		t.Fatal(e)
	}
	_, e = engine.ExecContext(ctx, `CALL set_iceberg_table_properties(?, map(['jsonstorage.schema.test.metadata-only'], ['true']))`, beforeMetadata.table)
	closeErr := engine.Close()
	if e != nil || closeErr != nil {
		t.Fatal(e, closeErr)
	}
	afterMetadata := batchState(t, warehouse)
	if beforeMetadata.path == afterMetadata.path || beforeMetadata.snapshot != afterMetadata.snapshot {
		t.Fatal("fixture did not make a metadata-only commit")
	}
	beforeGeneration := g.Revision
	g = finish()
	if g.Revision != beforeGeneration || source.raw != before || source.metadataPages != inv {
		t.Fatal("metadata-only commit caused reinference")
	}
	var tagID string
	for _, f := range g.Profile.Fields {
		if f.Path == `$["tag"]` {
			tagID = f.ID
		}
	}
	var oldCatalogID int64
	if e = db.QueryRowContext(ctx, `SELECT catalog_id FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3`, warehouse, c.TenantID, c.CollectionID).Scan(&oldCatalogID); e != nil {
		t.Fatal(e)
	}
	xmin := func() string {
		var v string
		if e := db.QueryRowContext(ctx, `SELECT xmin::text FROM json_schema.fields WHERE catalog_id=$1 AND field_id=$2`, oldCatalogID, tagID).Scan(&v); e != nil {
			t.Fatal(e)
		}
		return v
	}
	oldXmin := xmin()
	docs[ids0[0]] = `{"n":4,"tag":"bulk"}`
	publishQueue(t, a, newQueueWrite(t, a, c, ids0[0], docs[ids0[0]]))
	g = finish()
	check(g)
	if source.raw-before != 129 {
		t.Fatal("changed partition reuse", source.raw-before)
	}
	if xmin() != oldXmin {
		t.Fatal("previous immutable generation rewritten")
	}
	var newCatalogID int64
	if e = db.QueryRowContext(ctx, `SELECT catalog_id FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3`, warehouse, c.TenantID, c.CollectionID).Scan(&newCatalogID); e != nil || newCatalogID == oldCatalogID {
		t.Fatal("publication did not switch immutable generation", oldCatalogID, newCatalogID, e)
	}
	for _, f := range g.Profile.Fields {
		if f.Path == `$["retired"]` {
			t.Fatal("replacement retained old evidence")
		}
	}
	before = source.raw
	delete(docs, ids1[0])
	del := newQueueWrite(t, a, c, ids1[0], "")
	del.Delete = true
	publishQueue(t, a, del)
	g = finish()
	check(g)
	if source.raw-before != 7 {
		t.Fatal("delete reprofiled unchanged partition", source.raw-before)
	}
	cut, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer r.ReleaseCut(ctx, cut)
	result, e := r.ExecuteInferred(ctx, cut, repo, lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count"}, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
	if e != nil || !result.Complete || result.Count != 136 {
		t.Fatal("inferred query after incremental delete", result, e)
	}
	var checkpoints int
	if e = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.checkpoints WHERE namespace=$1`, warehouse).Scan(&checkpoints); e != nil || checkpoints != 16 {
		t.Fatal(checkpoints, e)
	}
	if source.metadata != 410 || source.metadataPages != 6 || source.inventory != 0 {
		t.Fatal("discovery not one traversal per changed snapshot", source.metadata, source.metadataPages, source.inventory)
	}
	state, e := repo.LoadInventory(ctx, c)
	if e != nil || !state.Done || state.Records != 136 {
		t.Fatal(state, e)
	}
	if _, e = repo.SaveInventory(ctx, state.Revision-1, state); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal("stale inventory CAS", e)
	}
	other, _ := schemapg.New(db, warehouse+"-other")
	if _, e = other.LoadInventory(ctx, c); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("inventory namespace isolation", e)
	}
	otherCollection := c
	otherCollection.TenantID += "-other"
	if _, e = repo.LoadInventory(ctx, otherCollection); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("inventory tenant isolation", e)
	}
	var inventories, size int
	if e = db.QueryRowContext(ctx, `SELECT count(*),max(octet_length(state)) FROM json_schema.inventories WHERE namespace=$1`, warehouse).Scan(&inventories, &size); e != nil || inventories != 1 || size > 65536 {
		t.Fatal(inventories, size, e)
	}
	if _, e = db.ExecContext(ctx, `UPDATE json_schema.inventories SET checksum='corrupt' WHERE namespace=$1`, warehouse); e != nil {
		t.Fatal(e)
	}
	if _, e = repo.LoadInventory(ctx, c); !errors.Is(e, schemacatalog.ErrNotReady) {
		t.Fatal("corrupt inventory accepted", e)
	}
	if _, e = repo.SaveInventory(ctx, state.Revision, state); e != nil {
		t.Fatal("restore inventory after fault", e)
	}
	t.Logf("137 raw records initially profiled once across inventory+raw lost replies/restarts; replacement=129, deletion=7, unchanged=0; final count=136; metadata identities=%d in %d pages, fallback full scans=%d; one inventory row (%d bytes), 16 profile checkpoints; warehouse=%s", source.metadata, source.metadataPages, source.inventory, size, warehouse)
}
