package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Control-store safety, not a physical-volume or live-model qualification.
func TestLakeRangeCheckpointCache(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated control database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db := queueControl(t)
	ns := fmt.Sprintf("checkpoint-cache-%d", time.Now().UnixNano())
	repo, err := schemapg.New(db, ns)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "cache-tenant", CollectionID: "collection"}
	id := schemacatalog.UnitDigest("unit")
	source := jsonprofile.Source{Collection: c, Slice: schemacatalog.RangeUnitSlice, Snapshot: schemacatalog.UnitDigest("version")}
	p, err := jsonprofile.NewRange(source, jsonprofile.DefaultLimits(), jsonprofile.FieldRange{})
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"n":9007199254740993,"items":[{"id":"a"}]}`)); err != nil {
		t.Fatal(err)
	}
	evidence, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	handle, err := evidence.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	unit := schemacatalog.RangeUnit{Source: source, Done: true, Evidence: handle.Bytes(), Checkpoint: handle}
	if err = repo.SaveRangeUnit(ctx, id, 0, unit); err != nil {
		t.Fatal(err)
	}
	got, err := repo.LoadRangeUnit(ctx, c, id, jsonprofile.FieldRange{})
	if err != nil || got.Checkpoint != handle || repo.CheckpointCacheStats().Hits != 1 {
		t.Fatal("saved handle not reused", err)
	}
	var original []byte
	if err = db.QueryRowContext(ctx, `SELECT state FROM json_schema.range_units WHERE namespace=$1`, ns).Scan(&original); err != nil {
		t.Fatal(err)
	}
	// Corrupt the durable payload after warming the cache. The old valid handle
	// must not mask either invalid bytes or later absence of the durable row.
	unit.Evidence = []byte(`{"broken":true}`)
	broken, _ := json.Marshal(unit)
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.range_units SET state=$2 WHERE namespace=$1`, ns, broken); err != nil {
		t.Fatal(err)
	}
	got, err = repo.LoadRangeUnit(ctx, c, id, jsonprofile.FieldRange{})
	if err != nil || got.Checkpoint != nil {
		t.Fatal("cached handle masked damaged bytes", err)
	}
	if _, err = jsonprofile.DecodeEvidence(got.Evidence); err == nil {
		t.Fatal("invalid evidence accepted")
	}
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.range_units SET state=$2 WHERE namespace=$1`, ns, original); err != nil {
		t.Fatal(err)
	}
	restarted, _ := schemapg.New(db, ns)
	got, err = restarted.LoadRangeUnit(ctx, c, id, jsonprofile.FieldRange{})
	if err != nil || got.Checkpoint == nil || got.Checkpoint == handle || restarted.CheckpointCacheStats().Misses != 1 {
		t.Fatal("cold restart did not validate", err)
	}
	for _, other := range []jsonprofile.Collection{{TenantID: "other", CollectionID: c.CollectionID}, {TenantID: c.TenantID, CollectionID: "other"}} {
		if _, err = repo.LoadRangeUnit(ctx, other, id, jsonprofile.FieldRange{}); !errors.Is(err, schemacatalog.ErrNotFound) {
			t.Fatal("cache crossed scope", err)
		}
	}
	if _, err = db.ExecContext(ctx, `DELETE FROM json_schema.range_units WHERE namespace=$1`, ns); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.LoadRangeUnit(ctx, c, id, jsonprofile.FieldRange{}); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("cache masked deleted checkpoint", err)
	}
	t.Logf("warm exact-byte hit; durable corruption/deletion, source scope and cold-restart validation pass; namespace=%s", ns)
}
