package collectionhost

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Fork the retained synthetic asset population through the real bulk planner
// and publisher. The other fixture's native tables and control rows are read
// only, and the destination receives its own files and mutation identity.
func TestLargeMutationSeed(t *testing.T) {
	if os.Getenv("LARGE_MUTATION_SEED") != "1" {
		t.Skip("explicit local large-mutation qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	const sourceWarehouse = "trino_application"
	isolatedDuckDB := c.Warehouse == c.Tenant && !c.TrinoCountSummary && !c.ExternalCountSummary
	if (c.Warehouse != sourceWarehouse && !isolatedDuckDB) || !strings.HasPrefix(c.Tenant, "large_mutation_") ||
		c.S3Endpoint != "http://objects:9000" || c.CatalogURL != "http://catalog:8181" || c.Bucket != "trino-application" {
		t.Fatal("expected isolated synthetic lake")
	}
	if isolatedDuckDB {
		if err := c.InitLocal(ctx); err != nil {
			t.Fatal("initialize isolated seed warehouse", err)
		}
	}
	const namespace = "external_memory_v1_20261113"
	sourceConfig := c
	sourceConfig.Warehouse = sourceWarehouse
	tables, err := sourceConfig.catalogTablesURL(ctx, "generic")
	if err != nil {
		t.Fatal(err)
	}
	loader, err := lakerecords.RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, strings.Replace(tables, "/namespaces/generic/", "/namespaces/"+namespace+"/", 1))
	if err != nil {
		t.Fatal(err)
	}
	names, _ := json.Marshal([]string{"tenant", "assets"})
	digest := sha256.Sum256(names)
	table := "c_" + hex.EncodeToString(digest[:28])
	snapshot, err := loader(ctx, table)
	if err != nil {
		t.Fatal(err)
	}
	control, err := sql.Open("pgx", c.ControlDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var matches bool
	if err := control.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT 1 FROM lake_admission.bulk_imports b JOIN lake_admission.record_identity_sources i USING(namespace,scope)
 WHERE b.namespace=$1 AND b.tenant='tenant' AND b.collection='assets' AND b.state='published'
 AND b.rows=3145728 AND b.raw_bytes=775421952 AND i.table_uuid=$2 AND b.snapshot_id=$3 AND i.snapshot_id=$3
)`, namespace, snapshot.TableUUID, snapshot.SnapshotID).Scan(&matches); err != nil || !matches {
		t.Fatal("retained source identity mismatch", err)
	}
	if err := control.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM lake_admission.collections WHERE namespace=$1 AND tenant=$2)`, c.Warehouse, c.Tenant).Scan(&matches); err != nil || matches {
		t.Fatal("destination tenant must be fresh", err)
	}
	db, err := c.queryOpener()(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	t.Logf("seed source namespace=%s table=%s uuid=%s snapshot=%d", namespace, table, snapshot.TableUUID, snapshot.SnapshotID)
	source := func(ctx context.Context, yield func(lakerecords.BulkInput) error) error {
		rows, err := db.QueryContext(ctx, `SELECT record_id,revision,operation_id,deleted,raw_bytes,content_hash
 FROM iceberg_scan(?, snapshot_from_id:=?) WHERE tenant_id='tenant' AND collection_id='assets'`, snapshot.MetadataLocation, snapshot.SnapshotID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for count := 1; rows.Next(); count++ {
			var in lakerecords.BulkInput
			var hash string
			if err := rows.Scan(&in.RecordID, &in.Revision, &in.OperationID, &in.Deleted, &in.Raw, &hash); err != nil {
				return err
			}
			digest := sha256.Sum256(in.Raw)
			if in.Revision != 1 || in.Deleted || hash != hex.EncodeToString(digest[:]) {
				return lakerecords.ErrEvidence
			}
			if err := yield(in); err != nil {
				return err
			}
			if count%524288 == 0 {
				t.Logf("seed streamed %d source rows", count)
			}
		}
		return rows.Err()
	}
	began := time.Now()
	dir := filepath.Join(t.TempDir(), "plan")
	plan, err := lakerecords.PrepareBulkImport(ctx, dir, jsonprofile.Collection{TenantID: c.Tenant, CollectionID: "assets"}, source, lakerecords.BulkPlanOptions{Partitions: 64, Workers: 3, MaxPartitionBytes: 32 << 20})
	if err != nil || plan.LiveRows != 3145728 || plan.InputRows != plan.LiveRows || plan.InputRawBytes != 775421952 {
		t.Fatalf("seed plan rejected rows=%d/%d bytes=%d error=%v", plan.LiveRows, plan.InputRows, plan.InputRawBytes, err)
	}
	t.Logf("seed plan ready rows=%d raw_bytes=%d elapsed=%s", plan.LiveRows, plan.InputRawBytes, time.Since(began))
	out, err := c.PublishBulkPlan(ctx, "retained-assets-fork-v1", dir)
	if err != nil || out.Rows != plan.LiveRows || out.RawBytes != plan.InputRawBytes {
		t.Fatalf("seed publication rejected: %+v %v", out, err)
	}
	current, err := loader(ctx, table)
	if err != nil || current.TableUUID != snapshot.TableUUID || current.SnapshotID != snapshot.SnapshotID || current.MetadataLocation != snapshot.MetadataLocation {
		t.Fatal("retained source moved during fork", err)
	}
	t.Logf("seed published rows=%d bytes=%d snapshot=%d elapsed=%s", out.Rows, out.RawBytes, out.SnapshotID, time.Since(began))
}
