package collectionhost

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/lakerecords"
)

// Capture a bounded physical-input regression from a protected real occurrence
// cut. This is not a representative statistical sample or a full-volume pass.
// It contains typed digests and record identities, not raw scalar values.
func TestCountSummaryPartitionSample(t *testing.T) {
	if os.Getenv("COUNT_PARTITION_CAPTURE") != "1" {
		t.Skip("explicit protected S3 partition input capture")
	}
	collection, path := os.Getenv("COUNT_PARTITION_COLLECTION"), os.Getenv("COUNT_PARTITION_SAMPLE")
	if collection == "" || !filepath.IsAbs(path) {
		t.Fatal("explicit collection and absolute new output path required")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("refuse to overwrite sample")
	}
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	control, admission, _, err := c.openAdmission(ctx, "", false)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	cut, err := admission.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.Tenant, Namespace: c.Warehouse, Collection: collection}, load)
	if err != nil {
		t.Fatal(err)
	}
	defer admission.ReleaseFieldValueCut(context.Background(), cut)
	started := time.Now()
	err = admission.UseFieldValueCut(ctx, cut, func(ctx context.Context, snapshot lakerecords.TableSnapshot) error {
		db, err := c.opener()(ctx)
		if err != nil {
			return err
		}
		defer db.Close()
		for _, q := range []string{"SET threads=1", "SET memory_limit='256MiB'", "SET max_temp_directory_size='8192MiB'"} {
			if _, err = db.ExecContext(ctx, q); err != nil {
				return err
			}
		}
		_, err = db.ExecContext(ctx, `COPY (SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id,record_id,occurrence_count,known_noise
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=? LIMIT 1000000) TO `+literal(path)+` (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 8192)`, snapshot.MetadataLocation, snapshot.SnapshotID, c.Tenant, c.Warehouse, collection)
		return err
	})
	if err != nil {
		t.Fatal("sample capture", fieldValueErrorClass(err))
	}
	t.Logf("COUNT_PARTITION_CAPTURE collection=%s source_records=%d snapshot=%d elapsed=%s", collection, cut.Coverage.ExpectedRecords, cut.Snapshot.SnapshotID, time.Since(started))
}

// Qualify exactly one complete current collection before resuming tenant-wide
// work. Reuse the same immutable, source-bound collection checkpoint directory;
// the tenant descriptor is never published by this test.
func TestCountSummarySingleCollectionQualification(t *testing.T) {
	if os.Getenv("COUNT_SUMMARY_UNIT_QUALIFY") != "1" {
		t.Skip("explicit single-collection qualification")
	}
	collection, checkpoints, root := os.Getenv("COUNT_SUMMARY_UNIT_COLLECTION"), os.Getenv("COUNT_SUMMARY_UNIT_CHECKPOINTS"), os.Getenv("COUNT_SUMMARY_UNIT_ROOT")
	if collection == "" || !filepath.IsAbs(checkpoints) || !filepath.IsAbs(root) {
		t.Fatal("explicit collection and absolute private directories required")
	}
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	control, admission, _, err := c.openAdmission(ctx, "", false)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	cut, err := admission.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.Tenant, Namespace: c.Warehouse, Collection: collection}, load)
	if err != nil {
		t.Fatal(err)
	}
	defer admission.ReleaseFieldValueCut(context.Background(), cut)
	private, err := os.MkdirTemp(root, "count-unit-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(private)
	options := lakerecords.MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 8192, Threads: 1, RowGroupRows: 8192, TempDir: filepath.Join(private, "spill"), CheckpointDir: checkpoints}
	sources := []fieldvalue.CountSummarySource{{Coverage: cut.Coverage, Occurrences: fieldvalue.SourceCut{TableUUID: cut.Snapshot.TableUUID, Snapshot: fmt.Sprint(cut.Snapshot.SnapshotID)}}}
	started := time.Now()
	t.Logf("COUNT_SUMMARY_UNIT_START collection=%s source_records=%d memory_mib=256 spill_mib=8192", collection, cut.Coverage.ExpectedRecords)
	err = admission.UseFieldValueCut(ctx, cut, func(ctx context.Context, snapshot lakerecords.TableSnapshot) error {
		plan, err := lakerecords.BuildCountSummaryPlanFromSnapshots(ctx, c.opener(), []lakerecords.CountSummaryInputCut{{Snapshot: snapshot, Collections: []string{collection}}}, filepath.Join(private, "plan"), sources, options)
		if err != nil {
			return err
		}
		if _, _, err = lakerecords.LoadCountSummaryPlan(ctx, filepath.Join(private, "plan")); err != nil {
			return err
		}
		valueRows, fieldRows, err := plan.RowCounts()
		if err != nil {
			return err
		}
		t.Logf("COUNT_SUMMARY_UNIT_COMPLETE collection=%s source_records=%d value_rows=%d field_rows=%d elapsed=%s verified=true tenant_published=false", collection, cut.Coverage.ExpectedRecords, valueRows, fieldRows, time.Since(started))
		return nil
	})
	if err != nil {
		t.Fatal("single collection", fieldValueErrorClass(err))
	}
}
