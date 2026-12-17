package lakemaintenance

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

func TestPreparedMaintenanceReplayMinIO(t *testing.T) {
	endpoint := os.Getenv("LAKE_REPLAY_TEST_CATALOG")
	if endpoint == "" {
		t.Skip("explicit local bucket qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := Config{Catalog: endpoint, Warehouse: "trino_application", Table: "records",
		Namespace:  fmt.Sprintf("maintenance_replay_%d", time.Now().UnixNano()),
		S3Endpoint: os.Getenv("LAKE_REPLAY_TEST_OBJECTS"), S3Region: "us-east-1",
		S3Key: "count-task-test", S3Secret: "count-task-local-test", Budgets: DefaultBudgets()}
	storage, err := storageProperties(c)
	if err != nil {
		t.Fatal(err)
	}
	cat, err := rest.NewCatalog(ctx, "maintenance-replay-test", c.Catalog, rest.WithWarehouseLocation(c.Warehouse),
		rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}), rest.WithAdditionalProps(storage))
	if err != nil {
		t.Fatal(err)
	}
	namespace, id := table.Identifier{c.Namespace}, table.Identifier{c.Namespace, c.Table}
	if err = cat.CreateNamespace(ctx, namespace, nil); err != nil {
		t.Fatal(err)
	}
	spec := bulkMetricsSpec()
	created, err := cat.CreateTable(ctx, id, bulkMetricsSchema(), icebergcatalog.WithPartitionSpec(&spec),
		icebergcatalog.WithProperties(iceberg.Properties{"format-version": "2"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := cat.DropTable(ctx, id); err != nil {
			t.Error(err)
		}
		if err := cat.DropNamespace(ctx, namespace); err != nil {
			t.Error(err)
		}
	})
	dir, digest := t.TempDir(), strings.Repeat("a", 64)
	seed, err := RegisterBulkFiles(ctx, c, BulkRegisterRequest{Table: c.Table, Operation: "seed", ExpectedUUID: created.Metadata().TableUUID().String(),
		Files: []BulkRegisterFile{writeBulkMetricsFixture(t, filepath.Join(dir, "first.parquet"), "first", digest, true),
			writeBulkMetricsFixture(t, filepath.Join(dir, "second.parquet"), "second", digest, true)}})
	if err != nil {
		t.Fatal(err)
	}
	c.Operation, c.ExpectedUUID, c.ExpectedSnapshot = "interrupted", created.Metadata().TableUUID().String(), seed.After
	interrupted := errors.New("stop after preparing, before sending the catalog commit")
	var prepared string
	c.BeforeCommit = func(_ context.Context, wire string) error {
		prepared = wire
		return interrupted
	}
	first, err := Compact(ctx, c)
	if !errors.Is(err, interrupted) || prepared == "" || first.RewriteIO.WriteBytes <= 0 {
		t.Fatal("expected to interrupt a prepared rewrite", first, err)
	}
	before, err := cat.LoadTable(ctx, id)
	if err != nil || before.CurrentSnapshot().SnapshotID != seed.After {
		t.Fatal("interrupted commit advanced main", err)
	}
	permits := 0
	c.BeforeCommit = func(_ context.Context, wire string) error {
		permits++
		if wire != prepared {
			return errors.New("commit checkpoint changed")
		}
		return nil
	}
	c.PreparedCommit = strings.Replace(prepared, `"ref-name":"main"`, `"ref-name":"unrelated"`, 1)
	if _, err := Compact(ctx, c); err == nil || permits != 0 {
		t.Fatal("mismatched branch reached the commit permit", err)
	}
	c.PreparedCommit = prepared
	replayed, err := Compact(ctx, c)
	if err != nil || permits != 1 || !replayed.Replayed || replayed.After == seed.After || replayed.TotalIO != (IOStats{}) {
		t.Fatal("replay should reuse the prepared rewrite without object I/O", replayed, err)
	}
	again, err := Compact(ctx, c)
	if err != nil || !again.Replayed || again.After != replayed.After || permits != 1 || again.TotalIO != (IOStats{}) {
		t.Fatal("committed operation should resolve without another permit", again, err)
	}
	t.Logf("prepared_bytes=%d original_rewrite_bytes=%d replay_write_bytes=%d replay_read_bytes=%d", len(prepared), first.RewriteIO.WriteBytes, replayed.TotalIO.WriteBytes, replayed.TotalIO.ReadBytes)

	c.Operation, c.ExpectedSnapshot, c.PreparedCommit, c.LegacyRecovery = "legacy", replayed.After, "", true
	c.DataLayout = LargerDataLayoutV2
	c.BeforeCommit = func(_ context.Context, wire string) error {
		prepared = wire
		return interrupted
	}
	staged, err := Compact(ctx, c)
	if !errors.Is(err, interrupted) || staged.TotalIO.ReadBytes <= 0 || staged.TotalIO.WriteBytes <= 0 || staged.TotalIO.ReadBytes != staged.TotalIO.MetadataBytes || staged.RewriteIO != (IOStats{}) {
		t.Fatal("legacy recovery must write only an equivalent manifest list", staged, err)
	}
	c.PreparedCommit, c.LegacyRecovery = prepared, false
	c.BeforeCommit = func(_ context.Context, wire string) error {
		if wire != prepared {
			return errors.New("legacy checkpoint changed")
		}
		return nil
	}
	fenced, err := Compact(ctx, c)
	if err != nil || !fenced.Replayed || fenced.After == c.ExpectedSnapshot || fenced.TotalIO != (IOStats{}) {
		t.Fatal("legacy fence should recover from the prepared metadata", fenced, err)
	}
	current, err := cat.LoadTable(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := table.AssertRefSnapshotID("main", &c.ExpectedSnapshot).Validate(current.Metadata()); err == nil {
		t.Fatal("late commit could still use its old CAS")
	}
	fs, err := icebergio.LoadFS(ctx, storage, current.MetadataLocation())
	if err != nil {
		t.Fatal(err)
	}
	oldSnapshot := current.Metadata().SnapshotByID(c.ExpectedSnapshot)
	oldManifests, err := oldSnapshot.Manifests(fs)
	if err != nil {
		t.Fatal(err)
	}
	newSnapshot := current.CurrentSnapshot()
	newManifests, err := newSnapshot.Manifests(fs)
	if err != nil || oldSnapshot.ManifestList == newSnapshot.ManifestList || !reflect.DeepEqual(oldManifests, newManifests) {
		t.Fatal("legacy recovery changed the inherited manifests", err)
	}
	t.Logf("legacy_manifest_bytes_read=%d legacy_manifest_bytes_written=%d legacy_replay_object_bytes=0", staged.TotalIO.ReadBytes, staged.TotalIO.WriteBytes)
}
