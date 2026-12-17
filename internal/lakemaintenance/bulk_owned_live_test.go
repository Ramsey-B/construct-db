package lakemaintenance

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestOwnedMembershipMinIOAtomicReuse(t *testing.T) {
	if os.Getenv("MEMBERSHIP_OWNED_MINIO_TEST") != "1" {
		t.Skip("explicit local bucket qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c := Config{Catalog: "http://127.0.0.1:18181/catalog", Warehouse: "trino_application", Namespace: fmt.Sprintf("owned_membership_%d", time.Now().UnixNano()), S3Endpoint: "http://127.0.0.1:19000", S3Region: "us-east-1", S3Key: "count-task-test", S3Secret: "count-task-local-test"}
	storage, err := storageProperties(c)
	if err != nil {
		t.Fatal(err)
	}
	cat, err := rest.NewCatalog(ctx, "owned-membership", c.Catalog, rest.WithWarehouseLocation(c.Warehouse), rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}), rest.WithAdditionalProps(storage))
	if err != nil {
		t.Fatal(err)
	}
	if err = cat.CreateNamespace(ctx, table.Identifier{c.Namespace}, nil); err != nil {
		t.Fatal(err)
	}
	var fields []iceberg.NestedField
	for i, name := range []string{"tenant", "namespace", "collection", "field_id", "value_type", "value_digest", "digest_key_id"} {
		fields = append(fields, iceberg.NestedField{ID: i + 1, Name: name, Type: iceberg.PrimitiveTypes.String})
	}
	tbl, err := cat.CreateTable(ctx, table.Identifier{c.Namespace, "members"}, iceberg.NewSchema(0, fields...), icebergcatalog.WithProperties(iceberg.Properties{"format-version": "2", "write.metadata.delete-after-commit.enabled": "false"}))
	if err != nil {
		t.Fatal(err)
	}
	fs, err := icebergio.LoadFS(ctx, storage, tbl.MetadataLocation())
	if err != nil {
		t.Fatal(err)
	}
	client, err := objectClient(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	upload := func(name string, values []string) BulkRegisterFile {
		t.Helper()
		f := writeBulkReplaceFixture(t, t.TempDir()+"/"+name+".parquet", values)
		destination := strings.TrimRight(tbl.Location(), "/") + "/data/" + name + ".parquet"
		if _, e := copyBulkObject(fs, f.Source, destination, f.Digest, f.Bytes); e != nil {
			t.Fatal(e)
		}
		u, _ := url.Parse(destination)
		h, e := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))})
		if e != nil {
			t.Fatal(e)
		}
		f.Source = destination
		f.ETag = aws.ToString(h.ETag)
		f.VersionID = aws.ToString(h.VersionId)
		return f
	}
	a := upload("a1", []string{fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2)})
	b := upload("b1", []string{fmt.Sprintf("%064x", 3)})
	first := BulkRegisterRequest{Table: "members", Operation: "first", Mode: "replace_owned", Bootstrap: true, ExpectedUUID: tbl.Metadata().TableUUID().String(), Files: []BulkRegisterFile{a, b}}
	one, err := RegisterBulkFiles(ctx, c, first)
	if err != nil {
		t.Fatal(err)
	}
	next := upload("a2", []string{fmt.Sprintf("%064x", 4)})
	q := BulkRegisterRequest{Table: "members", Operation: "second", Mode: "replace_owned", ExpectedUUID: first.ExpectedUUID, ExpectedSnapshot: one.After, Removed: []string{a.Source}, Files: []BulkRegisterFile{next}}
	two, err := RegisterBulkFiles(ctx, c, q)
	if err != nil {
		t.Fatal(err)
	}
	again, err := RegisterBulkFiles(ctx, c, q)
	if err != nil || !again.Replay || again.After != two.After {
		t.Fatal("reply-loss replay", again, err)
	}
	verify := func(snapshot int64, want map[string]int64) {
		t.Helper()
		loaded, e := cat.LoadTable(ctx, table.Identifier{c.Namespace, "members"})
		if e != nil {
			t.Fatal(e)
		}
		qualified := table.New(loaded.Identifier(), loaded.Metadata(), loaded.MetadataLocation(), func(ctx context.Context) (icebergio.IO, error) {
			return icebergio.LoadFS(ctx, storage, loaded.MetadataLocation())
		}, cat)
		tasks, e := qualified.Scan(table.WithSnapshotID(snapshot)).PlanFiles(ctx)
		if e != nil || len(tasks) != len(want) {
			t.Fatal("unexpected snapshot files", len(tasks), want, e)
		}
		for _, task := range tasks {
			if n, ok := want[task.File.FilePath()]; !ok || n != task.File.Count() || len(task.DeleteFiles) != 0 {
				t.Fatal("wrong snapshot file", task.File.FilePath(), task.File.Count())
			}
		}
	}
	verify(one.After, map[string]int64{a.Source: 2, b.Source: 1})
	verify(two.After, map[string]int64{next.Source: 1, b.Source: 1})
	// Removing a whole collection is an atomic file-only mutation; other files
	// remain the exact same objects and older pinned snapshots retain their rows.
	removal := BulkRegisterRequest{Table: "members", Operation: "remove", Mode: "replace_owned", ExpectedUUID: first.ExpectedUUID, ExpectedSnapshot: two.After, Removed: []string{next.Source}}
	three, err := RegisterBulkFiles(ctx, c, removal)
	if err != nil {
		t.Fatal("removal-only", err)
	}
	verify(three.After, map[string]int64{b.Source: 1})
	verify(two.After, map[string]int64{next.Source: 1, b.Source: 1})
	// An obsolete predecessor cannot remove a valid current file.
	q.Operation = "stale"
	q.Removed = []string{b.Source}
	if _, err = RegisterBulkFiles(ctx, c, q); err == nil {
		t.Fatal("stale replacement accepted")
	}
	t.Logf("unchanged_file=%s original_snapshot=%d replacement_snapshot=%d deletion_snapshot=%d replay=true pinned_snapshots=true", b.Source, one.After, two.After, three.After)
}
