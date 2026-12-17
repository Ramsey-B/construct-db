package lakerecords

// Offline preparation ledger for the unchanged retained comparison corpus.
// These are ordinary index builders/registrars/maintenance, but NOT HTTP
// ingestion or durable coverage publication. Never issue query capabilities here.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec/querytest"
	"jsonstorage/internal/schemacatalog"
)

type indexCostObjects struct {
	Versions, DeleteMarkers, Bytes, LatestBytes, ParquetBytes, MetadataBytes int64
}

// Count every retained version, not only current snapshot files. Prefixes are
// derived from freshly loaded, fixture-owned table metadata, never a bucket root.
func indexCostObjectInventory(ctx context.Context, client *s3.Client, snapshots []TableSnapshot) (indexCostObjects, error) {
	var out indexCostObjects
	seen := map[string]bool{}
	for _, snapshot := range snapshots {
		u, err := url.Parse(snapshot.MetadataLocation)
		if err != nil || u == nil {
			return out, ErrEvidence
		}
		at := strings.LastIndex(u.Path, "/metadata/")
		if u.Scheme != "s3" || u.Host != "trino-application" || u.RawQuery != "" || u.Fragment != "" || at < 2 {
			return out, ErrEvidence
		}
		prefix := strings.TrimPrefix(u.Path[:at+1], "/")
		if seen[prefix] {
			continue
		}
		seen[prefix] = true
		pages := s3.NewListObjectVersionsPaginator(client, &s3.ListObjectVersionsInput{Bucket: aws.String(u.Host), Prefix: aws.String(prefix)})
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx)
			if err != nil {
				return out, err
			}
			out.DeleteMarkers += int64(len(page.DeleteMarkers))
			for _, object := range page.Versions {
				if object.Size == nil || *object.Size < 0 || object.Key == nil || !strings.HasPrefix(*object.Key, prefix) {
					return out, ErrEvidence
				}
				out.Versions++
				out.Bytes += *object.Size
				if aws.ToBool(object.IsLatest) {
					out.LatestBytes += *object.Size
				}
				if strings.HasSuffix(*object.Key, ".parquet") {
					out.ParquetBytes += *object.Size
				} else {
					out.MetadataBytes += *object.Size
				}
			}
		}
	}
	return out, nil
}

func TestIndexCostInventory(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Query().Get("prefix") != "owned/table/" {
			t.Error("broad inventory", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/xml")
		if requests == 1 {
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>true</IsTruncated><NextKeyMarker>owned/table/data.parquet</NextKeyMarker><NextVersionIdMarker>v1</NextVersionIdMarker><Version><Key>owned/table/data.parquet</Key><VersionId>v1</VersionId><Size>13</Size><IsLatest>false</IsLatest></Version></ListVersionsResult>`)
		} else {
			if r.URL.Query().Get("version-id-marker") != "v1" {
				t.Error("lost pagination")
			}
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>false</IsTruncated><Version><Key>owned/table/data.parquet</Key><VersionId>v2</VersionId><Size>17</Size><IsLatest>true</IsLatest></Version><Version><Key>owned/table/metadata/v1.json</Key><VersionId>m1</VersionId><Size>5</Size><IsLatest>true</IsLatest></Version><DeleteMarker><Key>owned/table/retired</Key><VersionId>d1</VersionId></DeleteMarker></ListVersionsResult>`)
		}
	}))
	defer server.Close()
	client := s3.New(s3.Options{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), BaseEndpoint: aws.String(server.URL), UsePathStyle: true})
	s := TableSnapshot{MetadataLocation: "s3://trino-application/owned/table/metadata/v1.json"}
	got, err := indexCostObjectInventory(context.Background(), client, []TableSnapshot{s, s})
	want := indexCostObjects{Versions: 3, DeleteMarkers: 1, Bytes: 35, LatestBytes: 22, ParquetBytes: 30, MetadataBytes: 5}
	if err != nil || got != want || requests != 2 {
		t.Fatal(got, want, requests, err)
	}
	for _, location := range []string{"%", "s3://trino-application/metadata/v1.json", "s3://other/owned/table/metadata/v1.json", "https://host/owned/table/metadata/v1.json"} {
		if _, err := indexCostObjectInventory(context.Background(), nil, []TableSnapshot{{MetadataLocation: location}}); err == nil {
			t.Fatal("accepted unowned inventory", location)
		}
	}
}

// Observe disposable source/index/spool bytes together. This is a sampled
// failure threshold, not a filesystem quota or an exact instantaneous peak.
func indexCostScratch(t *testing.T, dir, collection string, cancel context.CancelFunc) func() {
	t.Helper()
	stop, done := make(chan struct{}), make(chan struct{})
	var peak int64
	var sampleErr error
	go func() {
		defer close(done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			var bytes int64
			sampleErr = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
				if os.IsNotExist(err) {
					return nil
				}
				if err != nil {
					return err
				}
				if entry.IsDir() {
					return nil
				}
				info, err := entry.Info()
				if os.IsNotExist(err) {
					return nil
				}
				if err != nil {
					return err
				}
				bytes += info.Size()
				return nil
			})
			peak = max(peak, bytes)
			if sampleErr != nil || peak > 2<<30 {
				cancel()
				return
			}
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
		}
	}()
	var once sync.Once
	finish := func() {
		once.Do(func() {
			close(stop)
			<-done
			t.Logf("index_cost_scratch collection=%s sampled_peak_bytes=%d interval_ms=100", collection, peak)
			if sampleErr != nil || peak > 2<<30 {
				t.Error("private staging observation failed", peak, sampleErr)
			}
		})
	}
	t.Cleanup(finish)
	return finish
}

func indexCostLoader(ctx context.Context, namespace string) (LoadTableSnapshot, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	req, err := http.NewRequestWithContext(ctx, "GET", "http://catalog:8181/catalog/v1/config?warehouse=trino_application", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	wire, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var config struct{ Defaults map[string]string }
	if err != nil || resp.StatusCode != 200 || json.Unmarshal(wire, &config) != nil || config.Defaults["prefix"] == "" {
		return nil, ErrEvidence
	}
	return RESTSnapshotLoader(client, "http://catalog:8181/catalog/v1/"+url.PathEscape(config.Defaults["prefix"])+"/namespaces/"+namespace+"/tables")
}

// Streaming callback retains one record, not an entire collection in Go.
func indexCostStream(ctx context.Context, db *sql.DB, path string, yield func(fieldValueBulkRecord) error) error {
	rows, err := db.QueryContext(ctx, "SELECT record_id,revision,raw_bytes,content_hash FROM read_parquet(?)", path)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var r fieldValueBulkRecord
		if err := rows.Scan(&r.ID, &r.Revision, &r.Raw, &r.Proof); err != nil {
			return err
		}
		if err := yield(r); err != nil {
			return err
		}
	}
	return rows.Err()
}

func TestRetainedIndexCost(t *testing.T) {
	if os.Getenv("QUERY_INDEX_COST_TEST") != "1" {
		t.Skip("explicit finite retained-corpus index preparation")
	}
	copies, err := strconv.ParseInt(os.Getenv("QUERY_INDEX_COST_COPIES"), 10, 64)
	if err != nil || (copies != 8192 && copies != 32768 && copies != 131072) {
		t.Fatal("require frozen corpus rung")
	}
	retained := os.Getenv("QUERY_INTEGRITY_RETAINED_SCHEMA")
	if retained != "byte_volume_1794337315590001982" {
		t.Fatal("require frozen retained corpus")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	namespace := fmt.Sprintf("index_cost_%d_r%d", time.Now().UnixNano(), copies)
	t.Logf("index_cost_identity namespace=%s copies=%d retained=%s", namespace, copies, retained)
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	openWriter := func(ctx context.Context) (*sql.DB, error) {
		conn, err := preparedDecisionOpen(ctx)
		if err == nil {
			_, err = conn.ExecContext(ctx, "ATTACH 'trino_application' AS lake (TYPE iceberg, ENDPOINT 'http://catalog:8181/catalog', AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', REMOVE_FILES_ON_DELETE false)")
		}
		if err != nil && conn != nil {
			conn.Close()
		}
		return conn, err
	}
	writer, err := NewShardedFieldValueLake(openWriter, "lake", namespace, "occurrences_v4", 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if err := writer.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("index_cost_provision copies=%d seconds=%.6f tables=32", copies, time.Since(started).Seconds())
	load, err := indexCostLoader(ctx, namespace)
	if err != nil {
		t.Fatal(err)
	}
	config := MaintenanceCommandConfig{Binary: "/usr/local/bin/lake-compact", Catalog: "http://catalog:8181/catalog", Warehouse: "trino_application", Namespace: namespace,
		Env: []string{"GOMAXPROCS=3", "LAKE_MAINTENANCE_S3_ENDPOINT=http://objects:9000", "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=count-task-test", "LAKE_MAINTENANCE_S3_SECRET=count-task-local-test"}}
	register, err := NewBulkRegisterCommand(config)
	if err != nil {
		t.Fatal(err)
	}
	writer, err = writer.WithBulkFileRegistrar(load, register)
	if err != nil {
		t.Fatal(err)
	}
	extractor := fieldvalue.Extractor{DigestKeyID: "retained-index-cost-v1", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	_, records, _ := querytest.PlanFixture()
	var stagedBytes int64
	var totalOccurrences, totalPostings int64
	tables := map[string]bool{}
	for _, name := range []string{"assets", "people", "teams"} {
		collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: name}
		profiler, err := jsonprofile.New(jsonprofile.Source{Collection: collection, Slice: "retained", Snapshot: strconv.FormatInt(copies, 10)}, jsonprofile.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		root := fmt.Sprintf("s3://trino-application/%s/r%d/%s/", retained, copies, name)
		if err := checkPublishedCostManifest(ctx, db, root+"manifest.parquet", root, copies*int64(len(records[name]))/16); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		finishScratch := indexCostScratch(t, dir, name, cancel)
		paths := map[string]string{}
		var units []schemacatalog.SourceUnit
		var sourceBytes int64
		started := time.Now()
		for i := int64(0); i < 16; i++ {
			path := filepath.Join(dir, fmt.Sprintf("source-%02d.parquet", i))
			source := byteVolumeRawSource(name, i*copies/16, (i+1)*copies/16)
			if _, err := db.ExecContext(ctx, "COPY (SELECT record_id,revision,raw_bytes,content_hash FROM "+source+") TO "+bulkSQLLiteral(path)+" (FORMAT PARQUET, COMPRESSION ZSTD)"); err != nil {
				t.Fatal(err)
			}
			// Exact multiset comparison catches extras, missing IDs, changed raw
			// bytes/revision and duplicate identities; counts alone are insufficient.
			retainedPath := fmt.Sprintf("%sdata/%02d.parquet", root, i)
			var differences int64
			if err := db.QueryRowContext(ctx, `WITH regenerated AS (SELECT record_id,revision,content_hash FROM read_parquet(?)),
retained AS (SELECT record_id,revision,content_hash FROM read_parquet(?))
SELECT count(*) FROM ((SELECT * FROM regenerated EXCEPT ALL SELECT * FROM retained)
UNION ALL (SELECT * FROM retained EXCEPT ALL SELECT * FROM regenerated))`, path, retainedPath).Scan(&differences); err != nil || differences != 0 {
				t.Fatal("retained raw identity mismatch", name, i, differences, err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			sourceBytes += info.Size()
			unit := schemacatalog.SourceUnit{ID: fmt.Sprintf("%064x", i+1), Version: hashString(retainedPath), MaxRecords: copies * int64(len(records[name])) / 16, MaxBytes: info.Size()}
			units, paths[unit.ID] = append(units, unit), path
			if err := indexCostStream(ctx, db, path, func(r fieldValueBulkRecord) error { return profiler.Observe(r.Raw) }); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("index_cost_source %s", mustJSON(map[string]any{"copies": copies, "collection": name, "records": profiler.Summary().RecordsSeen, "private_source_bytes": sourceBytes, "seconds": time.Since(started).Seconds(), "exact_retained_identity": true}))
		stageCtx := WithFieldValuePhaseObserver(ctx, func(e FieldValuePhaseEvent) {
			t.Logf("index_cost_stage copies=%d collection=%s event=%s", copies, name, mustJSON(e))
		})
		plan, err := prepareFieldValueGroupPlan(stageCtx, filepath.Join(dir, "index"), namespace, profiler.Summary(), profiler.DiscoverySignatures(),
			fieldvalue.SourceCut{TableUUID: "00000000-0000-0000-0000-000000000001", Snapshot: strconv.FormatInt(copies, 10)}, units, extractor, 16, FieldValueBulkOptions{},
			func(ctx context.Context, unit schemacatalog.SourceUnit, yield func(fieldValueBulkRecord) error) error {
				return indexCostStream(ctx, db, paths[unit.ID], yield)
			})
		if err != nil || plan.SourceRecords != copies*int64(len(records[name])) || plan.IndexedRecords != plan.SourceRecords {
			t.Fatal("index preparation", name, err)
		}
		var bytes int64
		for _, f := range append(append([]FieldValueBulkFile(nil), plan.OccurrenceFiles...), plan.PostingFiles...) {
			bytes += f.FileBytes
		}
		stagedBytes += bytes
		if sourceBytes+bytes > 2<<30 {
			t.Fatal("private staging exceeds frozen 2GiB budget")
		}
		started = time.Now()
		if _, err := writer.ApplyBulkGroup(ctx, filepath.Join(dir, "index")); err != nil {
			t.Fatal(err)
		}
		t.Logf("index_cost_publish %s", mustJSON(map[string]any{"copies": copies, "collection": name, "seconds": time.Since(started).Seconds(), "occurrence_rows": plan.OccurrenceRows, "posting_rows": plan.PostingRows, "parquet_bytes": bytes, "selected_fields": plan.SelectedFieldIDs}))
		totalOccurrences += plan.OccurrenceRows
		totalPostings += plan.PostingRows
		o, _ := writer.SnapshotTable(plan.Scope)
		p, _ := writer.PostingSnapshotTable(plan.Scope)
		tables[o], tables[p] = true, true
		finishScratch()
		// Only disposable test-owned staging, after successful bucket registration.
		// Derived bucket data and its retained snapshots remain untouched.
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
	}
	var names []string
	for name := range tables {
		names = append(names, name)
	}
	sort.Strings(names)
	client := s3.New(s3.Options{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("count-task-test", "count-task-local-test", ""), BaseEndpoint: aws.String("http://objects:9000"), UsePathStyle: true})
	inventory := func(phase string) {
		t.Helper()
		var snapshots []TableSnapshot
		// Include empty provisioned shards and their metadata, not just used tables.
		for i := 0; i < 16; i++ {
			for _, suffix := range []string{"", "_p"} {
				s, err := load(ctx, fmt.Sprintf("occurrences_v4_s%04x%s", i, suffix))
				if err != nil {
					t.Fatal(err)
				}
				snapshots = append(snapshots, s)
			}
		}
		objects, err := indexCostObjectInventory(ctx, client, snapshots)
		if err != nil || objects.Bytes < stagedBytes {
			t.Fatal("incomplete owned object inventory", objects, stagedBytes, err)
		}
		t.Logf("index_cost_inventory copies=%d phase=%s objects=%s", copies, phase, mustJSON(objects))
	}
	inventory("published")
	// The standard posting compactor is explicitly drained, including its final
	// no-op and old retained files. No queue timestamps, TTLs or pins are changed.
	config.Observe = func(_ MaintenanceJob, wire []byte, err error) {
		t.Logf("index_cost_maintenance copies=%d success=%t report=%s", copies, err == nil, strings.TrimSpace(string(wire)))
		if !json.Valid(wire) {
			t.Error("missing/invalid maintenance cost report")
		}
	}
	config.Timing = func(total, firstOutput time.Duration) {
		t.Logf("index_cost_maintenance_timing copies=%d seconds=%.6f first_output_seconds=%.6f", copies, total.Seconds(), firstOutput.Seconds())
	}
	maintenance, err := NewMaintenanceCommand(config, load)
	if err != nil {
		t.Fatal(err)
	}
	defer maintenance.Close()
	for _, table := range names {
		if !strings.HasSuffix(table, "_p") {
			continue
		}
		for turn := 1; ; turn++ {
			if turn > 64 {
				t.Fatal("posting maintenance did not drain within 64 bounded turns", table)
			}
			base, err := load(ctx, table)
			if err != nil {
				t.Fatal(err)
			}
			out, err := maintenance.CompactFieldValue(ctx, table, fmt.Sprintf("index_cost_%s_%d", table, turn), int64(turn), base)
			if err != nil {
				t.Fatal("posting maintenance", err)
			}
			if out.Noop {
				break
			}
		}
	}
	inventory("maintained_retaining_history")
	var occurrenceRows, postingRows int64
	for _, name := range names {
		s, err := load(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		var rows int64
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM iceberg_scan(?,snapshot_from_id:=?)", s.MetadataLocation, s.SnapshotID).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(name, "_p") {
			postingRows += rows
		} else {
			occurrenceRows += rows
		}
	}
	if occurrenceRows != totalOccurrences || postingRows != totalPostings {
		t.Fatal("published index population mismatch", occurrenceRows, totalOccurrences, postingRows, totalPostings)
	}
	t.Logf("index_cost_complete %s", mustJSON(map[string]any{"copies": copies, "namespace": namespace, "source_records": copies * 11, "occurrence_rows": occurrenceRows, "posting_rows": postingRows, "staged_parquet_bytes": stagedBytes, "maintenance_drained": true, "frozen_query_screen_run": false}))
}
