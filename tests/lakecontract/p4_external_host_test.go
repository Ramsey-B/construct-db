package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

type p4ExternalPublishResult struct {
	collection string
	logical    int64
	after      collectionapi.After
	err        error
}

const p4ExternalBatchRecords = 120

func p4ExternalPolicy(t *testing.T) *schemacatalog.InferredPolicy {
	t.Helper()
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-sketch-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err = json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	if err = policy.Validate(); err != nil {
		t.Fatal(err)
	}
	return &policy
}

func p4ExternalRetained(t *testing.T, workers bool) (string, *sql.DB, *lakerecords.Admission, *schemacatalog.InferredPolicy, *acceptanceHTTP, treeFixture, map[string]schemacatalog.AutomaticRelationshipRecord) {
	t.Helper()
	warehouse := os.Getenv("LAKE_P4_RETAINED_WAREHOUSE")
	if warehouse == "" {
		t.Fatal("LAKE_P4_RETAINED_WAREHOUSE is required")
	}
	requireP4ExternalBoundary(t)
	if lakeTestS3Flavor() != "aws" {
		t.Fatal("external retained scale phases require the AWS S3 provider chain")
	}
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	store = store.WithSubtreeProjections()
	store, err = store.WithPublicationSnapshotLoader(lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	store = projectionPublisherFixture(t, store, lakeTestBucketOrigin())
	admission, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	policy := p4ExternalPolicy(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: policy, noWorkers: !workers}
	h.open()
	t.Cleanup(h.close)
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTreeWithin(t, h, &tree, nil, 10*time.Minute)
	relationships := p4DiscoverRelationshipsWithin(t, h, tree, 2*time.Minute)
	return warehouse, db, admission, policy, h, tree, relationships
}

func p4ExternalExecute(t *testing.T, reader *acceptanceHTTP, test struct {
	name string
	q    collectionapi.Query
	want p4Expected
}) (collectionapi.Result, time.Duration) {
	t.Helper()
	started := time.Now()
	body := reader.expect("primary", "assets", http.MethodPost, "/queries/execute", test.q, "", http.StatusOK)
	elapsed := time.Since(started)
	var result collectionapi.Result
	if err := json.Unmarshal(body, &result); err != nil {
		t.Fatal(err)
	}
	p4Grade(t, test.name, test.want, result)
	return result, elapsed
}

func p4Percentile(values []time.Duration, percentile int) time.Duration {
	copyValues := append([]time.Duration(nil), values...)
	sort.Slice(copyValues, func(i, j int) bool { return copyValues[i] < copyValues[j] })
	index := (len(copyValues)*percentile + 99) / 100
	if index < 1 {
		index = 1
	}
	return copyValues[index-1]
}

func p4MaintenanceCommand(t *testing.T, warehouse string) *lakerecords.MaintenanceCommand {
	t.Helper()
	binary := os.Getenv("LAKE_MAINTENANCE_BINARY")
	if binary == "" {
		binary = "lake-compact"
	}
	environment := append(os.Environ(),
		"GOMAXPROCS=2",
		"LAKE_MAINTENANCE_S3_ENDPOINT="+lakeTestStorageProfileEndpoint(),
		"LAKE_MAINTENANCE_S3_REGION="+lakeTestRegion(),
	)
	// MinIO uses the explicit local pair. AWS deliberately leaves the pair out
	// so FileIO follows the instance/container credential chain.
	if lakeTestS3Flavor() != "aws" {
		environment = append(environment,
			"LAKE_MAINTENANCE_S3_KEY="+lakeTestAccessKey(),
			"LAKE_MAINTENANCE_S3_SECRET="+lakeTestSecretKey(),
		)
	}
	command, err := lakerecords.NewMaintenanceCommand(lakerecords.MaintenanceCommandConfig{
		Binary: binary, Catalog: lakeTestCatalogEndpoint(), Warehouse: warehouse,
		Namespace: "generic", ReuseProcess: true, Env: environment,
	}, lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	return command
}

// p4StartAutomaticMaintenance runs the same selector and isolated executor as
// the production collection host. Publication and compaction overlap; the
// admission layer serializes only conflicting table commits, not reads or
// writes to independent collections.
func p4StartAutomaticMaintenance(t *testing.T, a *lakerecords.Admission, warehouse string) (*lakerecords.MaintenanceCommand, func()) {
	t.Helper()
	command := p4MaintenanceCommand(t, warehouse)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 2)
	observe := func(stage string) func(error) {
		return func(err error) {
			if err != nil && ctx.Err() == nil {
				t.Logf("automatic maintenance %s retry: %v", stage, err)
			}
		}
	}
	go func() { done <- a.RunMaintenanceSelection(ctx, command, observe("selection")) }()
	go func() { done <- a.RunMaintenance(ctx, command, 20*time.Millisecond, observe("execution")) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			<-done
			<-done
			if err := command.Close(); err != nil {
				t.Errorf("close maintenance command: %v", err)
			}
		})
	}
	return command, stop
}

func p4WaitAutomaticMaintenance(t *testing.T, ctx context.Context, db *sql.DB, warehouse string, command *lakerecords.MaintenanceCommand, maxFiles int64) map[string]int64 {
	t.Helper()
	for ctx.Err() == nil {
		files := make(map[string]int64, len(p4Collections))
		ready := true
		for _, collection := range p4Collections {
			layout, err := command.InspectMaintenance(ctx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection})
			if err != nil {
				ready = false
				break
			}
			files[collection] = layout.DataFiles
			if layout.DataFiles > maxFiles {
				ready = false
			}
		}
		var completed int
		if ready {
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.maintenance WHERE namespace=$1 AND complete`, warehouse).Scan(&completed); err != nil {
				t.Fatal(err)
			}
			ready = completed == len(p4Collections)
		}
		if ready {
			return files
		}
		select {
		case <-ctx.Done():
			break
		case <-time.After(250 * time.Millisecond):
		}
	}
	t.Fatal("automatic maintenance did not reach the bounded file layout", ctx.Err())
	return nil
}

// p4PublishRangeConcurrent preserves ordering within each Iceberg table while
// exercising the admission layer's documented ability to publish independent
// collections concurrently. Each batch stays below both production admission
// limits: 128 records and 8 MiB of input. The fixture's base64 expansion makes
// 128 records exceed the byte limit, so this gate freezes 120.
func p4PublishRangeConcurrent(ctx context.Context, a *lakerecords.Admission, begin, end int) (int64, map[string]collectionapi.After, error) {
	results := make(chan p4ExternalPublishResult, len(p4Collections))
	var wg sync.WaitGroup
	for _, collection := range p4Collections {
		collection := collection
		wg.Add(1)
		go func() {
			defer wg.Done()
			result := p4ExternalPublishResult{collection: collection}
			c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}
			for start := begin; start < end; start += p4ExternalBatchRecords {
				writes := make([]lakerecords.Write, 0, min(p4ExternalBatchRecords, end-start))
				for i := start; i < min(start+p4ExternalBatchRecords, end); i++ {
					raw := p4VolumeRaw(collection, i)
					result.logical += int64(len(raw))
					id := fmt.Sprintf("r%06d", i)
					key := jsonprofile.RecordKey{Collection: c, RecordID: id}
					op, err := a.IssueOperation(ctx, key)
					if err != nil {
						result.err = err
						results <- result
						return
					}
					writes = append(writes, lakerecords.Write{Key: key, OperationID: op, Raw: []byte(raw)})
					result.after = collectionapi.After{RecordID: id, OperationID: op}
				}
				if _, err := a.Submit(ctx, writes); err != nil {
					result.err = err
					results <- result
					return
				}
				for {
					complete := true
					for _, write := range writes {
						receipt, err := a.Receipt(ctx, write.Key, write.OperationID)
						if err != nil {
							result.err = err
							results <- result
							return
						}
						if !receipt.Complete {
							complete = false
							break
						}
					}
					if complete {
						break
					}
					worked, err := a.Step(ctx)
					if err != nil {
						result.err = err
						results <- result
						return
					}
					if !worked {
						select {
						case <-ctx.Done():
							result.err = ctx.Err()
							results <- result
							return
						case <-time.After(20 * time.Millisecond):
						}
					}
				}
			}
			results <- result
		}()
	}
	go func() {
		wg.Wait()
		close(results)
	}()
	var logical int64
	after := make(map[string]collectionapi.After, len(p4Collections))
	for result := range results {
		if result.err != nil {
			return 0, nil, fmt.Errorf("publish %s: %w", result.collection, result.err)
		}
		logical += result.logical
		after[result.collection] = result.after
	}
	return logical, after, nil
}

func TestLakeP4ConcurrentPublisher(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_CONCURRENT_SMOKE") != "1" {
		t.Skip("explicit bucket-backed concurrent publisher smoke only")
	}
	_, _, store, admission, _ := projectedQueueFixture(t)
	policy := lakerecords.DefaultAdmissionPolicy()
	policy.Receipts = 2048
	if err := admission.Configure(context.Background(), policy); err != nil {
		t.Fatal(err)
	}
	for _, collection := range p4Collections {
		if err := store.EnsureCollection(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	logical, after, err := p4PublishRangeConcurrent(ctx, admission, 0, 256)
	if err != nil {
		t.Fatal(err)
	}
	if logical < 48<<20 || len(after) != len(p4Collections) {
		t.Fatalf("concurrent publication incomplete: bytes=%d collections=%d", logical, len(after))
	}
	for _, collection := range p4Collections {
		key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}, RecordID: "r000255"}
		record, err := store.Get(context.Background(), key)
		if err != nil || string(record.Raw) != p4VolumeRaw(collection, 255) {
			t.Fatalf("final raw mismatch for %s: %v", collection, err)
		}
	}
}

// TestLakeP4SketchAuthority proves the complete local path that the external
// P4 run exposed as its bottleneck: compact online while publishing projected
// bucket data, profile it, nominate
// value-free overlap candidates, authorize strong candidates from bounded KMV
// evidence without an exact table scan, reject low-cardinality boolean noise,
// and execute aggregate/multi-join/raw-result queries through those edges.
func TestLakeP4SketchAuthority(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_SKETCH_AUTHORITY") != "1" {
		t.Skip("explicit bucket-backed sketch-authority gate only")
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-sketch-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err = json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	if err = policy.Validate(); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	warehouse, db, store, admission, _ := projectedQueueFixture(t)
	admissionPolicy := lakerecords.DefaultAdmissionPolicy()
	admissionPolicy.Receipts = 2048
	if err = admission.Configure(context.Background(), admissionPolicy); err != nil {
		t.Fatal(err)
	}
	for _, collection := range p4Collections {
		if err = store.EnsureCollection(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	maintenance, stopMaintenance := p4StartAutomaticMaintenance(t, admission, warehouse)
	defer stopMaintenance()
	const records = 960
	logical, after, err := p4PublishRangeConcurrent(ctx, admission, 0, records)
	if err != nil {
		t.Fatal(err)
	}
	compactedFiles := p4WaitAutomaticMaintenance(t, ctx, db, warehouse, maintenance, 5)
	stopMaintenance()
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTreeWithin(t, h, &tree, after, 2*time.Minute)
	relationshipStarted := time.Now()
	relationships := p4DiscoverRelationshipsWithin(t, h, tree, 30*time.Second)
	relationshipElapsed := time.Since(relationshipStarted)
	p4WaitProjectionArtifacts(t, ctx, db, warehouse)
	for name, relation := range relationships {
		if relation.Evidence.Inference == nil || relation.Evidence.Inference.Version != schemacatalog.SketchInferredRelationshipVersion ||
			relation.Evidence.Statistical == nil || relation.Evidence.Exact.Valid() {
			t.Fatalf("%s was not authorized by statistical sketch evidence: %+v", name, relation.Evidence)
		}
	}
	if os.Getenv("LAKE_P4_MATCHING_DIAGNOSTIC") == "1" {
		p4RunMatchingDiagnostic(t, warehouse, db, admission, &policy, tree, relationships, records)
	}
	p4RunQueries(t, warehouse, db, admission, &policy, tree, relationships, records)
	t.Logf("p4_sketch_authority warehouse=%s records_per_collection=%d logical_raw_bytes=%d compacted_files=%v relationship_ready_ms=%d total_ms=%d", warehouse, records, logical, compactedFiles, relationshipElapsed.Milliseconds(), time.Since(started).Milliseconds())
}

// requireP4ExternalBoundary prevents the remote qualification from silently
// collapsing back into the ordinary one-VM Compose fixture. The declared value
// is evidence metadata, not proof of independent hardware; the run report must
// still name the actual VM/host and provider.
func requireP4ExternalBoundary(t *testing.T) string {
	t.Helper()
	boundary := os.Getenv("LAKE_P4_EXTERNAL_BOUNDARY")
	if boundary != "separate-vm" && boundary != "separate-host" {
		t.Fatal("LAKE_P4_EXTERNAL_BOUNDARY must be separate-vm or separate-host")
	}
	for _, key := range []string{"LAKE_TEST_CATALOG_ORIGIN", "LAKE_TEST_BUCKET_ORIGIN", "LAKE_TEST_STORAGE_PROFILE_ENDPOINT", "LAKE_TEST_CONTROL_DSN"} {
		if os.Getenv(key) == "" {
			t.Fatalf("%s is required for external qualification", key)
		}
	}
	for _, endpoint := range []string{lakeTestCatalogOrigin(), lakeTestBucketOrigin()} {
		u, err := url.Parse(endpoint)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			t.Fatalf("external endpoint must be an HTTP(S) origin: %q", endpoint)
		}
		host := strings.ToLower(u.Hostname())
		if host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "catalog" || host == "minio" || host == "postgres" {
			t.Fatalf("external qualification endpoint collapsed to the local fixture: %q", endpoint)
		}
	}
	return boundary
}

// TestLakeP4ExternalHostPreCompaction retains its historical name so existing
// launch automation remains compatible. The active gate now runs production
// automatic maintenance during publication and requires a bounded live-file
// layout before exact queries. The warehouse name is logged for diagnosis.
func TestLakeP4ExternalHostPreCompaction(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_EXTERNAL") != "1" {
		t.Skip("explicit external-host P4 qualification only")
	}
	boundary := requireP4ExternalBoundary(t)
	if capacityFile("cpu.max") != "400000 100000" || capacityFile("memory.max") != "4294967296" {
		t.Fatal("P4 external publication gate requires frozen 4 CPU / 4 GiB application profile")
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-sketch-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err = json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	if err = policy.Validate(); err != nil {
		t.Fatal(err)
	}

	beforeEvents := sustainedMemoryEvents()
	started := time.Now()
	warehouse, db, store, admission, _ := projectedQueueFixture(t)
	admissionPolicy := lakerecords.DefaultAdmissionPolicy()
	admissionPolicy.Receipts = 32768
	if err := admission.Configure(context.Background(), admissionPolicy); err != nil {
		t.Fatal(err)
	}
	for _, collection := range p4Collections {
		if err := store.EnsureCollection(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}); err != nil {
			t.Fatal(err)
		}
	}
	phaseContext, cancelPhase := context.WithDeadline(context.Background(), started.Add(40*time.Minute))
	defer cancelPhase()
	maintenance, stopMaintenance := p4StartAutomaticMaintenance(t, admission, warehouse)
	defer stopMaintenance()
	logical, after, err := p4PublishRangeConcurrent(phaseContext, admission, 0, 16384)
	if err != nil {
		t.Fatal(err)
	}
	compactedFiles := p4WaitAutomaticMaintenance(t, phaseContext, db, warehouse, maintenance, 16)
	stopMaintenance()
	seedElapsed := time.Since(started)
	t.Logf("p4_external_layout warehouse=%s live_files=%v seed_ms=%d", warehouse, compactedFiles, seedElapsed.Milliseconds())
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTreeWithin(t, h, &tree, after, 7*time.Minute)
	relationshipStarted := time.Now()
	relationships := p4DiscoverRelationshipsWithin(t, h, tree, 10*time.Minute)
	relationshipElapsed := time.Since(relationshipStarted)
	artifactContext, cancelArtifact := context.WithTimeout(context.Background(), 2*time.Minute)
	p4WaitProjectionArtifacts(t, artifactContext, db, warehouse)
	cancelArtifact()
	physical, files := p4PhysicalBytesWithin(t, warehouse, 10*time.Minute)
	if logical < 4<<30 || physical < 3<<30 {
		t.Fatalf("P4 external byte rung is not physical: logical=%d/%d parquet=%d/%d", logical, int64(4<<30), physical, int64(3<<30))
	}
	if os.Getenv("LAKE_P4_MATCHING_DIAGNOSTIC") == "1" {
		p4RunMatchingDiagnostic(t, warehouse, db, admission, &policy, tree, relationships, 16384)
		t.Log("P4 matching diagnostic completed; this diagnostic-only run is not a product query-gate pass")
		return
	}
	p4RunQueries(t, warehouse, db, admission, &policy, tree, relationships, 16384)
	afterEvents := sustainedMemoryEvents()
	for _, event := range []string{"oom", "oom_kill", "oom_group_kill"} {
		if afterEvents[event]-beforeEvents[event] != 0 {
			t.Fatalf("P4 external rung produced memory event %s=%d", event, afterEvents[event]-beforeEvents[event])
		}
	}
	if elapsed := time.Since(started); elapsed > 40*time.Minute {
		t.Fatalf("P4 external publication/maintenance/discovery/query phase exceeded 40 minutes: %s", elapsed)
	}
	t.Logf("p4_external_automatic_maintenance boundary=%s warehouse=%s records_per_collection=16384 logical_raw_bytes=%d parquet_compressed_column_bytes=%d live_files=%d per_collection_files=%v seed_ms=%d relationship_ready_ms=%d total_ms=%d memory_current=%s memory_peak=%s memory_events=%q", boundary, warehouse, logical, physical, files, compactedFiles, seedElapsed.Milliseconds(), relationshipElapsed.Milliseconds(), time.Since(started).Milliseconds(), capacityFile("memory.current"), capacityFile("memory.peak"), capacityFile("memory.events"))
}

// TestLakeP4ExternalHostRetainedCompletion resumes the immutable warehouse left
// by a failed pre-compaction run. It exists so a profiler/checkpoint defect can
// be corrected and requalified without paying to republish the multi-GiB corpus.
// All relationship, negative-control, exact-query and memory gates are unchanged.
func TestLakeP4ExternalHostRetainedCompletion(t *testing.T) {
	warehouse := os.Getenv("LAKE_P4_RETAINED_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_EXTERNAL") != "1" || warehouse == "" {
		t.Skip("explicit retained external-host P4 qualification only")
	}
	boundary := requireP4ExternalBoundary(t)
	if capacityFile("cpu.max") != "400000 100000" || capacityFile("memory.max") != "4294967296" {
		t.Fatal("P4 external retained gate requires frozen 4 CPU / 4 GiB application profile")
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-sketch-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err = json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	if err = policy.Validate(); err != nil {
		t.Fatal(err)
	}

	beforeEvents := sustainedMemoryEvents()
	started := time.Now()
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithPublicationSnapshotLoader(lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	admission, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy}
	maintenance, stopMaintenance := p4StartAutomaticMaintenance(t, admission, warehouse)
	defer stopMaintenance()
	maintenanceContext, cancelMaintenance := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancelMaintenance()
	compactedFiles := p4WaitAutomaticMaintenance(t, maintenanceContext, db, warehouse, maintenance, 16)
	stopMaintenance()
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTreeWithin(t, h, &tree, nil, 10*time.Minute)
	schemaElapsed := time.Since(started)
	relationshipStarted := time.Now()
	relationships := p4DiscoverRelationshipsWithin(t, h, tree, 10*time.Minute)
	relationshipElapsed := time.Since(relationshipStarted)
	artifactContext, cancelArtifact := context.WithTimeout(context.Background(), 2*time.Minute)
	p4WaitProjectionArtifacts(t, artifactContext, db, warehouse)
	cancelArtifact()
	physical, files := p4PhysicalBytesWithin(t, warehouse, 10*time.Minute)
	if physical < 3<<30 {
		t.Fatalf("P4 external retained byte rung is not physical: parquet=%d/%d", physical, int64(3<<30))
	}
	if os.Getenv("LAKE_P4_MATCHING_DIAGNOSTIC") == "1" {
		p4RunMatchingDiagnostic(t, warehouse, db, admission, &policy, tree, relationships, 16384)
		t.Log("P4 retained matching diagnostic completed; this diagnostic-only run is not a product query-gate pass")
		return
	}
	p4RunQueries(t, warehouse, db, admission, &policy, tree, relationships, 16384)
	afterEvents := sustainedMemoryEvents()
	for _, event := range []string{"oom", "oom_kill", "oom_group_kill"} {
		if afterEvents[event]-beforeEvents[event] != 0 {
			t.Fatalf("P4 external retained rung produced memory event %s=%d", event, afterEvents[event]-beforeEvents[event])
		}
	}
	if elapsed := time.Since(started); elapsed > 30*time.Minute {
		t.Fatalf("P4 external retained discovery/query phase exceeded 30 minutes: %s", elapsed)
	}
	t.Logf("p4_external_retained boundary=%s warehouse=%s records_per_collection=16384 parquet_compressed_column_bytes=%d live_files=%d per_collection_files=%v schema_ready_ms=%d relationship_ready_ms=%d total_ms=%d memory_current=%s memory_peak=%s memory_events=%q", boundary, warehouse, physical, files, compactedFiles, schemaElapsed.Milliseconds(), relationshipElapsed.Milliseconds(), time.Since(started).Milliseconds(), capacityFile("memory.current"), capacityFile("memory.peak"), capacityFile("memory.events"))
}

// TestLakeP4ExternalLargeQuery qualifies the frozen single-reader envelope over
// the retained 4-GiB logical AWS fixture. It deliberately reuses the immutable
// warehouse produced by the publication phase instead of republishing data.
func TestLakeP4ExternalLargeQuery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_EXTERNAL_LARGE_QUERY") != "1" {
		t.Skip("explicit retained external-host large-query phase only")
	}
	if capacityFile("cpu.max") != "200000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("P4 external large-query phase requires frozen 2 CPU / 2 GiB application profile")
	}
	beforeEvents := sustainedMemoryEvents()
	warehouse, _, admission, policy, _, tree, relationships := p4ExternalRetained(t, false)
	reader := &acceptanceHTTP{t: t, warehouse: warehouse, db: queueControl(t), a: admission, inferredPolicy: policy, noWorkers: true}
	reader.open()
	defer reader.close()
	queries := p4Queries(t, tree, relationships, 16384)
	latencies := make([]time.Duration, 0, 12)
	sources := make(map[string]collectionapi.Result, len(queries))
	for run := 0; run < 3; run++ {
		for _, query := range queries {
			result, elapsed := p4ExternalExecute(t, reader, struct {
				name string
				q    collectionapi.Query
				want p4Expected
			}{name: fmt.Sprintf("%s/run-%d", query.name, run+1), q: query.q, want: query.want})
			latencies = append(latencies, elapsed)
			if first, ok := sources[query.name]; ok {
				if !reflect.DeepEqual(result.Collections, first.Collections) || !reflect.DeepEqual(result.Relationships, first.Relationships) || result.Generation != first.Generation || result.Source != first.Source {
					t.Fatal("large-query source vector changed without a write", query.name)
				}
			} else {
				sources[query.name] = result
			}
			t.Logf("p4_external_large_query name=%s run=%d elapsed_ms=%d", query.name, run+1, elapsed.Milliseconds())
		}
	}
	afterEvents := sustainedMemoryEvents()
	for _, event := range []string{"oom", "oom_kill", "oom_group_kill"} {
		if afterEvents[event]-beforeEvents[event] != 0 {
			t.Fatalf("P4 external large-query phase produced memory event %s=%d", event, afterEvents[event]-beforeEvents[event])
		}
	}
	t.Logf("P4_EXTERNAL_LARGE_RESULT warehouse=%s exact=12 p50_ms=%d p95_ms=%d memory_current=%s memory_peak=%s memory_events=%q", warehouse, p4Percentile(latencies, 50).Milliseconds(), p4Percentile(latencies, 95).Milliseconds(), capacityFile("memory.current"), capacityFile("memory.peak"), capacityFile("memory.events"))
}

// TestLakeP4ExternalReplicaArm runs one frozen arm of the AWS independent-reader
// comparison. Historical snapshots stay pinned while ordinary HTTP replacements
// publish; current results are then rebuilt and graded independently.
func TestLakeP4ExternalReplicaArm(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_EXTERNAL_REPLICA") != "1" {
		t.Skip("explicit retained external-host replica arm only")
	}
	readers, err := strconv.Atoi(os.Getenv("LAKE_P4_RESOURCE_READERS"))
	if err != nil || (readers != 1 && readers != 2) {
		t.Fatal("LAKE_P4_RESOURCE_READERS must be 1 or 2")
	}
	wantCPU := map[int]string{1: "200000 100000", 2: "400000 100000"}[readers]
	wantMemory := map[int]string{1: "2147483648", 2: "4294967296"}[readers]
	if capacityFile("cpu.max") != wantCPU || capacityFile("memory.max") != wantMemory {
		t.Fatalf("P4 external replica profile mismatch: readers=%d cpu=%s memory=%s", readers, capacityFile("cpu.max"), capacityFile("memory.max"))
	}
	beforeEvents := sustainedMemoryEvents()
	warehouse, db, admission, policy, writer, tree, relationships := p4ExternalRetained(t, true)
	allQueries := p4Queries(t, tree, relationships, 16384)
	type queryCase struct {
		name     string
		query    collectionapi.Query
		want     p4Expected
		snapshot collectionapi.QuerySnapshot
		pinned   collectionapi.Result
	}
	queries := make([]queryCase, len(allQueries))
	for i, query := range allQueries {
		queries[i] = queryCase{name: query.name, query: query.q, want: query.want}
		body := writer.expect("primary", "assets", http.MethodPost, "/queries/snapshots/start", query.q, "", http.StatusOK)
		if err := json.Unmarshal(body, &queries[i].pinned); err != nil || queries[i].pinned.Snapshot == nil {
			t.Fatalf("missing P4 external pinned snapshot: %v %s", err, body)
		}
		p4Grade(t, query.name+"/pin", query.want, queries[i].pinned)
		queries[i].snapshot = *queries[i].pinned.Snapshot
	}

	readerServers := make([]*acceptanceHTTP, readers)
	for i := range readerServers {
		readerServers[i] = &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: policy, noWorkers: true}
		readerServers[i].open()
		defer readerServers[i].close()
	}
	type task struct{ wave, query int }
	type answer struct {
		task
		elapsed time.Duration
		result  collectionapi.Result
		err     error
		writes  int64
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	var submitted atomic.Int64
	replacementIDs := make([]string, 24)
	replacementRaw := make([]string, 24)
	for i := range replacementIDs {
		recordIndex := 1000 + readers*100 + i
		replacementIDs[i] = fmt.Sprintf("r%06d", recordIndex)
		replacementRaw[i] = p4ReplacementRaw(t, recordIndex, readers, i)
	}
	jobs := make(chan task, 48)
	answers := make(chan answer, 48)
	var readWorkers sync.WaitGroup
	for reader := 0; reader < readers; reader++ {
		readWorkers.Add(1)
		go func(reader int) {
			defer readWorkers.Done()
			for job := range jobs {
				before := submitted.Load()
				started := time.Now()
				body, replayErr := p4ResourceReplay(ctx, readerServers[reader].server.URL, queries[job.query].snapshot, queries[job.query].query)
				out := answer{task: job, elapsed: time.Since(started), err: replayErr, writes: submitted.Load() - before}
				if replayErr == nil {
					out.err = json.Unmarshal(body, &out.result)
				}
				answers <- out
			}
		}(reader)
	}

	armStarted := time.Now()
	afterWrites := make(chan map[string]collectionapi.After, 1)
	writerDone := make(chan error, 1)
	go func() {
		latest := map[string]collectionapi.After{}
		for i := 0; i < 24; i++ {
			if err := workloadWait(ctx, armStarted.Add(time.Duration(i)*500*time.Millisecond)); err != nil {
				writerDone <- err
				return
			}
			id := replacementIDs[i]
			operationBody, writeErr := ingestHTTP(ctx, writer.server.URL, "assets", id, http.MethodPost, "/operations", "", "", http.StatusCreated)
			var operation struct {
				ID string `json:"operation_id"`
			}
			if writeErr == nil {
				writeErr = json.Unmarshal(operationBody, &operation)
				if operation.ID == "" {
					writeErr = fmt.Errorf("missing operation id")
				}
			}
			if writeErr == nil {
				_, writeErr = ingestHTTP(ctx, writer.server.URL, "assets", id, http.MethodPut, "", replacementRaw[i], operation.ID, http.StatusAccepted)
			}
			if writeErr != nil {
				writerDone <- writeErr
				return
			}
			latest["assets"] = collectionapi.After{RecordID: id, OperationID: operation.ID}
			submitted.Add(1)
		}
		afterWrites <- latest
		writerDone <- nil
	}()
	beforeCPU := capacityCPU()
	for wave := 0; wave < 12; wave++ {
		for query := range queries {
			jobs <- task{wave: wave, query: query}
		}
	}
	close(jobs)
	readWorkers.Wait()
	queryElapsed := time.Since(armStarted)
	close(answers)
	afterCPU := capacityCPU()
	for key, value := range beforeCPU {
		afterCPU[key] -= value
	}
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	writeAfter := <-afterWrites
	latencies := make([]time.Duration, 0, 48)
	overlaps := 0
	for answer := range answers {
		if answer.err != nil {
			t.Fatal(answer.err)
		}
		query := queries[answer.query]
		p4Grade(t, fmt.Sprintf("%s/reader-%d-wave-%d", query.name, readers, answer.wave), query.want, answer.result)
		if !reflect.DeepEqual(answer.result.Collections, query.pinned.Collections) || !reflect.DeepEqual(answer.result.Relationships, query.pinned.Relationships) || answer.result.Generation != query.pinned.Generation || answer.result.Source != query.pinned.Source {
			t.Fatal("external historical replay changed source vector")
		}
		if answer.writes > 0 {
			overlaps++
		}
		latencies = append(latencies, answer.elapsed)
	}
	if submitted.Load() != 24 || overlaps == 0 {
		t.Fatalf("external replica traffic did not overlap: writes=%d overlapping_queries=%d", submitted.Load(), overlaps)
	}
	p4RefreshTreeWithin(t, writer, &tree, writeAfter, 5*time.Minute)
	relationships = p4DiscoverRelationshipsWithin(t, writer, tree, 3*time.Minute)
	p4RunQueries(t, warehouse, db, admission, policy, tree, relationships, 16384)
	for i := range queries {
		writer.expect("primary", queries[i].snapshot.Collection, http.MethodPost, "/queries/snapshots/close", map[string]string{"token": queries[i].snapshot.Token}, "", http.StatusNoContent)
	}
	afterEvents := sustainedMemoryEvents()
	for _, event := range []string{"oom", "oom_kill", "oom_group_kill"} {
		if afterEvents[event]-beforeEvents[event] != 0 {
			t.Fatalf("P4 external replica arm produced memory event %s=%d", event, afterEvents[event]-beforeEvents[event])
		}
	}
	throughput := float64(len(latencies)) / queryElapsed.Seconds()
	cpuWire, _ := json.Marshal(afterCPU)
	t.Logf("P4_EXTERNAL_REPLICA_RESULT warehouse=%s readers=%d exact_historical=48 exact_current=8 writes=24 overlapping_queries=%d elapsed_ms=%d throughput_qps=%.6f p50_ms=%d p95_ms=%d cpu=%s memory_current=%s memory_peak=%s memory_events=%q", warehouse, readers, overlaps, queryElapsed.Milliseconds(), throughput, p4Percentile(latencies, 50).Milliseconds(), p4Percentile(latencies, 95).Milliseconds(), cpuWire, capacityFile("memory.current"), capacityFile("memory.peak"), capacityFile("memory.events"))
}

// TestLakeP4ExternalArtifactReclamation repeats the protected local lifecycle
// contract against real S3 using the EC2 role and the exact-key deleter.
func TestLakeP4ExternalArtifactReclamation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_EXTERNAL_ARTIFACT_RECLAIM") != "1" {
		t.Skip("explicit real-S3 projection artifact lifecycle phase only")
	}
	if capacityFile("cpu.max") != "200000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("P4 external artifact lifecycle phase requires frozen 2 CPU / 2 GiB application profile")
	}
	warehouse := os.Getenv("LAKE_P4_RETAINED_WAREHOUSE")
	if warehouse == "" {
		t.Fatal("LAKE_P4_RETAINED_WAREHOUSE is required")
	}
	requireP4ExternalBoundary(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithPublicationSnapshotLoader(lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	store = projectionPublisherFixture(t, store, lakeTestBucketOrigin())
	admission, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(ctx); err != nil {
		t.Fatal(err)
	}
	collection := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: fmt.Sprintf("artifact_lifecycle_%d", time.Now().UnixNano())}
	if err = store.EnsureCollection(ctx, collection); err != nil {
		t.Fatal(err)
	}
	reader, err := lakerecords.NewQueryReader(admission, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	first := newQueueWrite(t, admission, collection, "device", `{"name":"old","version":1}`)
	publishQueue(t, admission, first)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	if worked, stepErr := admission.ProjectionArtifactStep(ctx, reader); stepErr != nil || !worked {
		t.Fatal("first AWS projection artifact", worked, stepErr)
	}
	oldCut, err := reader.Capture(ctx, collection.TenantID, []string{collection.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var oldLocation string
	if err = db.QueryRowContext(ctx, `SELECT p.artifact_location FROM lake_admission.query_pins p JOIN lake_admission.collections c USING(namespace,scope) WHERE p.namespace=$1 AND c.tenant=$2 AND c.collection=$3 AND p.until_at>clock_timestamp() AND p.artifact_location IS NOT NULL`, warehouse, collection.TenantID, collection.CollectionID).Scan(&oldLocation); err != nil {
		t.Fatal(err)
	}
	second := newQueueWrite(t, admission, collection, "device", `{"name":"new","version":2}`)
	publishQueue(t, admission, second)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND tenant=$2 AND collection=$3)`, warehouse, collection.TenantID, collection.CollectionID); err != nil {
		t.Fatal(err)
	}
	if worked, stepErr := admission.ProjectionArtifactStep(ctx, reader); stepErr != nil || !worked {
		t.Fatal("replacement AWS projection artifact", worked, stepErr)
	}
	var currentLocation string
	if err = db.QueryRowContext(ctx, `SELECT a.location FROM lake_admission.projection_artifacts a JOIN lake_admission.collections c USING(namespace,scope) WHERE a.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, warehouse, collection.TenantID, collection.CollectionID).Scan(&currentLocation); err != nil {
		t.Fatal(err)
	}
	if oldLocation == currentLocation {
		t.Fatal("AWS projection replacement reused immutable object key")
	}
	command := p4MaintenanceCommand(t, warehouse)
	defer command.Close()
	if worked, reclaimErr := admission.ProjectionArtifactReclamationStep(ctx, command); reclaimErr != nil || worked {
		t.Fatal("live AWS cut did not protect its exact old artifact", worked, reclaimErr)
	}
	if err = reader.ReleaseCut(ctx, oldCut); err != nil {
		t.Fatal(err)
	}
	if worked, reclaimErr := admission.ProjectionArtifactReclamationStep(ctx, command); reclaimErr != nil || !worked {
		t.Fatal("released AWS artifact was not reclaimed", worked, reclaimErr)
	}
	var oldRows, currentRows int
	if err = db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2),(SELECT count(*) FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$3)`, warehouse, oldLocation, currentLocation).Scan(&oldRows, &currentRows); err != nil {
		t.Fatal(err)
	}
	if oldRows != 0 || currentRows != 1 {
		t.Fatal("AWS reclamation removed the wrong registry object", oldRows, currentRows)
	}
	fresh, err := reader.Capture(ctx, collection.TenantID, []string{collection.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.ReleaseCut(ctx, fresh)
	catalog := lakerecords.QueryCatalog{Tenant: collection.TenantID, Collections: map[string]lakerecords.QueryCollection{collection.CollectionID: {Fields: map[string]lakerecords.QueryField{"name": {Path: []string{"name"}, Type: "string"}}}}}
	plan := lakerecords.QueryPlan{Collection: collection.CollectionID, Output: "left", Mode: "records", Predicates: []lakerecords.QueryPredicate{{Side: "left", Field: "name", Op: "eq", Value: json.RawMessage(`"new"`)}}}
	result, err := reader.Execute(ctx, fresh, catalog, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 1 << 20})
	if err != nil || len(result.Records) != 1 || !strings.Contains(result.Strategy, "_artifact") || result.Records[0].Raw != string(second.Raw) {
		t.Fatal("current AWS artifact changed during old-object cleanup", result, err)
	}
	t.Logf("P4_EXTERNAL_ARTIFACT_RECLAIM_RESULT protected_old=true exact_old_deleted=true current_preserved=true old=%s current=%s", oldLocation, currentLocation)
}
