package lakerecords

// The retained cost fixture has synthetic raw-source identities. It cannot be
// granted production read authority. This fixture reconstructs the SAME records
// into fresh raw Iceberg tables, verifies their identity against the retained
// typed files, then runs the ordinary publication and coverage workers. Bulk
// fixture construction is explicitly not a measurement of HTTP ingestion.
import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
	"jsonstorage/internal/testutil/querywork"
)

func completeQueryReaderOpen(ctx context.Context) (*sql.DB, error) {
	db, err := preparedDecisionOpen(ctx)
	if err == nil {
		_, err = db.ExecContext(ctx, `DROP SECRET fixture_s3;
CREATE SECRET fixture_s3(TYPE S3,KEY_ID 'constructdb-reader-test',SECRET 'constructdb-reader-local-test',REGION 'us-east-1',ENDPOINT 'objects:9000',URL_STYLE 'path',USE_SSL false)`)
	}
	if err != nil && db != nil {
		db.Close()
	}
	return db, err
}

func completeQueryWriterOpen(ctx context.Context) (*sql.DB, error) {
	db, err := preparedDecisionOpen(ctx)
	if err == nil {
		_, err = db.ExecContext(ctx, "ATTACH 'trino_application' AS lake (TYPE iceberg, ENDPOINT 'http://catalog:8181/catalog', AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', REMOVE_FILES_ON_DELETE false)")
	}
	if err != nil && db != nil {
		db.Close()
	}
	return db, err
}

// Remap only logical aliases, not paths, data, physical projection order or
// predicates. Real posting lookups reject invented field IDs by design.
func completeQueryCatalogPlan(kind string) (queryspec.Catalog, queryspec.Plan, error) {
	cat, _, _ := querytest.PlanFixture()
	p := publishedCostPlan(kind)
	ids := map[string]map[string]string{}
	for name, collection := range cat.Collections {
		ids[name] = map[string]string{}
		fields := map[string]queryspec.Field{}
		for alias, field := range collection.Fields {
			id, err := selectionFieldID(cat.Tenant, name, field)
			if err != nil {
				return cat, p, err
			}
			ids[name][alias], fields[id] = id, field
		}
		collection.Fields = fields
		cat.Collections[name] = collection
	}
	for name, relation := range cat.Relations {
		for i := range relation.Pairs {
			pair := &relation.Pairs[i]
			pair.Left = ids[relation.Left][pair.Left]
			pair.Right = ids[relation.Right][pair.Right]
			for _, endpoint := range []struct {
				collection string
				transform  *schemacatalog.KeyTransform
			}{{relation.Left, pair.LeftTransform}, {relation.Right, pair.RightTransform}} {
				if endpoint.transform != nil {
					for j, alias := range endpoint.transform.Fields {
						endpoint.transform.Fields[j] = ids[endpoint.collection][alias]
					}
				}
			}
		}
		cat.Relations[name] = relation
	}
	for i := range p.Predicates {
		p.Predicates[i].Field = ids[p.Predicates[i].Side][p.Predicates[i].Field]
	}
	for i := range p.GroupBy {
		p.GroupBy[i] = ids[p.Output][p.GroupBy[i]]
	}
	if p.SumField != "" {
		p.SumField = ids[p.Output][p.SumField]
	}
	return cat, p, nil
}

func TestCompleteQueryStableFields(t *testing.T) {
	for _, kind := range []string{"sum", "groups", "field_selective"} {
		cat, p, err := completeQueryCatalogPlan(kind)
		if err != nil || p.ValidateShape() != nil {
			t.Fatal(kind, err, p)
		}
		for _, predicate := range p.Predicates {
			field, ok := cat.Collections[predicate.Side].Fields[predicate.Field]
			id, err := selectionFieldID(cat.Tenant, predicate.Side, field)
			if !ok || err != nil || id != predicate.Field {
				t.Fatal("invalid predicate binding", kind, predicate)
			}
		}
		for _, relation := range cat.Relations {
			for _, pair := range relation.Pairs {
				if _, ok := cat.Collections[relation.Left].Fields[pair.Left]; !ok && pair.LeftTransform == nil {
					t.Fatal("missing left endpoint")
				}
				if _, ok := cat.Collections[relation.Right].Fields[pair.Right]; !ok && pair.RightTransform == nil {
					t.Fatal("missing right endpoint")
				}
			}
		}
	}
}

func prepareCompleteQuerySource(t *testing.T, ctx context.Context, namespace string, copies int64) {
	preparePublishedQuerySource(t, ctx, namespace, copies, true)
}

func preparePublishedQuerySource(t *testing.T, ctx context.Context, namespace string, copies int64, retained bool) {
	t.Helper()
	store, err := New(completeQueryWriterOpen, "lake", namespace)
	if err != nil {
		t.Fatal(err)
	}
	load, err := indexCostLoader(ctx, namespace)
	if err != nil {
		t.Fatal(err)
	}
	register, err := NewBulkRegisterCommand(completeQueryMaintenanceConfig(namespace))
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithPublicationSnapshotLoader(load)
	if err == nil {
		store, err = store.WithBulkFileRegistrar(register)
	}
	if err != nil {
		t.Fatal(err)
	}
	control, err := sql.Open("pgx", "postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	admission, err := NewAdmission(control, store, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(ctx); err != nil {
		t.Fatal(err)
	}
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, records, _ := querytest.PlanFixture()
	for _, name := range []string{"assets", "people", "teams"} {
		started := time.Now()
		collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: name}
		if err := store.EnsureCollection(ctx, collection); err != nil {
			t.Fatal(err)
		}
		for unit := int64(0); retained && unit < 16; unit++ {
			source := byteVolumeRawSource(name, unit*copies/16, (unit+1)*copies/16)
			retained := fmt.Sprintf("s3://trino-application/byte_volume_1794337315590001982/r%d/%s/data/%02d.parquet", copies, name, unit)
			var differences int64
			query := `WITH generated AS (SELECT record_id,revision,content_hash FROM ` + source + `),
retained AS (SELECT record_id,revision,content_hash FROM read_parquet(?))
SELECT count(*) FROM ((SELECT * FROM generated EXCEPT ALL SELECT * FROM retained)
UNION ALL (SELECT * FROM retained EXCEPT ALL SELECT * FROM generated))`
			if err := db.QueryRowContext(ctx, query, retained).Scan(&differences); err != nil || differences != 0 {
				t.Fatal("original corpus differs", name, unit, differences, err)
			}
		}
		// Stream the unchanged logical corpus through the supported bulk planner
		// and publisher. Only that publisher may establish mutation identity.
		// Hash partitioning/sorting is production behavior, not a fixture proof.
		dir := filepath.Join(t.TempDir(), name)
		partitions := 16
		if !retained {
			// The larger generator needs more bounded staging units, not a
			// larger in-memory partition. Preserve the old frozen fixtures.
			partitions *= int((copies + 131071) / 131072)
		}
		plan, err := PrepareBulkImport(ctx, dir, collection, completeQueryBulkSource(db, name, copies), BulkPlanOptions{
			Partitions: partitions, Workers: 3, MaxPartitionBytes: 32 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		published, err := admission.PublishBulkPlan(ctx, "complete-query-"+name, dir)
		if err != nil {
			t.Fatal("supported bulk publication", name, preparedDecisionError(err))
		}
		physical, _ := tableName(collection)
		snapshot, err := load(ctx, physical)
		if err != nil {
			t.Fatal(err)
		}
		var count int64
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM iceberg_scan(?,snapshot_from_id:=?)", snapshot.MetadataLocation, snapshot.SnapshotID).Scan(&count); err != nil || count != copies*int64(len(records[name])) {
			t.Fatal("raw fixture count", name, count, err)
		}
		var identity bool
		if err = control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.record_identity_sources WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$4 AND version=$5)`, namespace, scopeKey(collection), snapshot.TableUUID, snapshot.SnapshotID, mutationIdentityVersion).Scan(&identity); err != nil || !identity {
			t.Fatal("publisher identity absent", name, err)
		}
		t.Logf("complete_query_source %s", mustJSON(map[string]any{"namespace": namespace, "collection": name, "copies": copies, "rows": count, "seconds": time.Since(started).Seconds(), "exact_retained_identity": retained, "plan": plan, "publication": published, "publisher_identity": identity}))
		// Publication and source verification are complete. Subsequent readers
		// use bucket files; do not retain all collections' temporary spool files
		// until the end of a large fixture. Durable source/evidence stays intact.
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal("published fixture spool cleanup", err)
		}
	}
	if retained {
		verifyCompleteQuerySource(t, ctx, namespace, copies)
	}
}

func completeQueryBulkSource(db *sql.DB, collection string, copies int64) BulkSource {
	return func(ctx context.Context, yield func(BulkInput) error) error {
		rows, err := db.QueryContext(ctx, "SELECT record_id,revision,operation_id,deleted,raw_bytes FROM "+byteVolumeRawSource(collection, 0, copies))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var input BulkInput
			if err = rows.Scan(&input.RecordID, &input.Revision, &input.OperationID, &input.Deleted, &input.Raw); err != nil {
				return err
			}
			if err = yield(input); err != nil {
				return err
			}
		}
		return rows.Err()
	}
}

func TestCompleteQueryBulkSource(t *testing.T) {
	db := stageTestDB(t)
	_, records, _ := querytest.PlanFixture()
	for _, collection := range []string{"assets", "people", "teams"} {
		seen := map[string]bool{}
		err := completeQueryBulkSource(db, collection, 4)(context.Background(), func(in BulkInput) error {
			if seen[in.RecordID] || in.Revision != 1 || in.OperationID != in.RecordID || in.Deleted || in.RawValidated || len(in.Raw) == 0 {
				t.Fatalf("invalid bulk source: %+v", in)
			}
			seen[in.RecordID] = true
			return nil
		})
		if err != nil || len(seen) != 4*len(records[collection]) {
			t.Fatal(collection, len(seen), err)
		}
	}
	stop := errors.New("stop streaming")
	calls := 0
	err := completeQueryBulkSource(db, "assets", 4)(context.Background(), func(BulkInput) error {
		calls++
		return stop
	})
	if !errors.Is(err, stop) || calls != 1 {
		t.Fatal("failed to stop at consumer error", calls, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := completeQueryBulkSource(db, "assets", 4)(ctx, func(BulkInput) error {
		t.Fatal("yield after cancellation")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation lost", err)
	}
}

func completeQueryMaintenanceConfig(namespace string) MaintenanceCommandConfig {
	return MaintenanceCommandConfig{Binary: "/usr/local/bin/lake-compact", Catalog: "http://catalog:8181/catalog", Warehouse: "trino_application", Namespace: namespace,
		Env: []string{"GOMAXPROCS=3", "LAKE_MAINTENANCE_S3_ENDPOINT=http://objects:9000", "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=count-task-test", "LAKE_MAINTENANCE_S3_SECRET=count-task-local-test"}}
}

func prepareCompleteQueryIndexes(t *testing.T, ctx context.Context, f *preparedDecisionFixture) {
	t.Helper()
	writer, err := NewShardedFieldValueLake(completeQueryWriterOpen, "lake", f.namespace, "occurrences_v4", 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	load, err := indexCostLoader(ctx, f.namespace)
	if err != nil {
		t.Fatal(err)
	}
	config := completeQueryMaintenanceConfig(f.namespace)
	register, err := NewBulkRegisterCommand(config)
	if err != nil {
		t.Fatal(err)
	}
	writer, err = writer.WithBulkFileRegistrar(load, register)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := schemapg.New(f.control, f.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	background, err := NewQueryReader(f.admission, f.load, QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer background.Close()
	source, err := NewSchemaSource(background)
	if err != nil {
		t.Fatal(err)
	}
	schemas, err := schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	// HTTP ingestion normally schedules public schema inference alongside the
	// index worker. Bulk fixture loading must run it too: private enrollment is
	// not the public generation used by the coverage-ready notification.
	for _, name := range []string{"assets", "people", "teams"} {
		started := time.Now()
		for turn := 0; ; turn++ {
			if turn == 512 {
				t.Fatal("schema preparation exceeded finite turn budget", name)
			}
			generation, err := schemas.Refresh(ctx, jsonprofile.Collection{TenantID: "tenant", CollectionID: name})
			if errors.Is(err, schemacatalog.ErrPending) {
				continue
			}
			if err != nil || !generation.Profile.Complete {
				t.Fatal("ordinary schema publication", name, preparedDecisionError(err))
			}
			t.Logf("complete_query_schema collection=%s generation=%d records=%d seconds=%.6f", name, generation.Revision, generation.Profile.RecordsSeen, time.Since(started).Seconds())
			break
		}
	}
	worker, err := NewFieldValueWorker(f.admission, background, writer, load, "occurrences_v4", false, repo)
	if err != nil {
		t.Fatal(err)
	}
	// Schedule work, never synthesize completion, field coverage or a source ID.
	for _, name := range []string{"assets", "people", "teams"} {
		collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: name}
		if _, err = f.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope) VALUES($1,$2) ON CONFLICT DO NOTHING`, f.namespace, scopeKey(collection)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = f.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_tenant_service(namespace,tenant) VALUES($1,'tenant') ON CONFLICT DO NOTHING`, f.namespace); err != nil {
		t.Fatal(err)
	}
	for turn := 0; turn < 512; turn++ {
		var ready int
		if err = f.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_work WHERE namespace=$1 AND completed=requested AND coverage_status='complete' AND NOT backfill_required`, f.namespace).Scan(&ready); err != nil {
			t.Fatal(err)
		}
		if ready == 3 {
			t.Logf("complete_query_indexes namespace=%s turns=%d ready=%d", f.namespace, turn, ready)
			return
		}
		worked, err := worker.Step(ctx)
		if err != nil && !errors.Is(err, schemacatalog.ErrPending) && !errors.Is(err, schemacatalog.ErrNotReady) {
			t.Fatal("ordinary index worker", preparedDecisionError(err))
		}
		if !worked || err != nil {
			select {
			case <-ctx.Done():
				t.Fatal("index publication", ctx.Err())
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	t.Fatal("index preparation exceeded finite turn budget")
}

func verifyCompleteQuerySource(t *testing.T, ctx context.Context, namespace string, copies int64) {
	t.Helper()
	load, err := indexCostLoader(ctx, namespace)
	if err != nil {
		t.Fatal(err)
	}
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range []string{"assets", "people", "teams"} {
		physical, _ := tableName(jsonprofile.Collection{TenantID: "tenant", CollectionID: name})
		snapshot, err := load(ctx, physical)
		if err != nil {
			t.Fatal(err)
		}
		var paths []string
		for i := 0; i < 16; i++ {
			paths = append(paths, fmt.Sprintf("s3://trino-application/byte_volume_1794337315590001982/r%d/%s/data/%02d.parquet", copies, name, i))
		}
		var differences int64
		if err := db.QueryRowContext(ctx, `WITH actual AS (SELECT record_id,revision,content_hash FROM iceberg_scan(?,snapshot_from_id:=?)),
retained AS (SELECT record_id,revision,content_hash FROM read_parquet(?))
SELECT count(*) FROM ((SELECT * FROM actual EXCEPT ALL SELECT * FROM retained)
UNION ALL (SELECT * FROM retained EXCEPT ALL SELECT * FROM actual))`, snapshot.MetadataLocation, snapshot.SnapshotID, paths).Scan(&differences); err != nil || differences != 0 {
			t.Fatal("resume source differs from frozen corpus", name, differences, err)
		}
		t.Logf("complete_query_resumed_source collection=%s table_uuid=%s snapshot=%d exact_retained_identity=true", name, snapshot.TableUUID, snapshot.SnapshotID)
	}
}

// Wiring qualification before the performance comparison: genuine immutable
// raw snapshots, protected publication/coverage, read-only execution identities.
// It does NOT evaluate the frozen growth/overhead targets or authorize a pass.
func TestCompleteQueryPublication(t *testing.T) {
	if os.Getenv("QUERY_COMPLETE_PUBLICATION_TEST") != "1" {
		t.Skip("explicit local publication qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	namespace := fmt.Sprintf("complete_query_%d", time.Now().UnixNano())
	resume := os.Getenv("QUERY_COMPLETE_PUBLICATION_RESUME")
	if resume != "" {
		if !regexp.MustCompile(`^complete_query_[0-9]+$`).MatchString(resume) {
			t.Fatal("invalid retained qualification namespace")
		}
		namespace = resume
	}
	t.Logf("complete_query_identity namespace=%s copies=8192", namespace)
	if resume == "" {
		prepareCompleteQuerySource(t, ctx, namespace, 8192)
	} else {
		verifyCompleteQuerySource(t, ctx, namespace, 8192)
	}
	f, err := openPreparedDecisionSource(ctx, namespace, "", namespace, true, true)
	if err != nil {
		t.Fatal(preparedDecisionError(err))
	}
	defer f.Close()
	if _, err = f.prepare(ctx); err != nil {
		t.Fatal("ordinary projection publication", preparedDecisionError(err))
	}
	prepareCompleteQueryIndexes(t, ctx, f)
	client, err := trino.NewQueuedClient(ctx, "http://trino:8080")
	if err != nil {
		t.Fatal(err)
	}
	client, err = client.WithUser("constructdb_reader")
	if err != nil {
		t.Fatal(err)
	}
	remote, err := NewTrinoQueryReader(f.reader, client)
	if err != nil {
		t.Fatal(err)
	}
	for _, engine := range []string{"duckdb", "trino"} {
		for _, kind := range []string{"sum", "groups", "field_selective"} {
			cat, plan, err := completeQueryCatalogPlan(kind)
			if err != nil {
				t.Fatal(err)
			}
			func() {
				queryCtx, stop := context.WithTimeout(ctx, 20*time.Second)
				defer stop()
				meter := &querywork.Meter{}
				queryCtx = WithQueryDBObserver(queryCtx, meter.Connection)
				queryCtx = WithQueryStatementObserver(queryCtx, meter.Statement)
				phases := map[string]int{}
				queryCtx = WithQueryPhaseObserver(queryCtx, func(e QueryPhaseEvent) {
					if e.End {
						phases[e.Phase]++
					}
				})
				started := time.Now()
				cut, err := f.reader.Capture(queryCtx, cat.Tenant, []string{"assets", "people", "teams"}, nil)
				if err != nil {
					t.Fatal(err)
				}
				var result QueryResult
				if engine == "duckdb" {
					result, err = f.reader.Execute(queryCtx, cut, cat, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
				} else {
					result, err = remote.Execute(queryCtx, cut, cat, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
				}
				releaseCtx, stopRelease := context.WithTimeout(context.Background(), 5*time.Second)
				err = errors.Join(err, f.reader.ReleaseCut(releaseCtx, cut))
				stopRelease()
				expected := int64(8192)
				if kind == "field_selective" {
					expected = 1
				}
				checkErr := decisionCheck(queryspec.Output{Count: result.Count, Sum: result.Sum, Groups: result.Groups}, expected, kind == "groups")
				elapsed := time.Since(started).Seconds()
				// Profile fetch is diagnostic, outside user latency; cancelled
				// attempts still retain lookup and execution accounting.
				workCtx, finishWork := context.WithTimeout(context.Background(), 5*time.Second)
				work, workErr := meter.Take(workCtx, "http://trino:8080")
				finishWork()
				t.Logf("complete_query_publication %s", mustJSON(map[string]any{"engine": engine, "kind": kind, "seconds": elapsed, "complete": result.Complete, "exact": err == nil && checkErr == nil, "phases": phases, "strategy": result.Strategy, "work": work, "accounting_complete": workErr == nil}))
				if workErr != nil {
					t.Fatal("complete work accounting", workErr)
				}
				if err != nil || checkErr != nil || !result.Complete {
					t.Fatal("complete reader", preparedDecisionError(errors.Join(err, checkErr)))
				}
				if kind == "field_selective" && (phases["posting_selection_admitted"] != 1 || phases["posting_join_selection_admitted"] < 2) {
					t.Fatal("selective candidate not admitted", phases)
				}
				if kind == "field_selective" && (work.DuckDB["posting_seed"].Connections != 1 || work.DuckDB["posting_join"].Connections != 1) {
					t.Fatal("missing index work accounting", work)
				}
				if engine == "duckdb" && work.DuckDB["execution"].Connections == 0 || engine == "trino" && len(work.Trino) == 0 {
					t.Fatal("missing execution work accounting", work)
				}
			}()
		}
	}
}
