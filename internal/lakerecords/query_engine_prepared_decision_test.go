package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
	"jsonstorage/internal/schemacatalog"
)

const decisionRetainedSchema = "t3_20261108a"

type preparedDecisionFixture struct {
	control   *sql.DB
	admission *Admission
	reader    *QueryReader
	remote    *TrinoQueryReader
	registrar *TrinoProjectionRegistrar
	deleter   *MaintenanceCommand
	load      LoadTableSnapshot
	catalog   queryspec.Catalog
	rung      string
	namespace string
}

func preparedDecisionError(err error) string {
	var parts []string
	var walk func(error)
	walk = func(err error) {
		if err == nil {
			return
		}
		part := fmt.Sprintf("%T:%v", err, err)
		if staged, ok := err.(interface{ BackgroundStage() string }); ok {
			part += ":stage=" + staged.BackgroundStage()
		}
		parts = append(parts, part)
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			for _, child := range joined.Unwrap() {
				walk(child)
			}
			return
		}
		walk(errors.Unwrap(err))
	}
	walk(err)
	return strings.Join(parts, " <- ")
}

func preparedDecisionLayouts(catalog queryspec.Catalog) map[string][]scalarProjection {
	out := map[string][]scalarProjection{}
	for collection, definition := range catalog.Collections {
		ids := make([]string, 0, len(definition.Fields))
		hasArray := false
		for id, field := range definition.Fields {
			ids = append(ids, id)
			hasArray = hasArray || field.Array != nil
		}
		sort.Strings(ids)
		if hasArray {
			fields := make([]QueryField, 0, len(ids))
			for _, id := range ids {
				fields = append(fields, definition.Fields[id])
			}
			out[collection] = []scalarProjection{{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: fields}}
			continue
		}
		layout := make([]scalarProjection, 0, len(ids))
		for i, id := range ids {
			field := definition.Fields[id]
			layout = append(layout, scalarProjection{Alias: fmt.Sprintf("p_%04d", i+1), Path: append([]string(nil), field.Path...), Type: field.Type})
		}
		out[collection] = layout
	}
	return out
}

func preparedDecisionOpen(ctx context.Context) (*sql.DB, error) {
	temp, err := os.MkdirTemp("/tmp", "constructdb-decision-")
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	statements := []string{
		"SET extension_directory='/opt/duckdb/extensions'", "SET autoinstall_known_extensions=false",
		"SET threads=3", "SET memory_limit='512MiB'", "SET max_temp_directory_size='2GiB'",
		"SET temp_directory=" + bulkSQLLiteral(temp), "SET preserve_insertion_order=false",
		"LOAD httpfs; LOAD iceberg", "SET http_retries=0", "SET iceberg_use_metadata_log=false",
		"SET httpfs_connection_caching=true",
		"CREATE SECRET fixture_s3(TYPE S3,KEY_ID 'count-task-test',SECRET 'count-task-local-test',REGION 'us-east-1',ENDPOINT 'objects:9000',URL_STYLE 'path',USE_SSL false)",
	}
	for _, statement := range statements {
		if _, err = db.ExecContext(ctx, statement); err != nil {
			db.Close()
			return nil, err
		}
	}
	return db, nil
}

func openPreparedDecisionFixture(ctx context.Context, rung, namespace string, registration bool) (*preparedDecisionFixture, error) {
	if rung != "base" && rung != "double" {
		return nil, ErrEvidence
	}
	return openPreparedDecisionSource(ctx, decisionRetainedSchema, rung, namespace, registration, false)
}

// A fresh qualification source has actual raw Iceberg snapshots and uses the
// ordinary publisher/coverage workers. Legacy offline capabilities never enter
// this path. An empty rung uses the normal collection table names.
func openPreparedDecisionSource(ctx context.Context, sourceSchema, rung, namespace string, registration, published bool) (*preparedDecisionFixture, error) {
	if !identifier.MatchString(namespace) || !identifier.MatchString(sourceSchema) || (rung != "" && !identifier.MatchString(rung)) {
		return nil, ErrEvidence
	}
	httpClient := &http.Client{Timeout: 10 * time.Second}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://catalog:8181/catalog/v1/config?warehouse=trino_application", nil)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	wire, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	var config struct {
		Defaults map[string]string `json:"defaults"`
	}
	if readErr != nil || resp.StatusCode != http.StatusOK || json.Unmarshal(wire, &config) != nil || config.Defaults["prefix"] == "" {
		return nil, errors.Join(ErrEvidence, readErr)
	}
	baseLoad, err := RESTSnapshotLoader(httpClient, "http://catalog:8181/catalog/v1/"+url.PathEscape(config.Defaults["prefix"])+"/namespaces/"+sourceSchema+"/tables")
	if err != nil {
		return nil, err
	}
	catalog, _, _ := querytest.PlanFixture()
	layouts := preparedDecisionLayouts(catalog)
	physical := map[string]string{}
	for _, collection := range []string{"assets", "people", "teams"} {
		name, nameErr := tableName(jsonprofile.Collection{TenantID: catalog.Tenant, CollectionID: collection})
		if nameErr != nil {
			return nil, nameErr
		}
		physical[name] = collection
	}
	load := func(ctx context.Context, table string) (TableSnapshot, error) {
		collection, raw := physical[table]
		if raw && rung != "" {
			table = rung + "_" + collection
		}
		snapshot, err := baseLoad(ctx, table)
		if err == nil && raw {
			snapshot.projections = queryspec.CloneProjectionLayout(layouts[collection])
		}
		return snapshot, err
	}
	control, err := sql.Open("pgx", os.Getenv("LAKE_CONTROL_DSN"))
	if err != nil {
		return nil, err
	}
	control.SetMaxOpenConns(8)
	if err = control.PingContext(ctx); err != nil {
		control.Close()
		return nil, err
	}
	store, err := New(preparedDecisionOpen, "lake", sourceSchema)
	s3client := s3.New(s3.Options{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("count-task-test", "count-task-local-test", ""), BaseEndpoint: aws.String("http://objects:9000"), UsePathStyle: true})
	if err == nil {
		store, err = store.WithProjectionObjectWriter(s3client, "trino-application")
	}
	if err == nil {
		store, err = store.WithPublicationSnapshotLoader(load)
	}
	if err != nil {
		control.Close()
		return nil, err
	}
	admission, err := NewAdmission(control, store, namespace)
	if err != nil {
		control.Close()
		return nil, err
	}
	options := QueryReaderOptions{ProtectCuts: true}
	if published {
		if err = admission.Init(ctx); err != nil {
			control.Close()
			return nil, err
		}
		options.UsePublishedFieldContracts, options.ReuseEngine = true, true
		options.PostingLoad = baseLoad
		options.Open = completeQueryReaderOpen
	}
	reader, err := NewQueryReader(admission, load, options)
	if err != nil {
		control.Close()
		return nil, err
	}
	queued, err := trino.NewQueuedClient(ctx, "http://trino:8080")
	if err != nil {
		reader.Close()
		control.Close()
		return nil, err
	}
	remote, err := NewTrinoQueryReader(reader, queued)
	if err != nil {
		reader.Close()
		control.Close()
		return nil, err
	}
	f := &preparedDecisionFixture{control: control, admission: admission, reader: reader, remote: remote, load: load, catalog: catalog, rung: rung, namespace: namespace}
	if !registration {
		return f, nil
	}
	env := append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT=http://objects:9000", "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=count-task-test", "LAKE_MAINTENANCE_S3_SECRET=count-task-local-test")
	commandConfig := MaintenanceCommandConfig{Binary: "/usr/local/bin/lake-compact", Catalog: "http://catalog:8181/catalog", Warehouse: "trino_application", Namespace: sourceSchema, Env: env}
	register, err := NewBulkExistingPageCommand(commandConfig)
	if err != nil {
		f.Close()
		return nil, err
	}
	receipts, err := NewProjectionArtifactReceipts(s3client, "trino-application")
	if err != nil {
		f.Close()
		return nil, err
	}
	deleter, err := NewProjectionArtifactCommand(commandConfig)
	if err != nil {
		f.Close()
		return nil, err
	}
	cleaner, err := NewProjectionMetadataCleaner(s3client, "trino-application")
	if err != nil {
		deleter.Close()
		f.Close()
		return nil, err
	}
	registrar, err := NewTrinoProjectionRegistrar(remote, register, receipts, deleter, cleaner)
	if err != nil {
		deleter.Close()
		f.Close()
		return nil, err
	}
	f.registrar, f.deleter = registrar, deleter
	return f, nil
}

func (f *preparedDecisionFixture) Close() {
	if f == nil {
		return
	}
	if f.deleter != nil {
		_ = f.deleter.Close()
	}
	if f.reader != nil {
		_ = f.reader.Close()
	}
	if f.control != nil {
		_ = f.control.Close()
	}
}

func (f *preparedDecisionFixture) prepare(ctx context.Context) (map[string]projectionArtifact, error) {
	for _, name := range []string{"assets", "people", "teams"} {
		collection := jsonprofile.Collection{TenantID: f.catalog.Tenant, CollectionID: name}
		_, err := f.control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, f.namespace, scopeKey(collection), collection.TenantID, collection.CollectionID)
		if err != nil {
			return nil, err
		}
		_, err = f.control.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_work(namespace,scope,requested,ready_at) VALUES($1,$2,1,clock_timestamp()) ON CONFLICT(namespace,scope) DO NOTHING`, f.namespace, scopeKey(collection))
		if err != nil {
			return nil, err
		}
	}
	for {
		var pending int
		if err := f.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND requested>completed`, f.namespace).Scan(&pending); err != nil {
			return nil, err
		}
		if pending == 0 {
			break
		}
		worked, err := f.admission.ProjectionArtifactStep(ctx, f.reader)
		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) && !errors.Is(err, ErrConflict) && !errors.Is(err, schemacatalog.ErrPending) {
			return nil, err
		}
		if !worked || err != nil {
			timer := time.NewTimer(2 * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	artifacts := map[string]projectionArtifact{}
	for _, name := range []string{"assets", "people", "teams"} {
		for {
			cut, err := f.reader.Capture(ctx, f.catalog.Tenant, []string{name}, nil)
			if err != nil {
				return nil, err
			}
			ready, prepareErr := f.registrar.Prepare(ctx, cut, name)
			releaseErr := f.reader.ReleaseCut(ctx, cut)
			if prepareErr != nil || releaseErr != nil {
				return nil, errors.Join(prepareErr, releaseErr)
			}
			if ready {
				break
			}
		}
		cut, err := f.reader.Capture(ctx, f.catalog.Tenant, []string{name}, nil)
		if err != nil || cut.tables[name].projectionArtifact == nil {
			return nil, errors.Join(ErrEvidence, err)
		}
		artifacts[name] = *cut.tables[name].projectionArtifact
		if err = f.reader.ReleaseCut(ctx, cut); err != nil {
			return nil, err
		}
	}
	return artifacts, nil
}

func (f *preparedDecisionFixture) sourceProof(cut QueryCut) (string, error) {
	type source struct {
		Collection string
		Snapshot   TableSnapshot
		Artifact   projectionArtifact
	}
	var sources []source
	for _, name := range []string{"assets", "people", "teams"} {
		snapshot := cut.tables[name]
		if snapshot.projectionArtifact == nil || !validProjectionArtifact(*snapshot.projectionArtifact, snapshot) || snapshot.projectionArtifact.RowCount == 0 {
			return "", ErrEvidence
		}
		sources = append(sources, source{name, snapshot, *snapshot.projectionArtifact})
	}
	wire, _ := json.Marshal(sources)
	hash := sha256.Sum256(wire)
	return hex.EncodeToString(hash[:]), nil
}

func (f *preparedDecisionFixture) query(ctx context.Context, engine, kind string, parallel int, t *testing.T) error {
	cut, err := f.reader.Capture(ctx, f.catalog.Tenant, []string{"assets", "people", "teams"}, nil)
	if err != nil {
		return err
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	proof, err := f.sourceProof(cut)
	if err != nil {
		return err
	}
	_, _, cases := querytest.PlanFixture()
	plan := cases[1].Plan
	if kind == "groups" {
		plan = cases[3].Plan
	}
	copies := int64(32768)
	if f.rung == "double" {
		copies = 65536
	}
	limits := QueryLimits{Rows: 100, Bytes: 1 << 20}
	var wg sync.WaitGroup
	errs := make(chan error, parallel)
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()
			started := time.Now()
			var result QueryResult
			var runErr error
			if engine == "duckdb" {
				profile := filepath.Join(os.TempDir(), fmt.Sprintf("decision-profile-%d-%d.json", os.Getpid(), reader))
				diagnostic, e := WithQueryDiagnostic(ctx, QueryDiagnosticOptions{Timeout: time.Minute, ProfilePath: profile})
				if e == nil {
					result, runErr = f.reader.Execute(diagnostic, cut, f.catalog, plan, limits)
				} else {
					runErr = e
				}
			} else {
				result, runErr = f.remote.Execute(ctx, cut, f.catalog, plan, limits)
			}
			if runErr == nil {
				runErr = decisionCheck(queryspec.Output{Count: result.Count, Sum: result.Sum, Groups: result.Groups, Records: result.Records}, copies, kind == "groups")
			}
			prepared := result.Strategy == "trino_prepared_snapshot_v1" || strings.HasSuffix(result.Strategy, "_artifact") && !strings.Contains(result.Strategy, "raw") && !strings.Contains(result.Strategy, "mixed")
			if runErr == nil && !prepared {
				runErr = fmt.Errorf("raw fallback selected: %s", result.Strategy)
			}
			report := map[string]any{"engine": engine, "rung": f.rung, "kind": kind, "concurrency": parallel, "reader": reader, "source_proof": proof, "records": 11 * copies, "seconds": time.Since(started).Seconds(), "exact": runErr == nil, "count": result.Count, "sum": result.Sum, "strategy": result.Strategy}
			if runErr != nil {
				report["error"] = runErr.Error()
			}
			wire, _ := json.Marshal(report)
			t.Logf("prepared_decision_query %s", wire)
			errs <- runErr
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (f *preparedDecisionFixture) cleanup(ctx context.Context) error {
	tx, err := f.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifacts WHERE namespace=$1`, f.namespace); err == nil {
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity' WHERE namespace=$1 AND state='current' AND unit_id=''`, f.namespace)
	}
	if err == nil {
		err = tx.Commit()
	} else {
		_ = tx.Rollback()
	}
	if err != nil {
		return err
	}
	for {
		var remaining int
		if err = f.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.projection_artifact_objects WHERE namespace=$1`, f.namespace).Scan(&remaining); err != nil {
			return err
		}
		if remaining == 0 {
			break
		}
		worked, reclaimErr := f.admission.ProjectionArtifactReclamationStep(ctx, f.registrar)
		if reclaimErr != nil && !errors.Is(reclaimErr, ErrBackpressure) {
			return reclaimErr
		}
		if !worked || reclaimErr != nil {
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	// Capture builds a bounded native inventory and metadata cache for each
	// collection. They are part of preparation cost and must be retired before
	// their parent collection rows; leaving them behind would make a repeated
	// decision screen look cheaper than the first one.
	tx, err = f.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	for _, statement := range []string{
		`DELETE FROM lake_admission.schema_inventory_rows WHERE build IN (SELECT id FROM lake_admission.schema_inventories WHERE namespace=$1)`,
		`DELETE FROM lake_admission.schema_inventory_heads WHERE namespace=$1`,
		`DELETE FROM lake_admission.schema_inventories WHERE namespace=$1`,
		`DELETE FROM lake_admission.schema_metadata_cache WHERE namespace=$1`,
		`DELETE FROM lake_admission.projection_artifact_work WHERE namespace=$1`,
		`DELETE FROM lake_admission.collections WHERE namespace=$1`,
	} {
		if _, err = tx.ExecContext(ctx, statement, f.namespace); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func TestPreparedQueryEngineDecisionChild(t *testing.T) {
	phase, engine := os.Getenv("QUERY_DECISION_PHASE"), os.Getenv("QUERY_DECISION_ENGINE")
	if phase == "" {
		t.Skip("explicit prepared engine decision screen")
	}
	rung, kind, namespace := os.Getenv("QUERY_DECISION_RUNG"), os.Getenv("QUERY_DECISION_KIND"), os.Getenv("QUERY_DECISION_NAMESPACE")
	parallel, err := strconv.Atoi(os.Getenv("QUERY_DECISION_CONCURRENCY"))
	if (phase != "prepare" && phase != "query" && phase != "cleanup") || (rung != "base" && rung != "double") || !identifier.MatchString(namespace) || err != nil || parallel < 1 || parallel > 2 {
		t.Fatal("invalid prepared decision configuration")
	}
	registration := phase != "query"
	ctx, cancel := context.WithTimeout(context.Background(), 14*time.Minute)
	defer cancel()
	fixture, err := openPreparedDecisionFixture(ctx, rung, namespace, registration)
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.Close()
	started := time.Now()
	switch phase {
	case "prepare":
		artifacts, err := fixture.prepare(ctx)
		if err != nil || len(artifacts) != 3 {
			t.Fatal("prepared fixture", artifacts, preparedDecisionError(err))
		}
		rows, files := int64(0), int64(0)
		for _, artifact := range artifacts {
			rows += artifact.RowCount
			files += artifact.FileCount
		}
		t.Logf("prepared_decision_phase %s", mustJSON(map[string]any{"phase": phase, "rung": rung, "rows": rows, "files": files, "seconds": time.Since(started).Seconds()}))
	case "query":
		if engine != "duckdb" && engine != "trino" || kind != "sum" && kind != "groups" {
			t.Fatal("invalid prepared query arm")
		}
		if err = fixture.query(ctx, engine, kind, parallel, t); err != nil {
			t.Fatal(err)
		}
	case "cleanup":
		if err = fixture.cleanup(ctx); err != nil {
			t.Fatal(err)
		}
		t.Logf("prepared_decision_phase %s", mustJSON(map[string]any{"phase": phase, "rung": rung, "seconds": time.Since(started).Seconds()}))
	}
}

func mustJSON(value any) string {
	wire, _ := json.Marshal(value)
	return string(wire)
}
