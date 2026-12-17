package collectionhost

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/metasemantic"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func literal(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

var duckDBHTTPLogSequence atomic.Uint64

func fieldValueErrorClass(err error) string {
	var staged interface{ BackgroundStage() string }
	stage := ""
	if errors.As(err, &staged) {
		stage = "stage:" + staged.BackgroundStage() + ":"
	}
	var queryStage interface{ QueryStage() string }
	if errors.As(err, &queryStage) {
		stage = "query:" + queryStage.QueryStage() + ":"
	}
	// DuckDB reports exhausted temporary disk allowance as OutOfMemory too.
	// Classify it before a verifier's ErrEvidence wrapper, without logging the
	// engine message (which may contain source paths or caller values).
	var resourceError *duckdb.Error
	if errors.As(err, &resourceError) && resourceError.Type == duckdb.ErrorTypeOutOfMemory {
		if strings.Contains(resourceError.Msg, "max_temp_directory_size") {
			return stage + "duckdb_spill_limit"
		}
		return stage + "duckdb_oom"
	}
	if errors.As(err, &resourceError) && resourceError.Type == duckdb.ErrorTypeHTTP {
		return stage + duckDBHTTPErrorClass(resourceError.Msg)
	}
	for _, candidate := range []struct {
		name string
		err  error
	}{
		{"context_canceled", context.Canceled}, {"deadline", context.DeadlineExceeded},
		{"backpressure", lakerecords.ErrBackpressure}, {"conflict", lakerecords.ErrConflict},
		{"evidence", lakerecords.ErrEvidence}, {"query_budget", lakerecords.ErrQueryBudget},
		{"query_cut", lakerecords.ErrQueryCut}, {"query_plan", lakerecords.ErrQueryPlan},
		{"query_visibility", lakerecords.ErrQueryVisibility}, {"unknown_commit", lakerecords.ErrUnknown},
		{"field_value_invalid", fieldvalue.ErrInvalid},
		{"schema_not_found", schemacatalog.ErrNotFound},
		{"schema_not_ready", schemacatalog.ErrNotReady},
	} {
		if errors.Is(err, candidate.err) {
			return stage + candidate.name
		}
	}
	var engine *duckdb.Error
	if errors.As(err, &engine) {
		switch engine.Type {
		case duckdb.ErrorTypeTransaction:
			return stage + "duckdb_transaction"
		case duckdb.ErrorTypeCatalog:
			return stage + "duckdb_catalog"
		case duckdb.ErrorTypeIO:
			return stage + "duckdb_io"
		case duckdb.ErrorTypeInterrupt:
			return stage + "duckdb_interrupt"
		}
		return fmt.Sprintf("%sduckdb:%d", stage, engine.Type)
	}
	types, seen := make([]string, 0, 4), map[string]bool{}
	var visit func(error, int)
	visit = func(current error, depth int) {
		if current == nil || depth > 8 {
			return
		}
		name := fmt.Sprintf("%T", current)
		if !seen[name] {
			seen[name] = true
			types = append(types, name)
		}
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			for _, child := range joined.Unwrap() {
				visit(child, depth+1)
			}
		} else {
			visit(errors.Unwrap(current), depth+1)
		}
	}
	visit(err, 0)
	return stage + strings.Join(types, "+")
}

type fieldValueIndexEnsurer interface {
	Ensure(context.Context) error
}

// ensureFieldValueIndex serializes only deployment-time Iceberg table creation.
// Multiple stateless worker hosts may start together, but DuckDB's REST catalog
// CREATE TABLE IF NOT EXISTS path is not itself race-safe for a brand-new table.
// The transaction-scoped PostgreSQL lock disappears on crash and is unrelated to
// record admission, foreground reads or subsequent field-value writes.
func ensureFieldValueIndex(ctx context.Context, control *sql.DB, warehouse, table string, buckets, shards int, index fieldValueIndexEnsurer) error {
	if control == nil || index == nil || warehouse == "" || table == "" || buckets < 1 || shards < 1 {
		return errors.New("invalid field-value provisioning configuration")
	}
	tx, err := control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var lockResult sql.NullString
	key := fmt.Sprintf("json-storage:field-value:%s:%s:%d:%d", warehouse, table, buckets, shards)
	if err = tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, key).Scan(&lockResult); err != nil {
		return err
	}
	if err = index.Ensure(ctx); err != nil {
		return err
	}
	return tx.Commit()
}

func (c Config) opener() lakerecords.OpenDB {
	return c.engineOpener(false)
}

// Reader connections never attach a mutable REST catalog. All foreground reads
// use explicit protected metadata locations/snapshots; local temporary tables
// remain writable for bounded staging/spill. The storage policy, not this
// connection option, enforces denial of bucket writes.
func (c Config) queryOpener() lakerecords.OpenDB {
	if c.QueryAccessKey != "" {
		c.AccessKey, c.SecretKey = c.QueryAccessKey, c.QuerySecretKey
	}
	return c.engineOpener(true)
}

// Engine errors may contain generated SQL, credentials or object paths. Keep
// their display text private while preserving typed causes for cancellation,
// optional-index fallback and value-free host classification.
type engineInitializationError struct{ cause error }

func (*engineInitializationError) Error() string   { return "engine/catalog initialization failed" }
func (e *engineInitializationError) Unwrap() error { return e.cause }

func initializeEngine(ctx context.Context, db *sql.DB, statements []string) error {
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return &engineInitializationError{cause: err}
		}
	}
	return nil
}

func (c Config) engineOpener(reader bool) lakerecords.OpenDB {
	return func(ctx context.Context) (*sql.DB, error) {
		db, e := sql.Open("duckdb", "")
		if e != nil {
			return nil, errors.New("engine open failed")
		}
		db.SetMaxOpenConns(1)
		queries := []string{"SET extension_directory=" + literal(c.Extensions), "SET autoinstall_known_extensions=false", "SET threads=2", "SET memory_limit='256MB'", "SET max_temp_directory_size='512MB'", "SET preserve_insertion_order=false", "LOAD httpfs; LOAD iceberg", "SET http_retries=0",
			// Reuse transport connections across distinct object handles. Keep-alive
			// alone does not do this in the pinned httpfs extension: manifest-heavy
			// background reads otherwise exhaust the publisher's ephemeral ports.
			// This caches connections, not data or mutable catalog results.
			"SET httpfs_connection_caching=true",
			// DuckDB Iceberg catalog resolution otherwise reconstructs state from
			// metadata-log timestamps at the transaction start. The pinned extension
			// can misinterpret that timestamp near 1970 and reject every entry. Each
			// attached-catalog operation here wants the latest REST-resolved state;
			// immutable multi-table query cuts use explicit metadata files/snapshots.
			"SET iceberg_use_metadata_log=false"}
		queries = append(queries, c.s3SecretSQL())
		if !reader {
			queries = append(queries,
				"ATTACH "+literal(c.Warehouse)+" AS lake (TYPE iceberg, ENDPOINT "+literal(c.CatalogURL+"/catalog")+", AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', REMOVE_FILES_ON_DELETE false)")
		}
		if e = initializeEngine(ctx, db, queries); e != nil {
			db.Close()
			return nil, e
		}
		if c.DuckDBHTTPLogDir != "" {
			if e = os.MkdirAll(c.DuckDBHTTPLogDir, 0700); e != nil {
				db.Close()
				return nil, errors.New("engine HTTP diagnostic directory unavailable")
			}
			path := filepath.Join(c.DuckDBHTTPLogDir, fmt.Sprintf("duckdb-http-%d-%06d.csv", os.Getpid(), duckDBHTTPLogSequence.Add(1)))
			if _, e = db.ExecContext(ctx, "CALL enable_logging('HTTP', storage_path = "+literal(path)+")"); e != nil {
				db.Close()
				return nil, errors.New("engine HTTP diagnostics unavailable")
			}
		}
		return db, nil
	}
}

func (c Config) s3SecretSQL() string {
	if c.S3Flavor == "aws" {
		// credential_chain resolves once at CREATE SECRET unless refresh is
		// explicitly enabled for the instance chain. Projection engines can
		// outlive those role credentials, including inside a single S3 scan.
		return "CREATE SECRET collection_s3 (TYPE S3, PROVIDER credential_chain, CHAIN 'instance', REFRESH auto, REGION " + literal(c.Region) + ")"
	}
	u, _ := url.Parse(c.S3Endpoint)
	return "CREATE SECRET collection_s3 (TYPE S3, KEY_ID " + literal(c.AccessKey) + ", SECRET " + literal(c.SecretKey) + ", REGION " + literal(c.Region) + ", ENDPOINT " + literal(u.Host) + ", URL_STYLE 'path', USE_SSL " + fmt.Sprint(u.Scheme == "https") + ")"
}

func (c Config) management(ctx context.Context, method, path string, body any) (int, []byte, error) {
	b, e := json.Marshal(body)
	if e != nil {
		return 0, nil, e
	}
	r, e := http.NewRequestWithContext(ctx, method, c.CatalogURL+path, bytes.NewReader(b))
	if e != nil {
		return 0, nil, errors.New("catalog request invalid")
	}
	r.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, e := client.Do(r)
	if e != nil {
		return 0, nil, errors.New("catalog request failed")
	}
	defer resp.Body.Close()
	// Local provisioning may list accumulated qualification warehouses. Keep a
	// finite cap; this is not on the per-record or query path.
	b, e = io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
	if e != nil || len(b) > 4<<20 {
		return 0, nil, errors.New("catalog response unavailable or exceeds 4 MiB")
	}
	return resp.StatusCode, b, nil
}

// InitLocal is explicit local provisioning, never called by normal serving.
// Repeated initialization looks up and validates the named warehouse rather than
// creating another data root. Existing mismatched profiles are not overwritten.
func (c Config) InitLocal(ctx context.Context) error {
	code, _, err := c.management(ctx, "POST", "/management/v1/bootstrap", map[string]any{"accept-terms-of-use": true})
	if err != nil {
		return err
	}
	if code != 200 && code != 204 && code != 400 && code != 409 {
		return errors.New("local catalog bootstrap failed")
	}
	code, b, err := c.management(ctx, "GET", "/management/v1/warehouse?project-id=00000000-0000-0000-0000-000000000000", nil)
	if err != nil {
		return err
	}
	if code != 200 {
		return errors.New("warehouse listing failed")
	}
	var list struct {
		Warehouses []struct {
			Name    string `json:"name"`
			Profile struct {
				Bucket, Endpoint, Region string
				Prefix                   string `json:"key-prefix"`
			} `json:"storage-profile"`
		} `json:"warehouses"`
		Next string `json:"next-page-token"`
	}
	if json.Unmarshal(b, &list) != nil {
		return errors.New("warehouse listing invalid")
	}
	for _, w := range list.Warehouses {
		if w.Name == c.Warehouse {
			if w.Profile.Bucket != c.Bucket || strings.TrimRight(w.Profile.Endpoint, "/") != strings.TrimRight(c.S3Endpoint, "/") || w.Profile.Region != c.Region || w.Profile.Prefix != c.Warehouse {
				return errors.New("existing warehouse storage profile differs")
			}
			return nil
		}
	}
	if list.Next != "" {
		return errors.New("warehouse listing incomplete; provision configured warehouse separately")
	}
	profile := map[string]any{"type": "s3", "bucket": c.Bucket, "key-prefix": c.Warehouse, "endpoint": c.S3Endpoint, "region": c.Region, "path-style-access": true, "flavor": "minio", "sts-enabled": false}
	credential := map[string]any{"type": "s3", "credential-type": "access-key", "aws-access-key-id": c.AccessKey, "aws-secret-access-key": c.SecretKey}
	if c.S3Flavor == "aws" {
		profile["path-style-access"] = false
		profile["flavor"] = "aws"
		credential = map[string]any{"type": "s3", "credential-type": "aws-system-identity"}
	}
	code, _, err = c.management(ctx, "POST", "/management/v1/warehouse", map[string]any{"warehouse-name": c.Warehouse, "project-id": "00000000-0000-0000-0000-000000000000", "storage-profile": profile, "storage-credential": credential})
	if err != nil || code != 201 {
		return errors.New("local warehouse creation failed")
	}
	return nil
}

// openAdmission is shared by the supervisor and serving child. The supervisor
// opens no query engine or background workers.
func (c Config) snapshotLoader(ctx context.Context) (lakerecords.LoadTableSnapshot, error) {
	return c.snapshotLoaderFor(ctx, "generic")
}

func (c Config) snapshotLoaderFor(ctx context.Context, namespace string) (lakerecords.LoadTableSnapshot, error) {
	tablesURL, err := c.catalogTablesURL(ctx, namespace)
	if err != nil {
		return nil, err
	}
	load, err := lakerecords.RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, tablesURL)
	if err != nil {
		return nil, errors.New("snapshot loader configuration failed")
	}
	return load, nil
}

func (c Config) catalogTablesURL(ctx context.Context, namespace string) (string, error) {
	if namespace != "generic" && namespace != "fieldvalue" {
		return "", errors.New("unsupported catalog namespace")
	}
	code, b, err := c.management(ctx, "GET", "/catalog/v1/config?warehouse="+url.QueryEscape(c.Warehouse), nil)
	var cfg struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err != nil || code != 200 || json.Unmarshal(b, &cfg) != nil || cfg.Defaults["prefix"] == "" {
		return "", errors.New("catalog warehouse unavailable; run explicit local initialization first")
	}
	return c.CatalogURL + "/catalog/v1/" + url.PathEscape(cfg.Defaults["prefix"]) + "/namespaces/" + namespace + "/tables", nil
}

func (c Config) openAdmission(ctx context.Context, owner string, directBulk bool) (*sql.DB, *lakerecords.Admission, lakerecords.LoadTableSnapshot, error) {
	db, err := sql.Open("pgx", c.ControlDSN)
	if err != nil {
		return nil, nil, nil, errors.New("control database configuration failed")
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	fail := func(message string) (*sql.DB, *lakerecords.Admission, lakerecords.LoadTableSnapshot, error) {
		db.Close()
		return nil, nil, nil, errors.New(message)
	}
	if db.PingContext(ctx) != nil {
		return fail("control database unavailable")
	}
	store, err := lakerecords.New(c.opener(), "lake", "generic")
	if err != nil {
		return fail("record store configuration failed")
	}
	// Upload lifetime follows the bounded preparation context, not the short
	// metadata-request timeout. Parts stream from disk without whole-file RAM.
	store, err = store.WithProjectionObjectWriter(c.bucketClient(0), c.Bucket)
	if err != nil {
		return fail("projection publisher configuration failed")
	}
	if c.SparkPreparationURL != "" && !c.DisableBackgroundWorkers {
		store, err = store.WithSparkPreparation(c.SparkPreparationURL, c.SparkPreparationToken)
		if err != nil {
			return fail("Spark preparation endpoint configuration failed")
		}
	}

	store, err = store.WithBulkResources(c.BulkMemoryMiB, c.BulkTempMiB)
	if err != nil {
		return fail("bulk resource configuration failed")
	}
	if c.ScalarProjections != 0 {
		store, err = store.WithScalarProjections(c.ScalarProjections)
		if err != nil {
			return fail("scalar projection configuration failed")
		}
	}
	if c.SubtreeProjections {
		store = store.WithSubtreeProjections()
	}
	load, err := c.snapshotLoader(ctx)
	if err != nil {
		return fail(err.Error())
	}
	store, err = store.WithPublicationSnapshotLoader(load)
	if err != nil {
		return fail("publication verification configuration failed")
	}
	if directBulk {
		info, statErr := os.Stat(c.MaintenanceBinary)
		if statErr != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
			return fail("bulk registration executable unavailable")
		}
		commandConfig := c.maintenanceConfig()
		commandConfig.Namespace = "generic"
		register, registerErr := lakerecords.NewBulkRegisterCommand(commandConfig)
		if registerErr != nil {
			return fail("bulk registration configuration failed")
		}
		store, err = store.WithBulkFileRegistrar(register)
		if err != nil {
			return fail("bulk registration configuration failed")
		}
	}
	a, err := lakerecords.NewAdmission(db, store, c.Warehouse)
	if owner != "" {
		a, err = lakerecords.NewProcessAdmission(db, store, c.Warehouse, owner)
	}
	if err != nil {
		return fail("admission configuration failed")
	}
	// Bound only a new idle collection's publication wait. This amortizes native
	// commits and downstream refreshes across ordinary single-record API bursts.
	a, err = a.WithPublicationBatchWindow(500 * time.Millisecond)
	if err != nil {
		return fail("publication batching configuration failed")
	}
	if a.Init(ctx) != nil {
		return fail("admission initialization failed")
	}
	return db, a, load, nil
}

// PublishBulkPlan is an explicit operator operation. It uses the same catalog,
// PostgreSQL fence and snapshot verifier as the serving path, but it does not
// start an HTTP listener or background workers.
func (c Config) PublishBulkPlan(ctx context.Context, importID, dir string) (lakerecords.BulkPublishResult, error) {
	started := time.Now()
	db, admission, _, err := c.openAdmission(ctx, "", true)
	if err != nil {
		return lakerecords.BulkPublishResult{}, err
	}
	defer db.Close()
	result, err := admission.PublishBulkPlan(ctx, importID, dir)
	result.ElapsedMS = time.Since(started).Milliseconds()
	return result, err
}

// CompactFieldValueTable is an explicit one-turn operator operation. It uses
// the same durable shard fence and isolated maintenance binary as the automatic
// worker, but starts neither the HTTP server nor unrelated background work.
// Repeating it drains bounded posting rewrites until the returned active turn
// was a no-op and the shard clears its due flag.
func (c Config) CompactFieldValueTable(ctx context.Context, table string) (lakerecords.FieldValueCompactionResult, error) {
	db, admission, _, err := c.openAdmission(ctx, "", false)
	if err != nil {
		return lakerecords.FieldValueCompactionResult{}, err
	}
	defer db.Close()
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	if err != nil {
		return lakerecords.FieldValueCompactionResult{}, err
	}
	config := c.maintenanceConfig()
	config.Namespace = "fieldvalue"
	// This explicit operator call executes exactly one bounded rewrite. A fresh
	// child makes recovery diagnostics independent of the long-lived worker wire
	// session while preserving the same immutable operation/base replay key.
	config.ReuseProcess = false
	executor, err := lakerecords.NewMaintenanceCommand(config, load)
	if err != nil {
		return lakerecords.FieldValueCompactionResult{}, err
	}
	defer executor.Close()
	return admission.CompactFieldValueTable(ctx, table, load, executor, true)
}

// ReclaimFieldValueTable advances one exact snapshot/object cleanup turn for a
// posting table. It is the operator counterpart of the automatic reclaimer and
// uses the same durable frozen plan, version binding, and retry semantics.
type FieldValueReclamationResult struct {
	Table string `json:"table"`
	Turns int    `json:"turns"`
	Done  bool   `json:"done"`
}

func (c Config) ReclaimFieldValueTable(ctx context.Context, table string) (FieldValueReclamationResult, error) {
	result := FieldValueReclamationResult{Table: table}
	db, admission, _, err := c.openAdmission(ctx, "", false)
	if err != nil {
		return result, err
	}
	defer db.Close()
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	if err != nil {
		return result, err
	}
	config := c.maintenanceConfig()
	config.Namespace = "fieldvalue"
	executor, err := lakerecords.NewMaintenanceCommand(config, load)
	if err != nil {
		return result, err
	}
	defer executor.Close()
	// One durable turn deletes at most one exact object version. Reuse the DB and
	// isolated child so an operator drain does not pay process startup per file.
	// The hard cap keeps this command finite even if control state is corrupted.
	for result.Turns < 4096 {
		active, reclaimErr := admission.ReclaimFieldValueTable(ctx, table, load, executor, true)
		if reclaimErr != nil {
			return result, reclaimErr
		}
		if !active {
			result.Done = true
			return result, nil
		}
		result.Turns++
	}
	return result, lakerecords.ErrBackpressure
}

func (c Config) Open(ctx context.Context) (*collectionapi.Server, *lakerecords.CollectionAPI, Worker, func(), error) {
	owner := os.Getenv(lakerecords.QueryProcessOwnerEnv)
	if owner == "" && os.Getenv("LAKE_QUERY_PROCESS_GUARD_FD") != "" {
		return nil, nil, nil, nil, errors.New("guard identity missing")
	}
	db, a, load, err := c.openAdmission(ctx, owner, false)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	fail := func(message string) (*collectionapi.Server, *lakerecords.CollectionAPI, Worker, func(), error) {
		db.Close()
		return nil, nil, nil, nil, errors.New(message)
	}
	repo, err := schemapg.New(db, c.Warehouse)
	if err != nil {
		return fail("schema configuration failed")
	}
	if repo.Init(ctx) != nil {
		return fail("schema initialization failed")
	}
	if !c.DisableBackgroundWorkers {
		if _, refreshErr := repo.RefreshFieldValueAutomation(ctx, 10_000); refreshErr != nil {
			return fail("field-value automation reconciliation failed")
		}
	}
	var semanticWorker Worker
	if c.Embeddings != nil {
		store, storeErr := metasemantic.NewStore(db, c.Warehouse)
		if storeErr != nil || store.Init(ctx) != nil {
			return fail("semantic index initialization failed")
		}
		searcher, searchErr := metasemantic.NewBudgetedSearcher(store, c.Embeddings, c.EmbeddingBudget)
		if searchErr != nil {
			return fail("semantic search configuration failed")
		}
		repo = repo.WithSemantic(searcher)
		worker := metanav.Worker{
			Tenant: c.Tenant, Source: repo, Store: store, Provider: c.Embeddings,
			Poll: c.Poll, Lease: 2 * time.Minute, MaxDocuments: 64, MaxTextBytes: 256 << 10,
			Budget: c.EmbeddingBudget,
		}
		semanticWorker = worker.Run
	}
	// A healthy listener must not hide a missing extension or unusable catalog
	// attachment until the first write. This is a bounded startup probe, not a scan.
	probe, err := c.opener()(ctx)
	if err != nil {
		return fail("engine/catalog startup probe failed")
	}
	if probe.Close() != nil {
		return fail("engine startup probe did not close")
	}
	readerOptions := lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true, Open: c.queryOpener()}
	readerOptions.UsePublishedFieldContracts = c.QueryAccessKey != "" && (!c.TrinoQueries || c.TrinoQueryUser != "")
	if readerOptions.UsePublishedFieldContracts {
		readerOptions.PostingLoad, err = c.snapshotLoaderFor(ctx, "fieldvalue")
		if err != nil {
			return fail("selective index snapshot loader configuration failed")
		}
	}
	r, err := lakerecords.NewQueryReader(a, load, readerOptions)
	if owner != "" {
		r, err = lakerecords.NewProcessQueryReader(a, load, owner, readerOptions)
	}
	if err != nil {
		return fail("protected reader configuration failed")
	}
	var trinoExecutor *lakerecords.TrinoQueryReader
	var trinoMaintenance *lakerecords.TrinoQueryReader
	if c.TrinoQueries {
		client, queryErr := trino.NewQueuedClient(ctx, c.TrinoEndpoint)
		if queryErr != nil {
			r.Close()
			return fail("foreground Trino qualification failed")
		}
		trinoMaintenance, queryErr = lakerecords.NewTrinoQueryReader(r, client)
		if queryErr == nil && c.TrinoQueryUser != "" {
			client, queryErr = client.WithUser(c.TrinoQueryUser)
		}
		if queryErr == nil {
			trinoExecutor, queryErr = lakerecords.NewTrinoQueryReader(r, client)
		}
		if queryErr != nil {
			r.Close()
			return fail("foreground Trino reader configuration failed")
		}
	}
	maintenanceWorker, closeMaintenance, err := c.openMaintenance(a, load, trinoMaintenance)
	if err != nil {
		r.Close()
		return fail("requested maintenance initialization failed")
	}
	var fieldValueWorkers []Worker
	var closeFieldValueReaders []func() error
	var closeFieldValueReclaimer func() error
	var rangeWorker *lakerecords.CountSummaryProjectionWorker
	var fieldValueReader *lakerecords.FieldValueLakeReader
	if !c.DisableBackgroundWorkers {
		derivedLoad, loadErr := c.snapshotLoaderFor(ctx, "fieldvalue")
		if loadErr != nil {
			closeMaintenance()
			r.Close()
			return fail("field-value snapshot loader configuration failed")
		}
		fieldValues, writerErr := lakerecords.NewShardedFieldValueLake(c.opener(), "lake", "fieldvalue", c.FieldValueTable, c.FieldValueBuckets, c.FieldValueShards)
		if writerErr != nil || ensureFieldValueIndex(ctx, db, c.Warehouse, c.FieldValueTable, c.FieldValueBuckets, c.FieldValueShards, fieldValues) != nil {
			closeMaintenance()
			r.Close()
			return fail("field-value index initialization failed")
		}
		fieldValueReader, writerErr = lakerecords.NewReusableFieldValueLakeReader(a, c.queryOpener(), derivedLoad, min(c.FieldValueBuckets*2, 1024))
		if writerErr != nil {
			closeMaintenance()
			r.Close()
			return fail("field-value index reader initialization failed")
		}
		closeFieldValueReaders = append(closeFieldValueReaders, fieldValueReader.Close)
		membershipConfig := c.maintenanceConfig()
		membershipConfig.Namespace = "fieldvalue"
		membershipReplace, membershipErr := lakerecords.NewOwnedMembershipCommand(membershipConfig)
		if membershipErr != nil {
			closeMaintenance()
			r.Close()
			return fail("membership projection replacement initialization failed")
		}
		membershipLake, membershipErr := lakerecords.NewMembershipProjectionLake(a, c.opener(), derivedLoad,
			membershipReplace, "lake", "fieldvalue")
		if membershipErr != nil {
			closeMaintenance()
			r.Close()
			return fail("membership projection lake initialization failed")
		}
		jointRanges := c.SparkPreparationURL != "" && !c.ExternalCountSummary && !c.TrinoCountSummary
		if !jointRanges {
			membershipWorker, membershipErr := lakerecords.NewMembershipProjectionWorker(a, fieldValueReader,
				membershipLake, c.MembershipProjectionTempDir, lakerecords.MembershipProjectionBuildOptions{
					MemoryMiB: min(c.BulkMemoryMiB, c.BulkTempMiB), SpillMiB: min(c.BulkTempMiB, 65536), Threads: c.MembershipProjectionThreads,
				})
			if membershipErr != nil {
				closeMaintenance()
				r.Close()
				return fail("membership projection worker initialization failed")
			}
			fieldValueWorkers = append(fieldValueWorkers, func(runCtx context.Context) error {
				runCtx = lakerecords.WithFieldValuePhaseObserver(runCtx, func(event lakerecords.FieldValuePhaseEvent) {
					log.Printf("membership phase; phase=%s success=%t elapsed_ms=%d", event.Phase, event.Success, event.Elapsed.Milliseconds())
				})
				return membershipWorker.Run(runCtx, c.Poll, c.MembershipProjectionStepTimeout, func(err error) {
					log.Printf("membership projection generation failed; exact prior generation retained; class=%s", fieldValueErrorClass(err))
				})
			})
		}
		if !c.ExternalCountSummary && !c.TrinoCountSummary {
			if err := a.CheckLegacyCountSummaryPublisher(ctx); err != nil {
				closeMaintenance()
				r.Close()
				return fail("count summary namespace is bound to Trino; select trino or external worker")
			}
			countReplace, countReplaceErr := lakerecords.NewBulkReplaceCommand(membershipConfig)
			if countReplaceErr != nil {
				closeMaintenance()
				r.Close()
				return fail("count summary registration initialization failed")
			}
			countSummaryLake, countSummaryErr := lakerecords.NewCountSummaryProjectionLake(a, c.opener(), derivedLoad,
				countReplace, "lake", "fieldvalue")
			if countSummaryErr != nil {
				closeMaintenance()
				r.Close()
				return fail("count summary projection lake initialization failed")
			}
			var countCheckpoints lakerecords.CountSummaryCheckpointStore
			if c.CountSummaryBucketCheckpoints {
				countCheckpoints, countSummaryErr = lakerecords.NewCountSummaryCheckpointCommand(membershipConfig,
					"s3://"+c.Bucket+"/"+c.Warehouse+"/jsonstorage-count-checkpoints/v1")
				if countSummaryErr != nil {
					closeMaintenance()
					r.Close()
					return fail("count summary checkpoint initialization failed")
				}
			}
			countSummaryWorker, countSummaryErr := lakerecords.NewCountSummaryProjectionWorker(a, fieldValueReader,
				countSummaryLake, filepath.Join(c.MembershipProjectionTempDir, "count-summary"),
				lakerecords.MembershipProjectionBuildOptions{
					MemoryMiB: min(c.BulkMemoryMiB, c.BulkTempMiB), SpillMiB: min(c.BulkTempMiB, 65536), Threads: c.MembershipProjectionThreads,
					CountSummaryCheckpoints: countCheckpoints,
				})
			if countSummaryErr == nil && jointRanges {
				countSummaryErr = countSummaryWorker.EnableRangePublication(ctx, membershipLake)
				rangeWorker = countSummaryWorker
			}
			if countSummaryErr != nil {
				closeMaintenance()
				r.Close()
				return fail("count summary projection worker initialization failed")
			}
			fieldValueWorkers = append(fieldValueWorkers, func(runCtx context.Context) error {
				runCtx = lakerecords.WithFieldValuePhaseObserver(runCtx, func(event lakerecords.FieldValuePhaseEvent) {
					log.Printf("count summary phase; phase=%s success=%t elapsed_ms=%d", event.Phase, event.Success, event.Elapsed.Milliseconds())
				})
				return countSummaryWorker.Run(runCtx, c.Poll, c.MembershipProjectionStepTimeout, func(err error) {
					log.Printf("count summary generation failed; exact prior generation retained; class=%s", fieldValueErrorClass(err))
				})
			})
		}
		if c.TrinoCountSummary {
			tablesURL, e := c.catalogTablesURL(ctx, "fieldvalue")
			var host *lakerecords.TrinoSummaryHost
			if e == nil {
				host, e = lakerecords.NewTrinoSummaryHost(ctx, lakerecords.TrinoSummaryHostConfig{
					Admission: a, Endpoint: c.TrinoEndpoint, Catalog: "lake", Schema: "fieldvalue",
					ControlCatalog: c.TrinoControlCatalog, TablesURL: tablesURL, HTTP: &http.Client{Timeout: 10 * time.Second},
					PageSize: 128, Workers: 1, Lease: 30 * time.Second, TurnTimeout: c.MembershipProjectionStepTimeout,
					IdleDelay: c.Poll, ErrorDelay: max(c.Poll, time.Second), AutomaticEnrollment: true,
					OnError: func(err error) {
						log.Printf("Trino count summary work deferred; prior exact generation retained; class=%s", fieldValueErrorClass(err))
					},
				})
			}
			if e != nil {
				closeMaintenance()
				r.Close()
				return fail("Trino count worker qualification or namespace activation failed")
			}
			fieldValueWorkers = append(fieldValueWorkers, host.Run)
		}
		registerConfig := c.maintenanceConfig()
		registerConfig.Namespace = "fieldvalue"
		fieldValueRegister, registerErr := lakerecords.NewBulkRegisterCommand(registerConfig)
		if registerErr == nil {
			fieldValues, writerErr = fieldValues.WithBulkFileRegistrar(derivedLoad, fieldValueRegister)
		} else {
			writerErr = registerErr
		}
		if writerErr != nil {
			closeMaintenance()
			r.Close()
			return fail("field-value bulk registration initialization failed")
		}
		reclaimConfig := c.maintenanceConfig()
		reclaimConfig.Namespace = "fieldvalue"
		reclaimer, reclaimErr := lakerecords.NewMaintenanceCommand(reclaimConfig, derivedLoad)
		if reclaimErr != nil {
			closeMaintenance()
			r.Close()
			return fail("field-value reclamation initialization failed")
		}
		closeFieldValueReclaimer = reclaimer.Close
		if rangeWorker != nil {
			rangeWorker.EnableRangeCleanup(reclaimer)
		}
		fieldValueWorkers = append(fieldValueWorkers, func(runCtx context.Context) error {
			runCtx = lakerecords.WithFieldValuePhaseObserver(runCtx, func(event lakerecords.FieldValuePhaseEvent) {
				log.Printf("field maintenance phase; phase=%s success=%t elapsed_ms=%d", event.Phase, event.Success, event.Elapsed.Milliseconds())
			})
			return a.RunFieldValueReclamation(runCtx, derivedLoad, reclaimer, c.Poll, func(err error) {
				log.Printf("field-value reclamation operation failed; automatic retry pending; class=%s", fieldValueErrorClass(err))
			})
		})
		fieldValueWorkers = append(fieldValueWorkers, func(runCtx context.Context) error {
			runCtx = lakerecords.WithFieldValuePhaseObserver(runCtx, func(event lakerecords.FieldValuePhaseEvent) {
				log.Printf("field maintenance phase; phase=%s success=%t elapsed_ms=%d", event.Phase, event.Success, event.Elapsed.Milliseconds())
			})
			return a.RunFieldValueCompaction(runCtx, derivedLoad, reclaimer, c.Poll, func(err error) {
				log.Printf("field-value posting compaction failed; exact base retained for retry; class=%s", fieldValueErrorClass(err))
			})
		})
		for i := 0; i < c.FieldValueWorkers; i++ {
			var background *lakerecords.QueryReader
			if owner != "" {
				background, writerErr = lakerecords.NewProcessQueryReader(a, load, owner, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
			} else {
				background, writerErr = lakerecords.NewQueryReader(a, load, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
			}
			if writerErr != nil {
				for _, closeReader := range closeFieldValueReaders {
					_ = closeReader()
				}
				closeMaintenance()
				r.Close()
				return fail("field-value protected reader configuration failed")
			}
			worker, workerErr := lakerecords.NewFieldValueWorker(a, background, fieldValues, derivedLoad, c.FieldValueTable, c.FieldValueRetainValues, repo)
			if workerErr != nil {
				_ = background.Close()
				for _, closeReader := range closeFieldValueReaders {
					_ = closeReader()
				}
				closeMaintenance()
				r.Close()
				return fail("field-value worker configuration failed")
			}
			closeFieldValueReaders = append(closeFieldValueReaders, background.Close)
			fieldValueWorkers = append(fieldValueWorkers, func(runCtx context.Context) error {
				runCtx = lakerecords.WithFieldValuePhaseObserver(runCtx, func(event lakerecords.FieldValuePhaseEvent) {
					log.Printf("field-value grouped phase; phase=%s success=%t elapsed_ms=%d units=%d declared_source_records=%d declared_source_bytes=%d source_records=%d indexed_records=%d occurrence_rows=%d posting_rows=%d output_files=%d output_bytes=%d source_read_ms=%d extract_ms=%d occurrence_write_ms=%d posting_write_ms=%d finish_ms=%d",
						event.Phase, event.Success, event.Elapsed.Milliseconds(), event.Units,
						event.DeclaredSourceRecords, event.DeclaredSourceBytes, event.SourceRecords,
						event.IndexedRecords, event.OccurrenceRows, event.PostingRows,
						event.OutputFiles, event.OutputBytes, event.SourceReadElapsed.Milliseconds(),
						event.ExtractElapsed.Milliseconds(), event.OccurrenceWriteElapsed.Milliseconds(),
						event.PostingWriteElapsed.Milliseconds(), event.FinishElapsed.Milliseconds())
				})
				return worker.RunWithTurnTimeout(runCtx, c.Poll, c.FieldValueStepTimeout, func(err error) {
					log.Printf("field-value derivation operation failed; automatic retry pending; class=%s", fieldValueErrorClass(err))
				})
			})
		}
	}
	var closeRelationshipReaders []func() error
	close := func() {
		closeMaintenance()
		if closeFieldValueReclaimer != nil {
			_ = closeFieldValueReclaimer()
		}
		for _, closeReader := range closeFieldValueReaders {
			_ = closeReader()
		}
		for _, closeReader := range closeRelationshipReaders {
			_ = closeReader()
		}
		r.Close()
		db.Close()
	}
	ports, err := lakerecords.NewCollectionAPI(a, r, repo)
	if err != nil {
		close()
		return nil, nil, nil, nil, errors.New("collection ports unavailable")
	}
	var queryRecovery Worker
	if c.TrinoQueries {
		var queryErr error
		ports, queryErr = ports.WithQueryExecutor(trinoExecutor)
		if queryErr != nil {
			close()
			return nil, nil, nil, nil, queryErr
		}
		// This is foreground-read ownership recovery, not optional discovery.
		// Keep it running even when background derivation is disabled.
		queryRecovery = func(ctx context.Context) error {
			// Recovery spans foreground reads and registration/retirement writes.
			// Use the maintenance identity; foreground dispatch never receives it.
			return trinoMaintenance.RunRecovery(ctx, time.Second, func(_ int, err error) {
				if err != nil && !errors.Is(err, context.Canceled) {
					log.Printf("foreground Trino recovery incomplete; class=%s", fieldValueErrorClass(err))
				}
			})
		}
	}
	if fieldValueReader != nil {
		ports, err = ports.WithFieldValueReader(fieldValueReader)
		if err != nil {
			close()
			return nil, nil, nil, nil, err
		}
	}
	ports, err = ports.WithAutomaticRelationships(c.IdentityScopes)
	if err != nil {
		close()
		return nil, nil, nil, nil, err
	}
	ports, err = ports.WithInferredRelationships(c.InferredRelationships)
	if err != nil {
		close()
		return nil, nil, nil, nil, err
	}
	if err = ports.ScheduleRelationshipPolicyBackfill(context.Background(), c.Tenant); err != nil {
		close()
		return nil, nil, nil, nil, err
	}
	var relationshipWorkers []Worker
	for i := 0; i < c.RelationshipWorkers; i++ {
		relationshipHandlers, closeReader, handlerErr := ports.BackgroundAutomationHandlers(repo, c.Planner)
		if handlerErr != nil {
			close()
			return nil, nil, nil, nil, handlerErr
		}
		closeRelationshipReaders = append(closeRelationshipReaders, closeReader)
		runner := backgroundwork.Runner{
			Store: repo, Handlers: relationshipHandlers,
			Budget: backgroundwork.Budget{
				WallTime: c.RelationshipStepTimeout, ScanBytes: 512 << 20, MetadataReads: 128,
				OutputBytes: 256 << 10, ModelCalls: 8, InputTokens: 50_000, OutputTokens: 8_000,
			},
			Lease: c.RelationshipStepTimeout + time.Minute, StepTimeout: c.RelationshipStepTimeout, PollInterval: c.Poll,
			CleanupTimeout: 5 * time.Second, MaxRetries: 5,
			BaseBackoff: time.Second, MaxBackoff: 5 * time.Minute,
		}
		relationshipWorkers = append(relationshipWorkers, func(runCtx context.Context) error {
			runCtx = lakerecords.WithFieldValueNominationPhaseObserver(runCtx, func(event lakerecords.FieldValueNominationPhaseEvent) {
				log.Printf("field-value nomination phase; phase=%s success=%t elapsed_ms=%d references=%d probe_values=%d coverage_collections=%d posting_cuts=%d candidates=%d",
					event.Phase, event.Success, event.Elapsed.Milliseconds(), event.References, event.ProbeValues,
					event.CoverageCollections, event.PostingCuts, event.Candidates)
			})
			return runner.Run(runCtx)
		})
	}
	handler, err := collectionapi.NewWithOptions(ports, ports, ports, c.TenantResolver, collectionapi.Options{ObserveQueryFailure: func(err error) { log.Printf("collection query failed; class=%s", fieldValueErrorClass(err)) }, Questions: c.Questions, Collections: repo, CollectionTags: repo, Navigation: repo, Planner: c.Planner, IntentPlanner: c.Planner, UsePlanHandles: true, Automatic: ports, Examples: ports, AuthorizeExamples: c.AuthorizeExamples, Relationships: ports, RelationshipValidation: ports, Meaning: ports, AuthorizeMeaning: c.AuthorizeMeaning, ClarificationMemory: repo, WorkloadEvidence: repo})
	if err != nil {
		close()
		return nil, nil, nil, nil, err
	}
	workers := append([]Worker{semanticWorker, maintenanceWorker}, fieldValueWorkers...)
	workers = append(workers, relationshipWorkers...)
	return handler, ports, c.readProfileWorkers(joinWorkers(workers...), queryRecovery), close, nil
}
