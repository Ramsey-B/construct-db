package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// SchemaSource adapts protected immutable lake cuts to the engine-independent
// schema service. Durable write enrollment drives automatic discovery; schema
// work is not part of the already-committed write's success/failure boundary.
type SchemaSource struct {
	reader    *QueryReader
	workLease time.Duration
}

const (
	defaultSchemaStepTimeout = 45 * time.Second
	schemaLeaseFinishMargin  = 15 * time.Second
)

// backgroundStageError adds a bounded, non-sensitive operation label while
// preserving the original error for retry and errors.Is/As decisions. Runtime
// logs may expose BackgroundStage, but never the wrapped error text.
type backgroundStageError struct {
	stage string
	err   error
}

func (e *backgroundStageError) Error() string           { return "background collection operation failed" }
func (e *backgroundStageError) Unwrap() error           { return e.err }
func (e *backgroundStageError) BackgroundStage() string { return e.stage }

func withBackgroundStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	var staged interface{ BackgroundStage() string }
	if errors.As(err, &staged) {
		return err
	}
	return &backgroundStageError{stage: stage, err: err}
}

func NewSchemaSource(reader *QueryReader) (*SchemaSource, error) {
	if reader == nil || !reader.protectCuts {
		return nil, errors.New("schema inference requires protected query cuts")
	}
	return &SchemaSource{reader: reader, workLease: defaultSchemaStepTimeout + schemaLeaseFinishMargin}, nil
}

// WithStepTimeout returns an independent source whose durable claim outlives
// one bounded profiling turn. A lease shorter than the turn lets another host
// claim the same expensive scan while it is still healthy; the small margin
// also leaves time for the completion transaction after the turn returns.
func (s *SchemaSource) WithStepTimeout(timeout time.Duration) (*SchemaSource, error) {
	if s == nil || timeout < 30*time.Second || timeout > 10*time.Minute {
		return nil, ErrQueryBudget
	}
	copy := *s
	copy.workLease = timeout + schemaLeaseFinishMargin
	return &copy, nil
}

func (s *SchemaSource) Discover(ctx context.Context, after string, limit int) ([]jsonprofile.Collection, string, error) {
	if limit < 1 || limit > 100 || len(after) > 64 {
		return nil, "", ErrQueryBudget
	}
	a := s.reader.admission
	rows, err := a.control.QueryContext(ctx, `SELECT scope,tenant,collection FROM lake_admission.collections WHERE namespace=$1 AND scope>$2 ORDER BY scope LIMIT $3`, a.namespace, after, limit)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var result []jsonprofile.Collection
	var cursor string
	for rows.Next() {
		var c jsonprofile.Collection
		if err = rows.Scan(&cursor, &c.TenantID, &c.CollectionID); err != nil {
			return nil, "", err
		}
		result = append(result, c)
	}
	if len(result) < limit {
		cursor = ""
	}
	return result, cursor, rows.Err()
}

func (s *SchemaSource) Open(ctx context.Context, c jsonprofile.Collection) (schemacatalog.Snapshot, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	cut, err := s.reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		return nil, err
	}
	return &schemaSnapshot{reader: s.reader, cut: cut, collection: c}, nil
}

func (s *SchemaSource) ObserveSource(ctx context.Context, c jsonprofile.Collection) (jsonprofile.Source, error) {
	return s.reader.observeSchemaIdentity(ctx, c)
}

type schemaSnapshot struct {
	reader         *QueryReader
	cut            QueryCut
	collection     jsonprofile.Collection
	units          map[string]*schemaFile
	inventory      *nativeUnitInventory
	inventoryOwner inventoryOwner // Independent checkpoint head, same native inventory contract.
	livePopulation *int64         // Exact receipt copied into the protected refresh job.
}

type inventoryOwner string

const (
	schemaInventoryOwner     inventoryOwner = ""
	projectionInventoryOwner inventoryOwner = ":projection"
	fieldValueInventoryOwner inventoryOwner = ":fields"
)

func (s *schemaSnapshot) inventoryHeadScope() string {
	// One durable head per worker lane, not per source snapshot. Independent
	// jobs may pin different cuts; moving one lane must not cancel another.
	return scopeKey(s.collection) + string(s.inventoryOwner)
}

// schemaSourceAlgorithm versions the inference path whose evidence is published
// for an immutable Iceberg cut. A data snapshot can remain unchanged across a
// binary upgrade, so changing a paging/coverage contract must change this value
// to make existing catalogs rebuild instead of taking Refresh's same-source
// fast path.
const schemaSourceAlgorithm = "iceberg-schema-source-v3"

// SchemaIdentity hides physical bucket addresses behind an opaque source ID.
// Its input comes only from the reader-owned cut, never model metadata.
// An immutable Iceberg snapshot is identified by table UUID + snapshot ID;
// metadata-only commits must not invalidate raw-content schema evidence. Version
// the identity encoding to force one safe rebuild of pre-migration catalogs.
func (c QueryCut) SchemaIdentity(collection string) (jsonprofile.Source, error) {
	snapshot, ok := c.tables[collection]
	if !ok || c.reader == nil {
		return jsonprofile.Source{}, ErrQueryCut
	}
	return schemaSnapshotIdentity(jsonprofile.Collection{TenantID: c.tenant, CollectionID: collection}, snapshot), nil
}

func schemaSnapshotIdentity(id jsonprofile.Collection, snapshot TableSnapshot) jsonprofile.Source {
	content := snapshot.SnapshotID
	if snapshot.SchemaSnapshotID > 0 {
		content = snapshot.SchemaSnapshotID
	}
	wire, _ := json.Marshal(struct {
		Collection jsonprofile.Collection
		Version    string
		TableUUID  string
		SnapshotID int64
	}{id, schemaSourceAlgorithm, snapshot.TableUUID, content})
	return jsonprofile.Source{Collection: id, Slice: "current", Snapshot: hashString(string(wire))}
}

// Metadata observation does not read snapshot files or authorize execution. A
// fresh catalog response provides the immutable identity already in memory, so
// there is no file lifetime to pin. Receipt validation and every data access
// continue to use Capture and its retention/visibility protocol.
func (r *QueryReader) observeSchemaIdentity(ctx context.Context, c jsonprofile.Collection) (jsonprofile.Source, error) {
	if c.Validate() != nil {
		return jsonprofile.Source{}, ErrQueryCut
	}
	if err := r.lifetime.enter(); err != nil {
		return jsonprofile.Source{}, err
	}
	defer r.lifetime.active.Done()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return jsonprofile.Source{}, err
	}
	epoch, cacheable, err := r.schemaObservationEpoch(ctx, c)
	if err != nil {
		return jsonprofile.Source{}, err
	}
	if cacheable {
		if id, found := r.schemaObservations.get(c, epoch); found {
			return id, ctx.Err()
		}
	}
	table, _ := tableName(c)
	snapshot, err := r.load(ctx, table)
	if err != nil {
		return jsonprofile.Source{}, err
	}
	if err := ctx.Err(); err != nil {
		return jsonprofile.Source{}, err
	}
	if !validSnapshot(snapshot) {
		return jsonprofile.Source{}, ErrQueryCut
	}
	if err := r.bindSchemaContent(ctx, c, &snapshot); err != nil {
		return jsonprofile.Source{}, err
	}
	id := schemaSnapshotIdentity(c, snapshot)
	if cacheable {
		r.schemaObservations.put(c, epoch, id)
	}
	return id, nil
}

func (s *schemaSnapshot) Identity() jsonprofile.Source {
	id, _ := s.cut.SchemaIdentity(s.collection.CollectionID)
	return id
}

func (s *schemaSnapshot) Close() error {
	if s.cut.refresh != nil {
		// Retention belongs to the durable job, not this attempt/process.
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.reader.ReleaseCut(ctx, s.cut)
}

func (s *schemaSnapshot) Walk(ctx context.Context, limit int64, visit func([]byte) error) (complete bool, resultErr error) {
	r := s.reader
	if limit < 1 || limit > 10000000 || visit == nil {
		return false, ErrQueryBudget
	}
	if err := r.lifetime.enter(); err != nil {
		return false, err
	}
	defer r.lifetime.active.Done()
	if !time.Now().Before(s.cut.until) {
		return false, ErrQueryCut
	}
	ctx, cancel := context.WithDeadline(ctx, s.cut.until)
	defer cancel()
	use, err := r.beginCutExecution(ctx, s.cut)
	if err != nil {
		return false, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.finishCutExecution(s.cut, use))
		if resultErr != nil {
			complete = false
		}
	}()
	snapshot := s.cut.tables[s.collection.CollectionID]
	if snapshot.SnapshotID == 0 {
		return true, nil
	}
	db, release, err := r.queryDB(ctx, s.collection.TenantID)
	if err != nil {
		return false, err
	}
	defer func() { release(resultErr == nil) }()
	rows, err := db.QueryContext(ctx, `SELECT raw_bytes FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND NOT deleted LIMIT ?`, snapshot.MetadataLocation, snapshot.SnapshotID, s.collection.TenantID, s.collection.CollectionID, limit+1)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var n int64
	for rows.Next() {
		if n == limit {
			return false, nil
		}
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			return false, err
		}
		if err = visit(raw); err != nil {
			return false, err
		}
		n++
	}
	return true, rows.Err()
}

// ExecuteInferred resolves stable field IDs exclusively from the durable,
// automatically inferred catalog. Callers supply a logical plan, not paths or
// catalog authority. Exact signed-integer fields require complete numeric
// spelling evidence. Relationships and decimal/exponent casts remain unsupported.
func (r *QueryReader) ExecuteInferred(ctx context.Context, cut QueryCut, repo schemacatalog.Reader, p QueryPlan, limits QueryLimits) (QueryResult, error) {
	if repo == nil || cut.reader != r || len(cut.tables) != 1 || p.Relation != "" {
		return QueryResult{}, ErrQueryPlan
	}
	id, err := cut.SchemaIdentity(p.Collection)
	if err != nil {
		return QueryResult{}, err
	}
	ids, err := p.ReferencedFields()
	if err != nil {
		return QueryResult{}, err
	}
	g, err := repo.Lookup(ctx, id.Collection, 0, ids)
	if errors.Is(err, schemacatalog.ErrField) {
		return QueryResult{}, ErrQueryPlan
	}
	if err != nil {
		return QueryResult{}, err
	}
	return r.executeInferredGeneration(ctx, cut, g, p, limits)
}

// The generation is loaded by trusted server orchestration, never a caller.
// Keep it fixed through execution; a second catalog read could switch generations
// after an API checked the client's expected generation.
func (r *QueryReader) executeInferredGeneration(ctx context.Context, cut QueryCut, g schemacatalog.Generation, p QueryPlan, limits QueryLimits) (QueryResult, error) {
	catalog, err := inferredQueryCatalog(cut, g, p)
	if err != nil {
		return QueryResult{}, err
	}
	return r.Execute(ctx, cut, catalog, p, limits)
}

func inferredQueryCatalog(cut QueryCut, g schemacatalog.Generation, p QueryPlan) (QueryCatalog, error) {
	id, err := cut.SchemaIdentity(p.Collection)
	if err != nil {
		return QueryCatalog{}, err
	}
	if err = requireQueryGeneration(g, id); err != nil {
		return QueryCatalog{}, err
	}
	catalog := QueryCatalog{Tenant: cut.tenant, Collections: map[string]QueryCollection{p.Collection: queryCollection(g, id)}}
	return catalog, nil
}

// A published schema is a field contract, not a data-snapshot lock. When the
// source differs, the compiler checks every referenced contract against the
// captured records before releasing any result (including empty aggregates).
func requireQueryGeneration(g schemacatalog.Generation, source jsonprofile.Source) error {
	if g.Profile.Source.Collection != source.Collection || g.Profile.Source.Slice != source.Slice {
		return schemacatalog.ErrConflict
	}
	return g.Require(g.Profile.Source)
}

func queryCollection(g schemacatalog.Generation, source jsonprofile.Source) QueryCollection {
	return QueryCollection{Fields: inferredQueryFields(g), ValidateTypes: g.Profile.Source != source}
}

func inferredQueryFields(g schemacatalog.Generation) map[string]QueryField {
	fields := map[string]QueryField{}
	for _, f := range g.Profile.Fields {
		ref, err := g.Resolve(f.ID)
		if err != nil {
			continue
		}
		q := QueryField{Path: ref.Path, Type: ref.Type}
		if ref.Type == "string" {
			for _, format := range []string{"iso-date", "rfc3339-date-time"} {
				if f.Formats[format] > 0 && f.Formats[format] == f.Types["string"] {
					q.Format = format
				}
			}
		}
		if len(ref.ArrayPaths) > 0 {
			q.Array = ref.ArrayPaths[0]
			q.Nested = ref.ArrayPaths[1:]
		}
		fields[f.ID] = q
	}
	return fields
}
