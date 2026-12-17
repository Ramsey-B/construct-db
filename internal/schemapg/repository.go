// Package schemapg persists bounded schema generations in the existing control
// database. It has no dependency on DuckDB, Iceberg or the raw-record adapter.
package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/schemacatalog"
)

type Repository struct {
	db                *sql.DB
	namespace         string
	checkpoints       *jsonprofile.CheckpointCache
	semantic          metanav.SemanticSearcher
	privateEnrollment bool
}

// WithSemantic returns an immutable repository view with optional metadata-only
// semantic nomination. Exact SQL authority and lexical fallback are unchanged.
func (r *Repository) WithSemantic(searcher metanav.SemanticSearcher) *Repository {
	copy := *r
	copy.semantic = searcher
	return &copy
}

// CheckpointCacheStats exposes bounded cost counters, not cached data or authority.
func (r *Repository) CheckpointCacheStats() jsonprofile.CheckpointCacheStats {
	return r.checkpoints.Stats()
}

func New(db *sql.DB, namespace string) (*Repository, error) {
	if db == nil || namespace == "" || len(namespace) > 4096 {
		return nil, errors.New("schema repository configuration")
	}
	return &Repository{db: db, namespace: namespace, checkpoints: jsonprofile.NewCheckpointCache(64, 8<<20)}, nil
}

func (r *Repository) Init(ctx context.Context) error {
	_, err := r.db.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS json_schema;
CREATE TABLE IF NOT EXISTS json_schema.current (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), profile BYTEA NOT NULL,
 PRIMARY KEY(namespace,tenant,collection), CHECK(octet_length(profile)<=8388608)
);
ALTER TABLE json_schema.current ADD COLUMN IF NOT EXISTS catalog_id BIGSERIAL;
ALTER TABLE json_schema.current ADD COLUMN IF NOT EXISTS header BYTEA;
CREATE UNIQUE INDEX IF NOT EXISTS schema_catalog_id ON json_schema.current(catalog_id);
CREATE INDEX IF NOT EXISTS schema_collection_page ON json_schema.current(namespace,tenant,collection COLLATE "C");
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE TABLE IF NOT EXISTS json_schema.fields (
 catalog_id BIGINT NOT NULL REFERENCES json_schema.current(catalog_id) ON DELETE CASCADE,
 field_id TEXT NOT NULL, path TEXT COLLATE "C" NOT NULL,
 path_prefix BYTEA NOT NULL, search TEXT NOT NULL, types JSONB NOT NULL, field JSONB NOT NULL,
 PRIMARY KEY(catalog_id,field_id)
);
CREATE INDEX IF NOT EXISTS schema_field_path ON json_schema.fields(catalog_id,path_prefix);
CREATE INDEX IF NOT EXISTS schema_field_search ON json_schema.fields USING gin(search gin_trgm_ops);
CREATE INDEX IF NOT EXISTS schema_field_types ON json_schema.fields USING gin(types);`+historyDDL+checkpointDDL+inventoryDDL+unitsDDL+discoveryDDL+meaningDDL+validationDDL+rangesDDL+navigationDDL+automaticRelationshipDDL+backgroundWorkDDL+automationPolicyDDL+clarificationMemoryDDL+workloadEvidenceDDL)
	if err != nil {
		return err
	}
	_, err = r.db.ExecContext(ctx, collectionTagsDDL+fieldValueEnrollmentDDL)
	return err
}

func (r *Repository) Load(ctx context.Context, c jsonprofile.Collection) (schemacatalog.Generation, error) {
	var g schemacatalog.Generation
	if err := c.Validate(); err != nil {
		return g, err
	}
	var b []byte
	var indexed bool
	var indexedOnly bool
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return g, err
	}
	defer tx.Rollback()
	var catalogID int64
	err = tx.QueryRowContext(ctx, `SELECT revision,profile,header IS NOT NULL,indexed_only,catalog_id FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3`, r.namespace, c.TenantID, c.CollectionID).Scan(&g.Revision, &b, &indexed, &indexedOnly, &catalogID)
	if errors.Is(err, sql.ErrNoRows) {
		return g, schemacatalog.ErrNotFound
	}
	if err != nil {
		return g, err
	}
	if len(b) > 8<<20 || json.Unmarshal(b, &g.Profile) != nil || g.Profile.Source.Collection != c {
		return schemacatalog.Generation{}, schemacatalog.ErrNotReady
	}
	// Compatibility-only whole-profile API. Serving workers and queries use the
	// bounded Header/Search/Lookup ports. Never silently truncate a wide schema.
	if indexedOnly {
		rows, e := tx.QueryContext(ctx, `SELECT field FROM json_schema.fields WHERE catalog_id=$1 ORDER BY path_prefix,path LIMIT 2049`, catalogID)
		if e != nil {
			return g, e
		}
		size := 0
		for rows.Next() {
			var raw []byte
			var f jsonprofile.Field
			if e = rows.Scan(&raw); e != nil {
				rows.Close()
				return g, e
			}
			size += len(raw)
			if len(g.Profile.Fields) == 2048 || size > 8<<20 {
				rows.Close()
				return schemacatalog.Generation{}, schemacatalog.ErrPagedRequired
			}
			if json.Unmarshal(raw, &f) != nil {
				rows.Close()
				return schemacatalog.Generation{}, schemacatalog.ErrNotReady
			}
			g.Profile.Fields = append(g.Profile.Fields, f)
		}
		if e = errors.Join(rows.Err(), rows.Close()); e != nil {
			return g, e
		}
	}
	if err = tx.Commit(); err != nil {
		return schemacatalog.Generation{}, err
	}
	// Upgrade through the inference worker one collection at a time, not a
	// startup corpus scan or a request-time whole-profile fallback.
	if !indexed {
		if err := r.backfill(ctx, g); err != nil {
			return schemacatalog.Generation{}, err
		}
	}
	return g, nil
}

func (r *Repository) Replace(ctx context.Context, expected int64, p jsonprofile.Summary) (schemacatalog.Generation, error) {
	return r.replace(ctx, expected, p, nil, false)
}
func (r *Repository) ReplaceDiscovery(ctx context.Context, expected int64, p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature) (schemacatalog.Generation, error) {
	return r.replace(ctx, expected, p, signatures, true)
}
func (r *Repository) replace(ctx context.Context, expected int64, p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature, discovery bool) (schemacatalog.Generation, error) {
	var g schemacatalog.Generation
	if err := p.Source.Collection.Validate(); err != nil {
		return g, err
	}
	if expected < 0 || p.Version != jsonprofile.Version || p.Range != nil {
		return g, schemacatalog.ErrNotReady
	}
	b, err := json.Marshal(p)
	if err != nil {
		return g, err
	}
	if len(b) > 8<<20 {
		return g, schemacatalog.ErrNotReady
	}
	header, fields, err := indexPayload(p)
	if err != nil {
		return g, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return g, err
	}
	defer tx.Rollback()
	catalogID, err := r.newGeneration(ctx, tx, p.Source.Collection)
	if err != nil {
		return g, err
	}
	var row *sql.Row
	if expected == 0 {
		row = tx.QueryRowContext(ctx, `INSERT INTO json_schema.current(namespace,tenant,collection,revision,profile,header,catalog_id) VALUES($1,$2,$3,1,$4,$5,$6) ON CONFLICT DO NOTHING RETURNING revision`, r.namespace, p.Source.TenantID, p.Source.CollectionID, b, header, catalogID)
	} else {
		row = tx.QueryRowContext(ctx, `UPDATE json_schema.current SET revision=revision+1,profile=$5,header=$6,catalog_id=$7,indexed_only=false WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$4 RETURNING revision`, r.namespace, p.Source.TenantID, p.Source.CollectionID, expected, b, header, catalogID)
	}
	if err = row.Scan(&g.Revision); errors.Is(err, sql.ErrNoRows) {
		return g, schemacatalog.ErrConflict
	}
	if err != nil {
		return g, err
	}
	if err = replaceFields(ctx, tx, catalogID, fields); err != nil {
		return schemacatalog.Generation{}, err
	}
	if err = replaceNavigation(ctx, tx, catalogID, p); err != nil {
		return schemacatalog.Generation{}, err
	}
	if err = r.replaceDiscovery(ctx, tx, catalogID, p, signatures, discovery); err != nil {
		return schemacatalog.Generation{}, err
	}
	if discovery {
		if err = r.enqueueAutomationJobs(ctx, tx, catalogID, g.Revision, p, signatures); err != nil {
			return schemacatalog.Generation{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return schemacatalog.Generation{}, err
	}
	g.Profile = p
	return g, nil
}

func (r *Repository) enqueueAutomationJobs(ctx context.Context, tx *sql.Tx, catalogID, revision int64, p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature) error {
	if r.privateEnrollment {
		return nil
	}
	fingerprint, err := relationshipFingerprint(p, signatures)
	if err != nil {
		return err
	}
	semantic, err := metanav.SemanticFingerprint(p.Source.CollectionID, p.Fields)
	if err != nil {
		return err
	}
	var previousFingerprint, previousSemantic string
	if err = tx.QueryRowContext(ctx, `SELECT relationship_fingerprint, semantic_fingerprint FROM json_schema.current WHERE catalog_id=$1`, catalogID).Scan(&previousFingerprint, &previousSemantic); err != nil {
		return err
	}
	if previousFingerprint != fingerprint {
		if _, err = tx.ExecContext(ctx, `UPDATE json_schema.current SET relationship_fingerprint=$2 WHERE catalog_id=$1`, catalogID, fingerprint); err != nil {
			return err
		}
		spec := relationshipCandidateSpec(p, signatures, fingerprint)
		jobID, specErr := spec.ID()
		raw, marshalErr := json.Marshal(spec)
		if specErr != nil || marshalErr != nil {
			return schemacatalog.ErrNotReady
		}
		if _, err = r.enqueueTx(ctx, tx, spec, jobID, raw, 0, time.Now()); err != nil {
			return err
		}
	}
	if previousSemantic != semantic {
		if _, err = tx.ExecContext(ctx, `UPDATE json_schema.current SET semantic_fingerprint=$2 WHERE catalog_id=$1`, catalogID, semantic); err != nil {
			return err
		}
		spec := backgroundwork.JobSpec{
			Tenant: p.Source.TenantID, Kind: "semantic_enrichment", HandlerVersion: 1,
			SchedulingGroup: p.Source.CollectionID,
			Target:          p.Source.CollectionID, PolicyRevision: "automation-policy-v1",
			Inputs: []backgroundwork.Revision{
				{Name: "fingerprint", Value: semantic},
			},
			Required: backgroundwork.Budget{WallTime: 20 * time.Second, MetadataReads: 32, OutputBytes: 64 << 10},
		}
		jobID, specErr := spec.ID()
		raw, marshalErr := json.Marshal(spec)
		if specErr != nil || marshalErr != nil {
			return schemacatalog.ErrNotReady
		}
		// Structural profiling commonly publishes several successive generations
		// while one ingestion burst discovers new fields. Keep model work behind a
		// short durable quiet period: every newer semantic fingerprint cancels the
		// pending revision and starts a fresh window. Deterministic schema and
		// relationship work remains immediately claimable, and foreground reads do
		// not wait for this timer.
		semanticNotBefore := time.Now().Add(semanticAutomationQuietPeriod)
		if _, err = r.enqueueTx(ctx, tx, spec, jobID, raw, -1, semanticNotBefore); err != nil {
			return err
		}
		if err = r.enqueueSemanticRelationshipTx(ctx, tx, p.Source.TenantID, p.Source.CollectionID,
			"semantic_relationship_explore", []backgroundwork.Revision{{Name: "fingerprint", Value: semantic}}, -2, semanticNotBefore); err != nil {
			return err
		}
	}
	return nil
}

func relationshipCandidateSpec(p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature, fingerprint string,
	extra ...backgroundwork.Revision) backgroundwork.JobSpec {
	inputs := []backgroundwork.Revision{{Name: "fingerprint", Value: fingerprint}}
	inputs = append(inputs, extra...)
	return backgroundwork.JobSpec{
		Tenant: p.Source.TenantID, Kind: relationshipCandidateLane(signatures), HandlerVersion: 1,
		SchedulingGroup: p.Source.CollectionID,
		ServiceWeight:   4, // Direct metadata discovery retains capacity beside exploratory work.
		Target:          p.Source.CollectionID, PolicyRevision: "automatic_relationships_v1",
		Inputs:   inputs,
		Required: backgroundwork.Budget{WallTime: 20 * time.Second, MetadataReads: 128, OutputBytes: 256 << 10},
	}
}

const semanticAutomationQuietPeriod = 2 * time.Second

func (r *Repository) enqueueSemanticRelationshipTx(ctx context.Context, tx *sql.Tx, tenant, collection, kind string, inputs []backgroundwork.Revision, priority int, notBefore time.Time) error {
	spec := backgroundwork.JobSpec{
		Tenant: tenant, Kind: kind, HandlerVersion: 1,
		SchedulingGroup: collection,
		ServiceWeight:   1,
		Target:          collection, PolicyRevision: "semantic-relationship-proposal-v1",
		Inputs:   inputs,
		Required: backgroundwork.Budget{WallTime: 30 * time.Second, MetadataReads: 64, ModelCalls: 2, InputTokens: 32_000, OutputTokens: 8_000, OutputBytes: 128 << 10},
	}
	jobID, err := spec.ID()
	if err != nil {
		return schemacatalog.ErrNotReady
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return schemacatalog.ErrNotReady
	}
	_, err = r.enqueueTx(ctx, tx, spec, jobID, raw, priority, notBefore)
	return err
}

func relationshipCandidateLane(signatures []jsonprofile.DiscoverySignature) string {
	// A UUID-shaped singleton or any eligible field with at least two observed
	// distinct values is cheap, value-free evidence that this collection can
	// contribute a useful relationship. Put it in a separately fair-scheduled
	// lane so late arrivals do not wait behind thousands of singleton/noise-only
	// collections. This is scheduling only: both lanes run the identical bounded
	// nomination handler and all ordinary evidence/validation policy still applies.
	for _, signature := range signatures {
		if signature.ProbeEligible() && (signature.Format == "uuid" || len(signature.Hashes) >= 2) {
			return "relationship_candidates_signal"
		}
	}
	return "relationship_candidates"
}

func loadCatalogAutomation(ctx context.Context, tx *sql.Tx, catalogID int64, source jsonprofile.Source) (jsonprofile.Summary, []jsonprofile.DiscoverySignature, error) {
	p := jsonprofile.Summary{Version: jsonprofile.Version, Source: source, Complete: true}
	rows, err := tx.QueryContext(ctx, `SELECT field FROM json_schema.fields WHERE catalog_id=$1 ORDER BY path`, catalogID)
	if err != nil {
		return p, nil, err
	}
	for rows.Next() {
		var raw []byte
		var field jsonprofile.Field
		if err = rows.Scan(&raw); err != nil {
			rows.Close()
			return jsonprofile.Summary{}, nil, err
		}
		if json.Unmarshal(raw, &field) != nil {
			rows.Close()
			return jsonprofile.Summary{}, nil, schemacatalog.ErrNotReady
		}
		p.Fields = append(p.Fields, field)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	sigRows, err := tx.QueryContext(ctx, `SELECT signature FROM json_schema.discovery_fields WHERE catalog_id=$1 ORDER BY field_id`, catalogID)
	if err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	defer sigRows.Close()
	var signatures []jsonprofile.DiscoverySignature
	for sigRows.Next() {
		var raw []byte
		var signature jsonprofile.DiscoverySignature
		if err = sigRows.Scan(&raw); err != nil {
			return jsonprofile.Summary{}, nil, err
		}
		if json.Unmarshal(raw, &signature) != nil {
			return jsonprofile.Summary{}, nil, schemacatalog.ErrNotReady
		}
		signatures = append(signatures, signature)
	}
	return p, signatures, sigRows.Err()
}
