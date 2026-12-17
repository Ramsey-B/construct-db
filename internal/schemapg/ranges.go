package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// A generation is built without a visible current pointer. Existing indexes and
// discovery queries continue to join through current, so staging cannot leak.
// Migration is transactional and one-time; old writers must be stopped.
const rangesDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.generations (
 id BIGINT PRIMARY KEY DEFAULT nextval(pg_get_serial_sequence('json_schema.current','catalog_id')::regclass),
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='schema_current_generation_fk' AND conrelid='json_schema.current'::regclass) THEN
  INSERT INTO json_schema.generations(id,namespace,tenant,collection)
   SELECT catalog_id,namespace,tenant,collection FROM json_schema.current ON CONFLICT DO NOTHING;
  ALTER TABLE json_schema.fields DROP CONSTRAINT fields_catalog_id_fkey;
  ALTER TABLE json_schema.fields ADD CONSTRAINT fields_catalog_id_fkey FOREIGN KEY(catalog_id) REFERENCES json_schema.generations(id) ON DELETE CASCADE;
  ALTER TABLE json_schema.discovery_fields DROP CONSTRAINT discovery_fields_catalog_id_fkey;
  ALTER TABLE json_schema.discovery_fields ADD CONSTRAINT discovery_fields_catalog_id_fkey FOREIGN KEY(catalog_id) REFERENCES json_schema.generations(id) ON DELETE CASCADE;
  ALTER TABLE json_schema.current ADD CONSTRAINT schema_current_generation_fk FOREIGN KEY(catalog_id) REFERENCES json_schema.generations(id);
 END IF;
END $$;
ALTER TABLE json_schema.current ADD COLUMN IF NOT EXISTS indexed_only BOOLEAN NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS json_schema.range_builds (
 id BIGINT PRIMARY KEY REFERENCES json_schema.generations(id) ON DELETE CASCADE,
 expected BIGINT NOT NULL, source BYTEA NOT NULL CHECK(octet_length(source)<=32768),
 limits BYTEA NOT NULL CHECK(octet_length(limits)<=4096), inventory TEXT NOT NULL,
 units BIGINT NOT NULL, pending BIGINT NOT NULL CHECK(pending>=0),
 records BIGINT, published BOOLEAN NOT NULL DEFAULT false,
 population_verified BOOLEAN NOT NULL DEFAULT false
);
ALTER TABLE json_schema.range_builds ADD COLUMN IF NOT EXISTS population_verified BOOLEAN NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS json_schema.range_heads (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 build BIGINT NOT NULL REFERENCES json_schema.range_builds(id), PRIMARY KEY(namespace,tenant,collection)
);
CREATE TABLE IF NOT EXISTS json_schema.range_work (
 id BIGSERIAL PRIMARY KEY, build BIGINT NOT NULL REFERENCES json_schema.range_builds(id) ON DELETE CASCADE,
 revision BIGINT NOT NULL DEFAULT 1,
 after_path TEXT NOT NULL CHECK(octet_length(after_path)<=4096),
 through_path TEXT NOT NULL CHECK(octet_length(through_path)<=4096),
 unit_index BIGINT NOT NULL DEFAULT 0, evidence BYTEA NOT NULL DEFAULT '' CHECK(octet_length(evidence)<=8388608),
 done BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS schema_range_pending ON json_schema.range_work(build,id) WHERE NOT done;
CREATE INDEX IF NOT EXISTS schema_range_build_work ON json_schema.range_work(build,id);
CREATE INDEX IF NOT EXISTS schema_generation_cleanup ON json_schema.generations(namespace,id);
CREATE TABLE IF NOT EXISTS json_schema.range_units (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, cache_key TEXT NOT NULL,
 revision BIGINT NOT NULL, state BYTEA NOT NULL CHECK(octet_length(state)<=12582912),
 touched TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(namespace,scope,cache_key)
);
CREATE INDEX IF NOT EXISTS schema_range_unit_expiry ON json_schema.range_units(namespace,touched);
ALTER TABLE json_schema.range_units ADD COLUMN IF NOT EXISTS empty_unit BOOLEAN NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS json_schema.range_aggregates (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, cache_key TEXT NOT NULL,
 units BIGINT NOT NULL CHECK(units>0), evidence BYTEA NOT NULL CHECK(octet_length(evidence)<=8388608),
 touched TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(namespace,scope,cache_key)
);
CREATE INDEX IF NOT EXISTS schema_range_aggregate_expiry ON json_schema.range_aggregates(namespace,touched);
DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='json_schema.range_builds'::regclass AND attname='units' AND atttypid='integer'::regtype) THEN
  ALTER TABLE json_schema.range_builds ALTER COLUMN units TYPE BIGINT;
  ALTER TABLE json_schema.range_work ALTER COLUMN unit_index TYPE BIGINT;
  ALTER TABLE json_schema.range_aggregates ALTER COLUMN units TYPE BIGINT;
 END IF;
END $$;
`

func (r *Repository) newGeneration(ctx context.Context, tx *sql.Tx, c jsonprofile.Collection) (int64, error) {
	var id int64
	err := tx.QueryRowContext(ctx, `INSERT INTO json_schema.generations(namespace,tenant,collection) VALUES($1,$2,$3) RETURNING id`, r.namespace, c.TenantID, c.CollectionID).Scan(&id)
	return id, err
}

func (r *Repository) BeginRanges(ctx context.Context, expected int64, source jsonprofile.Source, limits jsonprofile.Limits, inventory string, units int) (schemacatalog.RangeBuild, error) {
	var b schemacatalog.RangeBuild
	if expected < 0 || units < 0 || len(inventory) != 64 {
		return b, schemacatalog.ErrNotReady
	}
	if _, err := jsonprofile.NewRange(source, limits, jsonprofile.FieldRange{}); err != nil {
		return b, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return b, err
	}
	defer tx.Rollback()
	c := source.Collection
	// A hash collision only serializes unrelated builders; identity is always
	// checked in full below. This lock lasts for metadata operations only.
	lock, _ := json.Marshal([]string{r.namespace, c.TenantID, c.CollectionID})
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, string(lock)); err != nil {
		return b, err
	}
	var revision, oldID int64
	err = tx.QueryRowContext(ctx, `SELECT revision,catalog_id FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3 FOR SHARE`, r.namespace, c.TenantID, c.CollectionID).Scan(&revision, &oldID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return b, err
	}
	if revision != expected {
		return b, schemacatalog.ErrConflict
	}
	var sb, lb []byte
	err = tx.QueryRowContext(ctx, `SELECT b.id,b.expected,b.source,b.limits,b.inventory,b.units FROM json_schema.range_heads h JOIN json_schema.range_builds b ON b.id=h.build WHERE h.namespace=$1 AND h.tenant=$2 AND h.collection=$3`, r.namespace, c.TenantID, c.CollectionID).Scan(&b.ID, &b.Expected, &sb, &lb, &b.Inventory, &b.Units)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return b, err
	}
	if err == nil {
		if json.Unmarshal(sb, &b.Source) != nil || json.Unmarshal(lb, &b.Limits) != nil {
			return b, schemacatalog.ErrNotReady
		}
		if b.Expected == expected && b.Source == source && b.Limits == limits && b.Inventory == inventory && b.Units == units {
			return b, tx.Commit()
		}
	}
	planID := oldID
	if err == nil {
		planID = b.ID
	}
	b = schemacatalog.RangeBuild{Expected: expected, Source: source, Limits: limits, Inventory: inventory, Units: units}
	b.ID, err = r.newGeneration(ctx, tx, c)
	if err != nil {
		return b, err
	}
	sb, _ = json.Marshal(source)
	lb, _ = json.Marshal(limits)
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.range_builds(id,expected,source,limits,inventory,units,pending) VALUES($1,$2,$3,$4,$5,$6,0)`, b.ID, expected, sb, lb, inventory, units); err != nil {
		return b, err
	}
	// Ranges partition path space independently of source contents. Carry forward
	// even an unfinished build's splits across writes; its aggregate/cursors are
	// NOT carried forward. Head/current locks protect this complete partition plan
	// from orphan cleanup until the copy commits.
	res, err := tx.ExecContext(ctx, `INSERT INTO json_schema.range_work(build,after_path,through_path) SELECT $1,w.after_path,w.through_path FROM json_schema.range_work w WHERE w.build=$2 ORDER BY w.id`, b.ID, planID)
	if err != nil {
		return b, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return b, err
	}
	if n == 0 {
		if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.range_work(build,after_path,through_path) VALUES($1,'','')`, b.ID); err != nil {
			return b, err
		}
		n = 1
	}
	if _, err = tx.ExecContext(ctx, `UPDATE json_schema.range_builds SET pending=$2 WHERE id=$1`, b.ID, n); err != nil {
		return b, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.range_heads(namespace,tenant,collection,build) VALUES($1,$2,$3,$4) ON CONFLICT(namespace,tenant,collection) DO UPDATE SET build=excluded.build`, r.namespace, c.TenantID, c.CollectionID, b.ID); err != nil {
		return b, err
	}
	return b, tx.Commit()
}

// lockBuild checks the active identity under a short transaction. A stale worker
// cannot mutate or publish a build replaced by a newer source/limits/inventory.
func (r *Repository) lockBuild(ctx context.Context, tx *sql.Tx, b schemacatalog.RangeBuild) error {
	// Match BeginRanges' lock order before touching current/head rows. Its share
	// lock keeps the old partition plan alive while copying boundaries, including
	// against concurrent publication followed by incremental orphan cleanup.
	lock, _ := json.Marshal([]string{r.namespace, b.Source.TenantID, b.Source.CollectionID})
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, string(lock)); err != nil {
		return err
	}
	var expected int64
	var source, limits []byte
	var inventory string
	var units int
	var published bool
	err := tx.QueryRowContext(ctx, `SELECT b.expected,b.source,b.limits,b.inventory,b.units,b.published FROM json_schema.range_builds b JOIN json_schema.range_heads h ON h.build=b.id WHERE b.id=$1 AND h.namespace=$2 AND h.tenant=$3 AND h.collection=$4 FOR UPDATE OF b,h`, b.ID, r.namespace, b.Source.TenantID, b.Source.CollectionID).Scan(&expected, &source, &limits, &inventory, &units, &published)
	if errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.ErrConflict
	}
	if err != nil {
		return err
	}
	var s jsonprofile.Source
	var l jsonprofile.Limits
	if json.Unmarshal(source, &s) != nil || json.Unmarshal(limits, &l) != nil {
		return schemacatalog.ErrNotReady
	}
	if published || expected != b.Expected || s != b.Source || l != b.Limits || inventory != b.Inventory || units != b.Units {
		return schemacatalog.ErrConflict
	}
	return nil
}

func (r *Repository) NextRange(ctx context.Context, b schemacatalog.RangeBuild) (schemacatalog.RangeWork, bool, error) {
	var w schemacatalog.RangeWork
	err := r.db.QueryRowContext(ctx, `SELECT w.id,w.revision,w.after_path,w.through_path,w.unit_index,w.evidence FROM json_schema.range_work w JOIN json_schema.range_heads h ON h.build=w.build WHERE w.build=$1 AND h.namespace=$2 AND h.tenant=$3 AND h.collection=$4 AND NOT w.done ORDER BY w.id LIMIT 1`, b.ID, r.namespace, b.Source.TenantID, b.Source.CollectionID).Scan(&w.ID, &w.Revision, &w.Range.After, &w.Range.Through, &w.Unit, &w.Evidence)
	if errors.Is(err, sql.ErrNoRows) {
		return w, false, nil
	}
	if err == nil && len(w.Evidence) > 0 {
		// A hint only: the domain still verifies the exact wire and source. On
		// damaged bytes it follows the existing full-validation refusal path.
		w.Checkpoint, _ = r.checkpoints.Decode(w.Evidence)
	}
	return w, err == nil, err
}

func rangeAggregate(b schemacatalog.RangeBuild, w schemacatalog.RangeWork) (*jsonprofile.Evidence, error) {
	e, err := rangeEvidence(w.Evidence, w.Checkpoint)
	if err != nil {
		return nil, err
	}
	s := e.Header()
	source, err := schemacatalog.RangeAggregateSource(b, w)
	if err != nil {
		return nil, err
	}
	if !e.IsLeaf() || e.Partition() != "" || s.Source != source || s.Limits != b.Limits || s.Range == nil || *s.Range != w.Range || !s.Complete || s.RecordsSeen != s.RecordsProfiled {
		return nil, schemacatalog.ErrNotReady
	}
	return e, nil
}

func (r *Repository) SaveRange(ctx context.Context, b schemacatalog.RangeBuild, fromUnit int, w schemacatalog.RangeWork) error {
	if fromUnit < 0 || w.Unit <= fromUnit || w.Unit > b.Units || w.Unit-fromUnit > schemacatalog.RangeStepsPerTurn*schemacatalog.RangeGroupUnits {
		return schemacatalog.ErrNotReady
	}
	if _, err := rangeAggregate(b, w); err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = r.lockBuild(ctx, tx, b); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE json_schema.range_work SET revision=revision+1,unit_index=$4,evidence=$5 WHERE build=$1 AND id=$2 AND revision=$3 AND NOT done AND unit_index=$8 AND after_path=$6 AND through_path=$7`, b.ID, w.ID, w.Revision, w.Unit, w.Evidence, w.Range.After, w.Range.Through, fromUnit)
	if err = changedOne(res, err); err != nil {
		return err
	}
	if w.Contributions != nil {
		if err = r.cacheRangeAggregate(ctx, tx, b, w); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err == nil {
		r.checkpoints.Remember(w.Evidence, w.Checkpoint)
	}
	return err
}
func changedOne(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return schemacatalog.ErrConflict
	}
	return nil
}

func (r *Repository) SplitRange(ctx context.Context, b schemacatalog.RangeBuild, w schemacatalog.RangeWork, at string) error {
	a, z, err := w.Range.Split(at)
	if err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = r.lockBuild(ctx, tx, b); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM json_schema.range_work WHERE build=$1 AND id=$2 AND revision=$3 AND NOT done AND after_path=$4 AND through_path=$5`, b.ID, w.ID, w.Revision, w.Range.After, w.Range.Through)
	if err = changedOne(res, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.range_work(build,after_path,through_path) VALUES($1,$2,$3),($1,$3,$4)`, b.ID, a.After, a.Through, z.Through); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE json_schema.range_builds SET pending=pending+1 WHERE id=$1`, b.ID); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *Repository) StageRange(ctx context.Context, b schemacatalog.RangeBuild, w schemacatalog.RangeWork) error {
	e, err := rangeAggregate(b, w)
	if err != nil {
		return err
	}
	if w.Unit != b.Units {
		return schemacatalog.ErrNotReady
	}
	p := e.SummaryWithExamples()
	p.Source = b.Source
	p.Version = jsonprofile.Version
	p.Range = nil
	_, fields, err := indexPayload(p)
	if err != nil {
		return err
	} // one bounded partition, never all fields
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = r.lockBuild(ctx, tx, b); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE json_schema.range_work SET done=true,revision=revision+1,evidence='' WHERE build=$1 AND id=$2 AND revision=$3 AND NOT done AND unit_index=$4 AND after_path=$5 AND through_path=$6 AND (evidence=$7 OR ($4=0 AND octet_length(evidence)=0))`, b.ID, w.ID, w.Revision, w.Unit, w.Range.After, w.Range.Through, w.Evidence)
	if err = changedOne(res, err); err != nil {
		return err
	}
	res, err = tx.ExecContext(ctx, `UPDATE json_schema.range_builds SET pending=pending-1,records=$2 WHERE id=$1 AND pending>0 AND (records IS NULL OR records=$2)`, b.ID, p.RecordsSeen)
	if err = changedOne(res, err); err != nil {
		return err
	}
	if err = insertFields(ctx, tx, b.ID, fields); err != nil {
		return err
	}
	if err = upsertNavigation(ctx, tx, b.ID, p); err != nil {
		return err
	}
	if err = r.writeDiscovery(ctx, tx, b.ID, p, e.DiscoverySignatures(), true, false); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *Repository) VerifyRangePopulation(ctx context.Context, b schemacatalog.RangeBuild, expected int64) error {
	if expected < 0 {
		return schemacatalog.ErrNotReady
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = r.lockBuild(ctx, tx, b); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE json_schema.range_builds SET population_verified=true
WHERE id=$1 AND pending=0 AND records=$2 AND NOT published`, b.ID, expected)
	if err = changedOne(res, err); err != nil {
		if errors.Is(err, schemacatalog.ErrConflict) {
			return schemacatalog.ErrNotReady
		}
		return err
	}
	return tx.Commit()
}

func (r *Repository) PublishRanges(ctx context.Context, b schemacatalog.RangeBuild) (schemacatalog.Generation, error) {
	var g schemacatalog.Generation
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return g, err
	}
	defer tx.Rollback()
	if err = r.lockBuild(ctx, tx, b); err != nil {
		return g, err
	}
	var pending int64
	var records sql.NullInt64
	var populationVerified bool
	if err = tx.QueryRowContext(ctx, `SELECT pending,records,population_verified FROM json_schema.range_builds WHERE id=$1`, b.ID).Scan(&pending, &records, &populationVerified); err != nil {
		return g, err
	}
	if pending != 0 || !records.Valid || !populationVerified {
		return g, schemacatalog.ErrPending
	}
	p := jsonprofile.Summary{Version: jsonprofile.Version, Source: b.Source, Limits: b.Limits, RecordsSeen: records.Int64, RecordsProfiled: records.Int64, Complete: true}
	header, err := json.Marshal(p)
	if err != nil || len(header) > 64<<10 {
		return g, schemacatalog.ErrNotReady
	}
	var row *sql.Row
	if b.Expected == 0 {
		row = tx.QueryRowContext(ctx, `INSERT INTO json_schema.current(namespace,tenant,collection,revision,catalog_id,profile,header,discovery_version,indexed_only) VALUES($1,$2,$3,1,$4,$5,$5,$6,true) ON CONFLICT DO NOTHING RETURNING revision`, r.namespace, b.Source.TenantID, b.Source.CollectionID, b.ID, header, jsonprofile.DiscoveryVersion)
	} else {
		row = tx.QueryRowContext(ctx, `UPDATE json_schema.current SET revision=revision+1,catalog_id=$5,profile=$6,header=$6,discovery_version=$7,indexed_only=true WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$4 RETURNING revision`, r.namespace, b.Source.TenantID, b.Source.CollectionID, b.Expected, b.ID, header, jsonprofile.DiscoveryVersion)
	}
	if err = row.Scan(&g.Revision); errors.Is(err, sql.ErrNoRows) {
		return g, schemacatalog.ErrConflict
	}
	if err != nil {
		return g, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE json_schema.range_builds SET published=true WHERE id=$1`, b.ID); err != nil {
		return g, err
	}
	profile, signatures, err := loadCatalogAutomation(ctx, tx, b.ID, b.Source)
	if err != nil {
		return g, err
	}
	if err = r.enqueueAutomationJobs(ctx, tx, b.ID, g.Revision, profile, signatures); err != nil {
		return g, err
	}
	if err = tx.Commit(); err != nil {
		return g, err
	}
	g.Profile = p
	return g, nil
}

func rangeUnitKey(id string, r jsonprofile.FieldRange) string {
	b, _ := json.Marshal([]any{id, r})
	return schemacatalog.UnitDigest(string(b))
}
func (r *Repository) LoadRangeUnit(ctx context.Context, c jsonprofile.Collection, id string, part jsonprofile.FieldRange) (schemacatalog.RangeUnit, error) {
	return r.loadRangeUnit(ctx, c, id, part, false)
}
func (r *Repository) LoadEmptyRangeUnit(ctx context.Context, c jsonprofile.Collection, id string) (schemacatalog.RangeUnit, error) {
	return r.loadRangeUnit(ctx, c, id, jsonprofile.FieldRange{}, true)
}
func (r *Repository) loadRangeUnit(ctx context.Context, c jsonprofile.Collection, id string, part jsonprofile.FieldRange, emptyOnly bool) (schemacatalog.RangeUnit, error) {
	var out schemacatalog.RangeUnit
	if c.Validate() != nil || len(id) != 64 || part.Validate() != nil {
		return out, schemacatalog.ErrNotReady
	}
	var wire []byte
	var revision int64
	query := `SELECT revision,state FROM json_schema.range_units WHERE namespace=$1 AND scope=$2 AND cache_key=$3`
	if emptyOnly {
		query += ` AND empty_unit`
	}
	err := r.db.QueryRowContext(ctx, query, r.namespace, checkpointScope(c), rangeUnitKey(id, part)).Scan(&revision, &wire)
	if errors.Is(err, sql.ErrNoRows) {
		return out, schemacatalog.ErrNotFound
	}
	if err != nil {
		return out, err
	}
	if json.Unmarshal(wire, &out) != nil || out.Source.Collection != c || out.Range != part {
		return out, schemacatalog.ErrNotReady
	}
	out.Revision = revision
	if !emptyOnly {
		out.Checkpoint, _ = r.checkpoints.Decode(out.Evidence)
	}
	return out, nil
}
func (r *Repository) SaveRangeUnit(ctx context.Context, id string, expected int64, in schemacatalog.RangeUnit) error {
	e, err := rangeEvidence(in.Evidence, in.Checkpoint)
	if err != nil {
		return err
	}
	s := e.Header()
	if expected < 0 || len(id) != 64 || len(in.Cursor) > 4096 || len(in.Digest) > 256 || in.Source.Slice != schemacatalog.RangeUnitSlice || !e.IsLeaf() || e.Partition() != "" || s.Source != in.Source || s.Range == nil || *s.Range != in.Range || !s.Complete {
		return schemacatalog.ErrNotReady
	}
	in.Revision = 0
	wire, err := json.Marshal(in)
	if err != nil || len(wire) > 12<<20 {
		return schemacatalog.ErrNotReady
	}
	var res sql.Result
	// Only validated complete whole-domain zero evidence gets the compact lookup
	// marker. Existing rows start false and can be rebuilt; no migration blob scan.
	empty := in.Done && in.Range == (jsonprofile.FieldRange{}) && s.RecordsSeen == 0 && s.RecordsProfiled == 0 && e.StateSize().Fields == 0
	if expected == 0 {
		res, err = r.db.ExecContext(ctx, `INSERT INTO json_schema.range_units(namespace,scope,cache_key,revision,state,empty_unit) VALUES($1,$2,$3,1,$4,$5) ON CONFLICT DO NOTHING`, r.namespace, checkpointScope(in.Source.Collection), rangeUnitKey(id, in.Range), wire, empty)
	} else {
		res, err = r.db.ExecContext(ctx, `UPDATE json_schema.range_units SET revision=revision+1,state=$5,empty_unit=$6,touched=clock_timestamp() WHERE namespace=$1 AND scope=$2 AND cache_key=$3 AND revision=$4`, r.namespace, checkpointScope(in.Source.Collection), rangeUnitKey(id, in.Range), expected, wire, empty)
	}
	if err = changedOne(res, err); err == nil {
		r.checkpoints.Remember(in.Evidence, in.Checkpoint)
	}
	return err
}

var _ schemacatalog.RangeRepository = (*Repository)(nil)
var _ schemacatalog.RangePopulationVerifier = (*Repository)(nil)

func rangeEvidence(wire []byte, checkpoint *jsonprofile.Checkpoint) (*jsonprofile.Evidence, error) {
	if e, ok := checkpoint.Match(wire); ok {
		return e, nil
	}
	return jsonprofile.DecodeEvidence(wire)
}

// PruneFieldState reclaims unpublished/superseded indexes incrementally. History
// owns its own retained copy. A current or active-build generation is never a
// candidate; per-call deletion budgets avoid a giant cascading field deletion.
func (r *Repository) PruneFieldState(ctx context.Context) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `WITH old AS (SELECT namespace,scope,cache_key FROM json_schema.range_aggregates WHERE namespace=$1 AND touched<clock_timestamp()-interval '1 day' ORDER BY touched LIMIT 64 FOR UPDATE SKIP LOCKED) DELETE FROM json_schema.range_aggregates a USING old o WHERE a.namespace=o.namespace AND a.scope=o.scope AND a.cache_key=o.cache_key`, r.namespace); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `WITH old AS (SELECT namespace,scope,cache_key FROM json_schema.range_units WHERE namespace=$1 AND touched<clock_timestamp()-interval '1 day' ORDER BY touched LIMIT 64 FOR UPDATE SKIP LOCKED) DELETE FROM json_schema.range_units u USING old o WHERE u.namespace=o.namespace AND u.scope=o.scope AND u.cache_key=o.cache_key`, r.namespace); err != nil {
		return err
	}
	var id int64
	err = tx.QueryRowContext(ctx, `SELECT g.id FROM json_schema.generations g WHERE g.namespace=$1 AND NOT EXISTS(SELECT 1 FROM json_schema.current c WHERE c.catalog_id=g.id) AND NOT EXISTS(SELECT 1 FROM json_schema.range_heads h WHERE h.build=g.id) ORDER BY g.id LIMIT 1 FOR UPDATE OF g SKIP LOCKED`, r.namespace).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.discovery_fields WHERE catalog_id=$1 AND field_id IN (SELECT field_id FROM json_schema.discovery_fields WHERE catalog_id=$1 LIMIT 32)`, id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.fields WHERE catalog_id=$1 AND field_id IN (SELECT field_id FROM json_schema.fields WHERE catalog_id=$1 LIMIT 256)`, id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.range_work WHERE id IN (SELECT id FROM json_schema.range_work WHERE build=$1 LIMIT 64)`, id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.generations g WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM json_schema.fields f WHERE f.catalog_id=g.id) AND NOT EXISTS(SELECT 1 FROM json_schema.discovery_fields d WHERE d.catalog_id=g.id) AND NOT EXISTS(SELECT 1 FROM json_schema.range_work w WHERE w.build=g.id)`, id); err != nil {
		return err
	}
	return tx.Commit()
}
