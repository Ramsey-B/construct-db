package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const unitsDDL = `;CREATE TABLE IF NOT EXISTS json_schema.units (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, unit TEXT NOT NULL CHECK(unit ~ '^[0-9a-f]{64}$'),
 revision BIGINT NOT NULL CHECK(revision>0), source BYTEA NOT NULL CHECK(octet_length(source)<=32768),
 cursor TEXT NOT NULL CHECK(octet_length(cursor)<=4096), evidence BYTEA NOT NULL CHECK(octet_length(evidence)<=8388608),
 done BOOLEAN NOT NULL, PRIMARY KEY(namespace,scope,unit))`

func (r *Repository) LoadUnit(ctx context.Context, c jsonprofile.Collection, id string) (schemacatalog.UnitCheckpoint, error) {
	out := schemacatalog.UnitCheckpoint{ID: id}
	if c.Validate() != nil || len(id) != 64 {
		return out, schemacatalog.ErrNotReady
	}
	var wire []byte
	e := r.db.QueryRowContext(ctx, `SELECT revision,source,cursor,evidence,done FROM json_schema.units WHERE namespace=$1 AND scope=$2 AND unit=$3`, r.namespace, checkpointScope(c), id).Scan(&out.Revision, &wire, &out.Cursor, &out.Evidence, &out.Done)
	if errors.Is(e, sql.ErrNoRows) {
		return out, schemacatalog.ErrNotFound
	}
	if e != nil {
		return out, e
	}
	if json.Unmarshal(wire, &out.Source) != nil || out.Source.Collection != c {
		return schemacatalog.UnitCheckpoint{}, schemacatalog.ErrNotReady
	}
	return out, nil
}
func (r *Repository) SaveUnit(ctx context.Context, expected int64, in schemacatalog.UnitCheckpoint) (schemacatalog.UnitCheckpoint, error) {
	if expected < 0 || len(in.ID) != 64 || len(in.Cursor) > 4096 || in.Source.Slice != schemacatalog.UnitEvidenceSlice {
		return schemacatalog.UnitCheckpoint{}, schemacatalog.ErrNotReady
	}
	evidence, e := jsonprofile.DecodeEvidence(in.Evidence)
	if e != nil || !evidence.IsLeaf() || evidence.Partition() != "" || evidence.Summary().Source != in.Source {
		return schemacatalog.UnitCheckpoint{}, schemacatalog.ErrNotReady
	}
	wire, e := json.Marshal(in.Source)
	if e != nil {
		return schemacatalog.UnitCheckpoint{}, e
	}
	var row *sql.Row
	if expected == 0 {
		row = r.db.QueryRowContext(ctx, `INSERT INTO json_schema.units(namespace,scope,unit,revision,source,cursor,evidence,done) VALUES($1,$2,$3,1,$4,$5,$6,$7) ON CONFLICT DO NOTHING RETURNING revision`, r.namespace, checkpointScope(in.Source.Collection), in.ID, wire, in.Cursor, in.Evidence, in.Done)
	} else {
		row = r.db.QueryRowContext(ctx, `UPDATE json_schema.units SET revision=revision+1,source=$5,cursor=$6,evidence=$7,done=$8 WHERE namespace=$1 AND scope=$2 AND unit=$3 AND revision=$4 RETURNING revision`, r.namespace, checkpointScope(in.Source.Collection), in.ID, expected, wire, in.Cursor, in.Evidence, in.Done)
	}
	if e = row.Scan(&in.Revision); errors.Is(e, sql.ErrNoRows) {
		return schemacatalog.UnitCheckpoint{}, schemacatalog.ErrConflict
	}
	return in, e
}
func (r *Repository) PruneUnits(ctx context.Context, g schemacatalog.Generation, ids []string) error {
	if len(ids) > schemacatalog.MaxSourceUnits || g.Revision < 1 {
		return schemacatalog.ErrNotReady
	}
	tx, e := r.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	c := g.Profile.Source.Collection
	var revision int64
	if e = tx.QueryRowContext(ctx, `SELECT revision FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3 FOR UPDATE`, r.namespace, c.TenantID, c.CollectionID).Scan(&revision); e != nil {
		return e
	}
	if revision != g.Revision {
		return schemacatalog.ErrConflict
	}
	wire, _ := json.Marshal(ids)
	if _, e = tx.ExecContext(ctx, `DELETE FROM json_schema.units WHERE namespace=$1 AND scope=$2 AND unit NOT IN (SELECT jsonb_array_elements_text($3::jsonb))`, r.namespace, checkpointScope(c), string(wire)); e != nil {
		return e
	}
	return tx.Commit()
}

var _ schemacatalog.Units = (*Repository)(nil)
