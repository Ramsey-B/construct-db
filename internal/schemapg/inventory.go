package schemapg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const inventoryDDL = `;CREATE TABLE IF NOT EXISTS json_schema.inventories (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, revision BIGINT NOT NULL CHECK(revision>0),
 state BYTEA NOT NULL CHECK(octet_length(state)<=65536), checksum TEXT NOT NULL,
 PRIMARY KEY(namespace,scope)
)`

func inventoryChecksum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (r *Repository) LoadInventory(ctx context.Context, c jsonprofile.Collection) (schemacatalog.InventoryCheckpoint, error) {
	var out schemacatalog.InventoryCheckpoint
	if c.Validate() != nil {
		return out, schemacatalog.ErrNotReady
	}
	var wire []byte
	var checksum string
	var revision int64
	err := r.db.QueryRowContext(ctx, `SELECT revision,state,checksum FROM json_schema.inventories WHERE namespace=$1 AND scope=$2`, r.namespace, checkpointScope(c)).Scan(&revision, &wire, &checksum)
	if errors.Is(err, sql.ErrNoRows) {
		return out, schemacatalog.ErrNotFound
	}
	if err != nil {
		return out, err
	}
	if len(wire) > 65536 || inventoryChecksum(wire) != checksum || json.Unmarshal(wire, &out) != nil || out.Source.Collection != c {
		return schemacatalog.InventoryCheckpoint{}, schemacatalog.ErrNotReady
	}
	// Preserve the revision of an older algorithm so the service can replace it
	// with CAS. Never attempt to interpret its private hash state as this version.
	if out.Algorithm == schemacatalog.InventoryAlgorithm && out.Validate() != nil {
		return schemacatalog.InventoryCheckpoint{}, schemacatalog.ErrNotReady
	}
	out.Revision = revision
	return out, nil
}

func (r *Repository) SaveInventory(ctx context.Context, expected int64, in schemacatalog.InventoryCheckpoint) (schemacatalog.InventoryCheckpoint, error) {
	if expected < 0 || in.Validate() != nil {
		return schemacatalog.InventoryCheckpoint{}, schemacatalog.ErrNotReady
	}
	in.Revision = 0 // the CAS column, not caller-provided serialized state, owns revision
	wire, err := json.Marshal(in)
	if err != nil || len(wire) > 65536 {
		return schemacatalog.InventoryCheckpoint{}, schemacatalog.ErrNotReady
	}
	var row *sql.Row
	if expected == 0 {
		row = r.db.QueryRowContext(ctx, `INSERT INTO json_schema.inventories(namespace,scope,revision,state,checksum) VALUES($1,$2,1,$3,$4) ON CONFLICT DO NOTHING RETURNING revision`, r.namespace, checkpointScope(in.Source.Collection), wire, inventoryChecksum(wire))
	} else {
		row = r.db.QueryRowContext(ctx, `UPDATE json_schema.inventories SET revision=revision+1,state=$4,checksum=$5 WHERE namespace=$1 AND scope=$2 AND revision=$3 RETURNING revision`, r.namespace, checkpointScope(in.Source.Collection), expected, wire, inventoryChecksum(wire))
	}
	if err = row.Scan(&in.Revision); errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.InventoryCheckpoint{}, schemacatalog.ErrConflict
	}
	if err != nil {
		return schemacatalog.InventoryCheckpoint{}, err
	}
	return in, nil
}

var _ schemacatalog.Inventories = (*Repository)(nil)
