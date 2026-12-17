package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const schemaInventoryDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.schema_inventories (
 id BIGSERIAL PRIMARY KEY, namespace TEXT NOT NULL, scope TEXT NOT NULL,
 identity TEXT NOT NULL, revision BIGINT NOT NULL DEFAULT 1,
 state BYTEA NOT NULL CHECK(octet_length(state)<=65536), checksum TEXT NOT NULL,
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE INDEX IF NOT EXISTS schema_inventory_scope ON lake_admission.schema_inventories(namespace,scope,id);
CREATE TABLE IF NOT EXISTS lake_admission.schema_inventory_heads (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, build BIGINT NOT NULL REFERENCES lake_admission.schema_inventories(id),
 PRIMARY KEY(namespace,scope)
);
CREATE INDEX IF NOT EXISTS schema_inventory_head_build ON lake_admission.schema_inventory_heads(build);
CREATE TABLE IF NOT EXISTS lake_admission.schema_inventory_rows (
 build BIGINT NOT NULL REFERENCES lake_admission.schema_inventories(id),
 kind TEXT NOT NULL, key TEXT NOT NULL CHECK(length(key)=64), parent TEXT NOT NULL DEFAULT '',
 ordinal BIGINT NOT NULL DEFAULT 0, prefix TEXT NOT NULL DEFAULT '',
 value BYTEA NOT NULL CHECK(octet_length(value)<=65536), checksum TEXT NOT NULL,
 PRIMARY KEY(build,kind,key)
);
CREATE INDEX IF NOT EXISTS schema_inventory_parent ON lake_admission.schema_inventory_rows(build,kind,parent,key);
CREATE UNIQUE INDEX IF NOT EXISTS schema_inventory_ordinal ON lake_admission.schema_inventory_rows(build,ordinal) WHERE kind='unit';
`

type nativeInventoryState struct {
	Phase                    string
	List                     string
	Allowed                  map[int]int
	After, EntryAfter        string
	SeenRows                 int64
	Count                    int
	Prefix, LastID           string
	UnitHash                 string
	UnitStart                int64 `json:",omitempty"`
	SchemaRanges             bool  `json:",omitempty"`
	Manifests, ManifestsDone int64
	Files, FilesDone         int64
	Deletes, DeletesDone     int64
	Links, LinksDone         int64
}
type nativeInventoryBuild struct {
	ID, Revision int64
	Identity     string
	State        nativeInventoryState
}
type nativeInventoryRow struct {
	Kind, Key, Parent string
	Ordinal           int
	Prefix            string
	Value             []byte
}

func (r nativeInventoryRow) checksum(build int64) string {
	wire, _ := json.Marshal([]any{build, r.Kind, r.Key, r.Parent, r.Ordinal, r.Prefix, r.Value})
	return hashString(string(wire))
}
func inventoryStateChecksum(b nativeInventoryBuild, value []byte) string {
	return hashString(fmt.Sprint(b.ID) + ":" + b.Identity + ":" + fmt.Sprint(b.Revision) + ":" + string(value))
}
func inventoryRow(kind, key, parent string, value any) (nativeInventoryRow, error) {
	b, err := json.Marshal(value)
	if err != nil {
		return nativeInventoryRow{}, err
	}
	if len(b) > 64<<10 {
		return nativeInventoryRow{}, ErrQueryBudget
	}
	return nativeInventoryRow{Kind: kind, Key: key, Parent: parent, Value: b}, nil
}

func (s *schemaSnapshot) inventoryLock(ctx context.Context, tx *sql.Tx) error {
	var scope string
	a := s.reader.admission
	if err := tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(s.collection)).Scan(&scope); err != nil {
		return err
	}
	if s.cut.refresh != nil {
		w := *s.cut.refresh
		var token string
		err := tx.QueryRowContext(ctx, `SELECT job_pin FROM lake_admission.schema_work
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_version=$4 AND lease_until>clock_timestamp() FOR SHARE`,
			a.namespace, scope, w.Attempt, w.Version).Scan(&token)
		if err != nil || token != s.cut.pin {
			return errors.Join(schemacatalog.ErrConflict, err)
		}
	}
	return nil
}

func (s *schemaSnapshot) beginInventory(ctx context.Context, limits jsonprofile.Limits) (nativeInventoryBuild, error) {
	a := s.reader.admission
	// Inventory checkpoints name physical files. Content-equivalent rewrites
	// share schema meaning but MUST NOT share file inventories or read pins.
	physical := s.cut.tables[s.collection.CollectionID]
	physical.SchemaSnapshotID = 0
	version := "native-paged-inventory-v3"
	ranges := s.inventoryOwner != fieldValueInventoryOwner
	if ranges {
		version = "native-paged-inventory-row-ranges-v1"
	}
	wire, _ := json.Marshal([]any{version, schemaSnapshotIdentity(s.collection, physical), limits})
	identity := hashString(string(wire))
	// A matching immutable checkpoint is a read, not a control mutation. The
	// save CAS still checks head/revision after bucket work, and completed roots
	// remain bound to this protected source. Concurrent replacement was already
	// possible immediately after the old read transaction committed.
	read := func(db interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}) (nativeInventoryBuild, bool, error) {
		var b nativeInventoryBuild
		var state []byte
		var sum string
		err := db.QueryRowContext(ctx, `SELECT b.id,b.identity,b.revision,b.state,b.checksum FROM lake_admission.schema_inventory_heads h JOIN lake_admission.schema_inventories b ON b.id=h.build WHERE h.namespace=$1 AND h.scope=$2`, a.namespace, s.inventoryHeadScope()).Scan(&b.ID, &b.Identity, &b.Revision, &state, &sum)
		if errors.Is(err, sql.ErrNoRows) {
			return b, false, nil
		}
		valid := err == nil && b.Identity == identity && sum == inventoryStateChecksum(b, state) && json.Unmarshal(state, &b.State) == nil
		return b, valid, err
	}
	if b, valid, err := read(a.control); err != nil || valid {
		return b, err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return nativeInventoryBuild{}, err
	}
	defer tx.Rollback()
	if err = s.inventoryLock(ctx, tx); err != nil {
		return nativeInventoryBuild{}, err
	}
	b, valid, err := read(tx)
	if err != nil {
		return b, err
	}
	if valid {
		return b, tx.Commit()
	}
	// Damaged progress is disposable; replace the head and rebuild from the
	// protected bucket source. Old rows remain for bounded orphan cleanup.
	b = nativeInventoryBuild{Identity: identity, Revision: 1, State: nativeInventoryState{Phase: "metadata", Prefix: schemacatalog.InitialUnitPrefix(), SchemaRanges: ranges}}
	state, _ := json.Marshal(b.State)
	err = tx.QueryRowContext(ctx, `INSERT INTO lake_admission.schema_inventories(namespace,scope,identity,state,checksum) VALUES($1,$2,$3,$4,'') RETURNING id`, a.namespace, scopeKey(s.collection), identity, state).Scan(&b.ID)
	if err != nil {
		return b, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.schema_inventories SET checksum=$2 WHERE id=$1`, b.ID, inventoryStateChecksum(b, state)); err != nil {
		return b, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.schema_inventory_heads(namespace,scope,build) VALUES($1,$2,$3) ON CONFLICT(namespace,scope) DO UPDATE SET build=excluded.build`, a.namespace, s.inventoryHeadScope(), b.ID)
	if err != nil {
		return b, err
	}
	return b, tx.Commit()
}

func (s *schemaSnapshot) saveInventory(ctx context.Context, previous nativeInventoryBuild, state nativeInventoryState, puts []nativeInventoryRow) (nativeInventoryBuild, error) {
	b := previous
	b.State = state
	b.Revision++
	if len(puts) > schemaMetadataPageEntries {
		return b, ErrQueryBudget
	}
	wire, err := json.Marshal(state)
	if err != nil || len(wire) > 64<<10 {
		return b, ErrEvidence
	}
	a := s.reader.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return b, err
	}
	defer tx.Rollback()
	if err = s.inventoryLock(ctx, tx); err != nil {
		return b, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.schema_inventories b SET revision=$4,state=$5,checksum=$6 WHERE b.id=$1 AND b.identity=$2 AND b.revision=$3 AND EXISTS(SELECT 1 FROM lake_admission.schema_inventory_heads h WHERE h.namespace=$7 AND h.scope=$8 AND h.build=b.id)`, b.ID, b.Identity, previous.Revision, b.Revision, wire, inventoryStateChecksum(b, wire), a.namespace, s.inventoryHeadScope())
	if err != nil {
		return b, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return b, err
	}
	if n != 1 {
		return b, schemacatalog.ErrConflict
	}
	for _, r := range puts {
		if len(r.Value) > 64<<10 || len(r.Key) != 64 {
			return b, ErrEvidence
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.schema_inventory_rows(build,kind,key,parent,ordinal,prefix,value,checksum) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, b.ID, r.Kind, r.Key, r.Parent, r.Ordinal, r.Prefix, r.Value, r.checksum(b.ID))
		if err != nil {
			return b, err
		}
	}
	return b, tx.Commit()
}

func (s *schemaSnapshot) inventoryRows(ctx context.Context, b nativeInventoryBuild, kind, after, parent string, limit int) ([]nativeInventoryRow, error) {
	if limit < 1 || limit > schemaMetadataPageEntries {
		return nil, ErrQueryBudget
	}
	q := `SELECT key,parent,ordinal,prefix,value,checksum FROM lake_admission.schema_inventory_rows WHERE build=$1 AND kind=$2 AND key>$3`
	args := []any{b.ID, kind, after}
	if parent != "" {
		q += ` AND parent=$4`
		args = append(args, parent)
	}
	q += fmt.Sprintf(" ORDER BY key LIMIT $%d", len(args)+1)
	args = append(args, limit)
	rows, err := s.reader.admission.control.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []nativeInventoryRow
	for rows.Next() {
		r := nativeInventoryRow{Kind: kind}
		var sum string
		if err = rows.Scan(&r.Key, &r.Parent, &r.Ordinal, &r.Prefix, &r.Value, &sum); err != nil {
			return nil, err
		}
		if r.checksum(b.ID) != sum {
			rows.Close()
			return nil, errors.Join(ErrEvidence, s.invalidateInventory(ctx, b))
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *schemaSnapshot) inventoryValue(ctx context.Context, b nativeInventoryBuild, kind, key string, out any) error {
	r := nativeInventoryRow{Kind: kind, Key: key}
	var sum string
	err := s.reader.admission.control.QueryRowContext(ctx, `SELECT parent,ordinal,prefix,value,checksum FROM lake_admission.schema_inventory_rows WHERE build=$1 AND kind=$2 AND key=$3`, b.ID, kind, key).Scan(&r.Parent, &r.Ordinal, &r.Prefix, &r.Value, &sum)
	if err != nil {
		if kind == "unit" && errors.Is(err, sql.ErrNoRows) {
			return errors.Join(ErrEvidence, s.invalidateInventory(ctx, b))
		}
		return err
	}
	if r.checksum(b.ID) != sum || json.Unmarshal(r.Value, out) != nil {
		return errors.Join(ErrEvidence, s.invalidateInventory(ctx, b))
	}
	return nil
}

func (s *schemaSnapshot) invalidateInventory(ctx context.Context, b nativeInventoryBuild) error {
	a := s.reader.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.inventoryLock(ctx, tx); err != nil {
		return err
	}
	// Only detach this damaged build, never a newer concurrently selected head.
	_, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.schema_inventory_heads WHERE namespace=$1 AND scope=$2 AND build=$3`, a.namespace, s.inventoryHeadScope(), b.ID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// Disposable obsolete metadata is reclaimed incrementally, never by an unbounded
// cascade. Deleting an old reader's inventory produces a retry, not partial truth.
func (s *schemaSnapshot) pruneInventory(ctx context.Context) error {
	a := s.reader.admission
	// No-op cleanup must not take the write-admission collection lock. A new
	// orphan appearing after this observation is picked up by the next audit.
	var pending bool
	err := a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.schema_inventories b WHERE b.namespace=$1 AND b.scope=$2 AND NOT EXISTS(SELECT 1 FROM lake_admission.schema_inventory_heads h WHERE h.build=b.id))`, a.namespace, scopeKey(s.collection)).Scan(&pending)
	if err != nil || !pending {
		return err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.inventoryLock(ctx, tx); err != nil {
		return err
	}
	var id int64
	err = tx.QueryRowContext(ctx, `SELECT b.id FROM lake_admission.schema_inventories b WHERE b.namespace=$1 AND b.scope=$2 AND NOT EXISTS(SELECT 1 FROM lake_admission.schema_inventory_heads h WHERE h.build=b.id) ORDER BY b.id LIMIT 1`, a.namespace, scopeKey(s.collection)).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.schema_inventory_rows WHERE (build,kind,key) IN (SELECT build,kind,key FROM lake_admission.schema_inventory_rows WHERE build=$1 ORDER BY kind,key LIMIT 128)`, id)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.schema_inventories b WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM lake_admission.schema_inventory_rows r WHERE r.build=b.id)`, id)
	if err != nil {
		return err
	}
	return tx.Commit()
}
