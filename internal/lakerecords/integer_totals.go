package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"slices"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Only fields with one exact signed integer per live parent qualify. The
// current proof and the in-flight journal each hold at most one layout.
type integerTotal struct {
	Path []string
	Sum  string
}
type integerTotals struct {
	Namespace, Scope, UUID string
	Snapshot, Batch, Live  int64
	Fields                 []integerTotal
}

func validIntegerTotal(s string, rows int64) bool {
	if len(s) > 40 || rows < 0 {
		return false
	}
	n, ok := new(big.Int).SetString(s, 10)
	return ok && n.String() == s && n.Cmp(new(big.Int).Mul(big.NewInt(rows), big.NewInt(math.MinInt64))) >= 0 && n.Cmp(new(big.Int).Mul(big.NewInt(rows), big.NewInt(math.MaxInt64))) <= 0
}

func (t integerTotals) encode() []byte {
	if len(t.Fields) == 0 {
		return nil
	}
	wire, _ := json.Marshal(t)
	return append([]byte(hashString(string(wire))), wire...)
}

func decodeIntegerTotals(wire []byte, namespace, scope, uuid string, snapshot, batch, live int64) *integerTotals {
	var t integerTotals
	if len(wire) <= 64 || len(wire) > 2<<20 || hashString(string(wire[64:])) != string(wire[:64]) ||
		json.Unmarshal(wire[64:], &t) != nil || t.Namespace != namespace || t.Scope != scope || t.UUID != uuid || t.Snapshot != snapshot ||
		t.Batch != batch || t.Live != live || snapshot <= 0 || live < 0 || len(t.Fields) == 0 || len(t.Fields) > queryspec.MaxInlineProjections {
		return nil
	}
	for i, f := range t.Fields {
		if !validIntegerTotal(f.Sum, live) {
			return nil
		}
		for _, prior := range t.Fields[:i] {
			if slices.Equal(f.Path, prior.Path) {
				return nil
			}
		}
	}
	return &t
}

// Caller has verified the field digest and its complete publication binding.
func projectionIntegerTotals(namespace, scope string, root projectionArtifact, e *projectionFieldEvidence) *integerTotals {
	if e == nil {
		return nil
	}
	t := integerTotals{Namespace: namespace, Scope: scope, UUID: root.TableUUID, Snapshot: root.SnapshotID, Live: e.Live}
	for _, f := range e.Fields {
		if f.ExactSum != "" {
			t.Fields = append(t.Fields, integerTotal{f.Field.Path, f.ExactSum})
		}
	}
	if len(t.Fields) == 0 {
		return nil
	}
	return &t
}

// Seed only from a complete publication, under its existing transaction.
// A late publication for an older cut cannot replace a newer receipt.
func (a *Admission) sealIntegerTotals(ctx context.Context, tx *sql.Tx, scope string, root projectionArtifact, wire []byte) error {
	e, err := decodeProjectionFields(wire, root.LayoutHash, root.RowCount)
	if err != nil || e == nil {
		return err
	}
	t := projectionIntegerTotals(a.namespace, scope, root, e)
	if t == nil {
		return nil
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.record_identity_sources SET integer_totals=$7
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$4 AND version=$5 AND live_rows=$6`,
		a.namespace, scope, root.TableUUID, root.SnapshotID, mutationIdentityVersion, e.Live, t.encode())
	return err
}

// The identity row can predate totals, or have had no population when
// preparation published. Recover only from the current, complete descriptor
// for the exact parent under the writer's collection lock. No bucket reads.
func (a *Admission) publishedParentTotals(ctx context.Context, tx *sql.Tx, scope string, base mutationIdentityBase) (*integerTotals, error) {
	var root projectionArtifact
	var binding, wire []byte
	var identity string
	err := tx.QueryRowContext(ctx, `SELECT p.version,p.table_uuid,p.snapshot_id,p.location,p.layout_hash,p.row_count,p.file_count,p.files_hash,
 o.publication_binding,o.field_evidence,o.record_identity_validation
 FROM lake_admission.projection_artifacts p JOIN lake_admission.projection_artifact_objects o
 ON o.namespace=p.namespace AND o.scope=p.scope AND o.location=p.location AND o.version=p.version
 AND o.layout_hash=p.layout_hash AND o.table_uuid=p.table_uuid AND o.snapshot_id=p.snapshot_id
 WHERE p.namespace=$1 AND p.scope=$2 AND p.table_uuid=$3 AND p.snapshot_id=$4
 AND o.unit_id='' AND o.state='current' AND o.publication_binding IS NOT NULL`,
		a.namespace, scope, base.UUID, base.Snapshot).Scan(&root.Version, &root.TableUUID, &root.SnapshotID, &root.Location, &root.LayoutHash, &root.RowCount, &root.FileCount, &root.FilesHash, &binding, &wire, &identity)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	publication, err := decodeProjectionPublication(binding, a.namespace, scope, root, identity)
	if err != nil || publication == nil || publication.FieldsHash == "" {
		return nil, nil
	}
	digest, err := projectionFieldsDigest(wire, root)
	if err != nil || digest != publication.FieldsHash {
		return nil, nil
	}
	e, err := decodeProjectionFields(wire, root.LayoutHash, root.RowCount)
	if err != nil || e == nil || e.Live != base.LiveRows.Int64 {
		return nil, nil
	}
	t := projectionIntegerTotals(a.namespace, scope, root, e)
	if t == nil {
		return nil, nil
	}
	return decodeIntegerTotals(t.encode(), a.namespace, scope, base.UUID, base.Snapshot, 0, base.LiveRows.Int64), nil
}

// Compute from the same validated pre-MERGE heads as the population delta.
// Missing, ambiguous, external or oversized images drop the affected proof.
func (t integerTotals) advance(ctx context.Context, batch, live int64, heads map[string]Record, changes []Mutation) []byte {
	var fields []integerTotal
	if len(changes) == 0 {
		return nil
	}
nextField:
	for _, f := range t.Fields {
		p := scalarProjection{Path: f.Path, Type: "integer"}
		sum, ok := new(big.Int).SetString(f.Sum, 10)
		if !ok {
			return nil
		}
		for _, m := range changes {
			old, found := heads[m.Key.RecordID]
			if (!found && m.ExpectedRevision != 0) || (found && (old.Revision != m.ExpectedRevision || old.Key != m.Key)) {
				publicationPhase(ctx, "totals.head_mismatch", len(changes))()
				return nil
			}
			if found && !old.Deleted {
				state, v := projectScalar(old.Raw, p, old.Profile)
				if state != 4 {
					publicationPhase(ctx, "totals.preimage_ineligible", len(changes))()
					continue nextField
				}
				sum.Sub(sum, big.NewInt(v.(int64)))
			}
			if !m.Delete {
				if m.external != nil {
					continue nextField
				}
				// The original bytes are parsed directly. The result is only promoted
				// after the normal parser and post-commit verifier have accepted the write.
				state, v := projectScalar(m.Raw, p, jsonprofile.Summary{Complete: true})
				if state != 4 {
					publicationPhase(ctx, "totals.replacement_ineligible", len(changes))()
					continue nextField
				}
				sum.Add(sum, big.NewInt(v.(int64)))
			}
		}
		fields = append(fields, integerTotal{f.Path, sum.String()})
	}
	t.Fields, t.Batch, t.Live = fields, batch, live
	return t.encode()
}

func (a *Admission) pendingIntegerTotals(ctx context.Context, tx *sql.Tx, w admissionWork, base mutationIdentityBase, after int64) ([]byte, error) {
	var wire []byte
	var live sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT result_live_rows,result_integer_totals FROM lake_admission.record_identity_writes
WHERE namespace=$1 AND scope=$2 AND batch=$3 AND table_uuid=$4 AND snapshot_id=$5`, a.namespace, w.scope, w.batch, base.UUID, base.Snapshot).Scan(&live, &wire)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil || !live.Valid {
		return nil, err
	}
	t := decodeIntegerTotals(wire, a.namespace, w.scope, base.UUID, base.Snapshot, w.batch, live.Int64)
	if t == nil {
		publicationPhase(ctx, "totals.no_journal", len(w.mutations))()
		return nil, nil
	}
	publicationPhase(ctx, "totals.promote", len(w.mutations))()
	t.Batch, t.Snapshot = 0, after
	return t.encode(), nil
}

func (s TableSnapshot) exactIntegerSum(tenant, collection string, f QueryField) (querySQL, bool) {
	t := s.integerTotals
	if t == nil || (!s.rawIdentityVerified && !s.publishedFor(tenant, collection)) || t.Batch != 0 || t.UUID != s.TableUUID || t.Snapshot != s.SnapshotID ||
		t.Scope != scopeKey(jsonprofile.Collection{TenantID: tenant, CollectionID: collection}) || f.Type != "integer" ||
		f.Array != nil || len(f.Nested) != 0 || f.Format != "" || s.selection != nil || s.selectionIDs != nil {
		return querySQL{}, false
	}
	for _, field := range t.Fields {
		if slices.Equal(field.Path, f.Path) {
			var total any
			if t.Live != 0 {
				total = field.Sum
			}
			return querySQL{strategy: "pinned_integer_total", text: "SELECT 0::BIGINT,$1::BIGINT,0::HUGEINT,$2::VARCHAR,0::BIGINT,NULL::VARCHAR,NULL::BLOB,0::BIGINT", args: []any{t.Live, total}}, true
		}
	}
	return querySQL{}, false
}
