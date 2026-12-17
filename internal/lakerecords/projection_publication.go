package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const projectionPublicationVersion = "validated-file-set-v1"

// Publication evidence is server-owned and bound to one exact descriptor. It
// establishes staged validation, file coverage and record uniqueness, NOT query
// field compatibility or read-only bucket isolation. It must not independently
// authorize removal of foreground guards. It is never accepted from a model,
// request, cursor, native table property or HEAD response.
type projectionPublication struct {
	Version    string             `json:"version"`
	Namespace  string             `json:"namespace"`
	Scope      string             `json:"scope"`
	Artifact   projectionArtifact `json:"artifact"`
	Units      string             `json:"units"`
	Identities string             `json:"identities"`
	FieldsHash string             `json:"fields_hash,omitempty"`
	Ranges     string             `json:"ranges,omitempty"`
	RangeBits  int                `json:"range_bits,omitempty"`
}

func projectionIdentityProven(version string) bool {
	return version == projectionDisjointIdentityVersion || version == projectionHashIdentityVersion || version == mutationIdentityVersion
}

// Called only after exact file-set and identity validation, inside the same
// work-fenced transaction that publishes the descriptor. Unknown lineage and
// single-file compatibility output remain guarded and receive no binding.
func (a *Admission) sealProjectionPublication(ctx context.Context, tx *sql.Tx, scope string, root projectionArtifact) error {
	var identity, ranges string
	var bits int
	var fieldsWire []byte
	if err := tx.QueryRowContext(ctx, `SELECT record_identity_validation,field_evidence,range_directory_version,range_directory_bits FROM lake_admission.projection_artifact_objects
WHERE namespace=$1 AND scope=$2 AND location=$3 AND state='current' AND unit_id=''`, a.namespace, scope, root.Location).Scan(&identity, &fieldsWire, &ranges, &bits); err != nil {
		return errors.Join(ErrEvidence, err)
	}
	var wire any
	if root.FileCount > 0 && projectionIdentityProven(identity) {
		digest, err := projectionFieldsDigest(fieldsWire, root)
		if err != nil {
			return err
		}
		b, err := json.Marshal(projectionPublication{projectionPublicationVersion, a.namespace, scope, root, projectionUnitValidationVersion, identity, digest, ranges, bits})
		if err != nil {
			return err
		}
		if digest != "" {
			if err = a.sealIntegerTotals(ctx, tx, scope, root, fieldsWire); err != nil {
				return err
			}
		}
		wire = string(b)
	}
	_, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET publication_binding=$4::jsonb
WHERE namespace=$1 AND scope=$2 AND location=$3`, a.namespace, scope, root.Location, wire)
	return err
}

// Missing evidence is a legacy/unknown publication, never a retroactive proof.
// Present but inconsistent evidence fails closed rather than downgrading to a
// weaker path. New code must explicitly recognize any future validator version.
func decodeProjectionPublication(wire []byte, namespace, scope string, root projectionArtifact, identity string) (*projectionPublication, error) {
	if len(wire) == 0 {
		return nil, nil
	}
	var p projectionPublication
	if len(wire) > 32<<10 || json.Unmarshal(wire, &p) != nil || p.Version != projectionPublicationVersion ||
		p.Namespace != namespace || p.Scope != scope || p.Artifact != root ||
		root.FileCount <= 0 || p.Units != projectionUnitValidationVersion ||
		p.Identities != identity || !projectionIdentityProven(identity) ||
		!validProjectionDirectory(p.Ranges, p.RangeBits, identity) {
		return nil, ErrEvidence
	}
	return &p, nil
}

// The caller holds the scope lock shared with reclamation. Read the exact root,
// not the latest publication, so retained cursors work across replacement. One
// indexed row per selected collection; no file walk or bucket/payload read.
func (a *Admission) checkProjectionPublication(ctx context.Context, tx *sql.Tx, scope string, snapshot TableSnapshot) error {
	root := snapshot.projectionArtifact
	if root == nil {
		return nil
	}
	if !validProjectionArtifact(*root, snapshot) {
		return ErrEvidence
	}
	var wire []byte
	var fields []byte
	var identity, ranges string
	var bits int
	var ownerValid bool
	err := tx.QueryRowContext(ctx, `SELECT publication_binding,record_identity_validation,field_evidence,range_directory_version,range_directory_bits,
(scope=$3 AND version=$4 AND table_uuid=$5 AND snapshot_id=$6 AND layout_hash=$7 AND unit_id='' AND state IN ('current','reclaim'))
FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`,
		a.namespace, root.Location, scope, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash).Scan(&wire, &identity, &fields, &ranges, &bits, &ownerValid)
	if err != nil || !ownerValid {
		return errors.Join(ErrEvidence, err)
	}
	p, err := decodeProjectionPublication(wire, a.namespace, scope, *root, identity)
	if err != nil || p == nil {
		return err
	}
	if p.Ranges != ranges || p.RangeBits != bits {
		return ErrEvidence
	}
	digest, err := projectionFieldsDigest(fields, *root)
	if err != nil || digest != p.FieldsHash {
		return errors.Join(ErrEvidence, err)
	}
	return nil
}

// Canonical encoding survives PostgreSQL JSONB key ordering and binds the exact
// field counts to the already source/snapshot/file-set-bound publication.
func projectionFieldsDigest(wire []byte, root projectionArtifact) (string, error) {
	e, err := decodeProjectionFields(wire, root.LayoutHash, root.RowCount)
	if err != nil || e == nil {
		return "", err
	}
	b, err := json.Marshal(e)
	if err != nil {
		return "", err
	}
	return hashString(string(b)), nil
}
