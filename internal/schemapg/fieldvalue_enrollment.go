package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// LoadFieldValueEnrollment returns the complete schema header plus only fields
// that have private discovery signatures. It is an internal derivation port:
// private hashes never enter public schema/model context, and wide schemas do
// not need the legacy whole-profile API.
func (r *Repository) LoadFieldValueEnrollment(ctx context.Context, expected jsonprofile.Source) (jsonprofile.Summary, []jsonprofile.DiscoverySignature, error) {
	if expected.Collection.Validate() != nil || expected.Slice == "" || expected.Snapshot == "" {
		return jsonprofile.Summary{}, nil, schemacatalog.ErrNotReady
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	defer tx.Rollback()
	generation, catalogID, err := r.readHeader(ctx, tx, expected.Collection)
	if err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	var discoveryVersion int
	if err = tx.QueryRowContext(ctx, `SELECT discovery_version FROM json_schema.current WHERE catalog_id=$1`, catalogID).Scan(&discoveryVersion); err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	profile := generation.Profile
	if discoveryVersion != jsonprofile.DiscoveryVersion || profile.Source != expected || profile.Version != jsonprofile.Version ||
		!profile.Complete || profile.Range != nil || profile.RecordsSeen != profile.RecordsProfiled {
		return jsonprofile.Summary{}, nil, schemacatalog.ErrNotReady
	}
	rows, err := tx.QueryContext(ctx, `SELECT f.field,d.signature
FROM json_schema.discovery_fields d
JOIN json_schema.fields f ON f.catalog_id=d.catalog_id AND f.field_id=d.field_id
WHERE d.catalog_id=$1 ORDER BY d.field_id`, catalogID)
	if err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	seen := map[string]bool{}
	var signatures []jsonprofile.DiscoverySignature
	for rows.Next() {
		var fieldWire, signatureWire []byte
		var field jsonprofile.Field
		var signature jsonprofile.DiscoverySignature
		if err = rows.Scan(&fieldWire, &signatureWire); err != nil {
			rows.Close()
			return jsonprofile.Summary{}, nil, err
		}
		if json.Unmarshal(fieldWire, &field) != nil || json.Unmarshal(signatureWire, &signature) != nil ||
			!signature.Valid() || signature.FieldID != field.ID || seen[field.ID] {
			rows.Close()
			return jsonprofile.Summary{}, nil, schemacatalog.ErrNotReady
		}
		seen[field.ID] = true
		profile.Fields = append(profile.Fields, field)
		signatures = append(signatures, signature)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	if err = tx.Commit(); err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	return profile, signatures, nil
}
