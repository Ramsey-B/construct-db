package lakerecords

import (
	"context"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func (s TableSnapshot) publishedFor(tenant, collection string) bool {
	return s.projectionArtifact != nil && validProjectionArtifact(*s.projectionArtifact, s) && s.publication.Covers(*s.projectionArtifact, tenant, collection)
}

// Reload on every execution, including restored cursors. No authority survives
// request serialization or comes from the catalog/model. Final execution-use
// enrollment independently rechecks the same owner under the reclamation lock.
func (r *QueryReader) withPublishedFieldContracts(ctx context.Context, cut QueryCut) (QueryCut, error) {
	if !r.publishedFieldContracts || r.rawBaseline {
		return cut, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out := cut
	out.tables = make(map[string]TableSnapshot, len(cut.tables))
	for name, s := range cut.tables {
		s.fieldContracts = nil
		s.publication = nil
		s.rangeDirectory = false
		s.rangeDirectoryBits = 0
		if a := s.projectionArtifact; a != nil {
			var publication, wire []byte
			var identity, ranges string
			var bits int
			scope := scopeKey(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: name})
			err := r.admission.control.QueryRowContext(ctx, `SELECT publication_binding,field_evidence,record_identity_validation,range_directory_version,range_directory_bits FROM lake_admission.projection_artifact_objects
WHERE namespace=$1 AND scope=$2 AND location=$3 AND unit_id='' AND state IN ('current','reclaim')`, r.admission.namespace, scope, a.Location).Scan(&publication, &wire, &identity, &ranges, &bits)
			if err != nil {
				return cut, errors.Join(ErrEvidence, err)
			}
			p, err := decodeProjectionPublication(publication, r.admission.namespace, scope, *a, identity)
			if err != nil {
				return cut, err
			}
			if p != nil && p.FieldsHash != "" {
				if p.Ranges != ranges || p.RangeBits != bits {
					return cut, ErrEvidence
				}
				digest, err := projectionFieldsDigest(wire, *a)
				if err != nil || digest != p.FieldsHash {
					return cut, errors.Join(ErrEvidence, err)
				}
				e, err := decodeProjectionFields(wire, a.LayoutHash, a.RowCount)
				if err != nil {
					return cut, err
				}
				s.fieldContracts, err = admitProjectionFieldContracts(*a, s.projections, e)
				if err != nil {
					return cut, err
				}
				s.publication, err = queryspec.NewPreparedPublication(*a, s.projections, cut.tenant, name)
				if err != nil {
					return cut, errors.Join(ErrEvidence, err)
				}
				// A restored cursor has no private receipt. Rebuild it from
				// this pinned publication even after the current head advances.
				if s.integerTotals == nil {
					s.integerTotals = projectionIntegerTotals(r.admission.namespace, scope, *a, e)
				}
				s.rangeDirectory = p.Ranges == projectionRangeDirectoryVersion || p.Ranges == projectionHashDirectoryVersion
				s.rangeDirectoryBits = p.RangeBits
			}
		}
		out.tables[name] = s
	}
	return out, nil
}

func admitProjectionFieldContracts(a projectionArtifact, layout []scalarProjection, e *projectionFieldEvidence) (*queryspec.PreparedFieldContracts, error) {
	if e == nil {
		return nil, nil
	}
	if err := e.validate(a.LayoutHash, a.RowCount); err != nil {
		return nil, err
	}
	var witnesses []queryspec.FieldWitness
	i := 0
	for _, p := range layout {
		fields := []QueryField{p.Field()}
		if p.Type == subtreeProjectionType {
			fields = p.Fields
		}
		for _, f := range fields {
			formats := []string{""}
			if f.Type == "string" {
				formats = append(formats, "iso-date", "rfc3339-date-time")
			}
			for _, format := range formats {
				f.Format = format
				if i >= len(e.Fields) {
					return nil, ErrEvidence
				}
				count := e.Fields[i]
				i++
				if !queryspec.SameProjectionField(f, count.Field) || f.Format != count.Field.Format {
					return nil, ErrEvidence
				}
				if count.Unknown == 0 && count.Invalid == 0 {
					witnesses = append(witnesses, queryspec.FieldWitness{Projection: p.Alias, Field: f, KeyInputs: count.KeyInputs})
				}
			}
		}
	}
	if i != len(e.Fields) {
		return nil, ErrEvidence
	}
	contracts, err := queryspec.NewPreparedFieldContracts(a, layout, witnesses)
	if err != nil {
		return nil, errors.Join(ErrEvidence, err)
	}
	return contracts, nil
}
