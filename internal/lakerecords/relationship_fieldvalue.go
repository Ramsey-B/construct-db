package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// fieldValuePostingComplete proves that the nomination posting sidecar is also
// a complete measurement population for this field. Integer postings omit no
// integer values. String postings intentionally omit the fixed placeholder
// vocabulary, so only a complete exact private domain with no placeholder can
// make the same claim. Samples and examples are never sufficient.
func fieldValuePostingComplete(g schemacatalog.Generation, fieldID, kind string) bool {
	if kind == fieldvalue.TypeInteger {
		return true
	}
	if kind != fieldvalue.TypeString {
		return false
	}
	for _, field := range g.Profile.Fields {
		if field.ID != fieldID {
			continue
		}
		if !field.ValueCoverageComplete || field.Domain == nil ||
			field.Domain.Algorithm != jsonprofile.DomainAlgorithm || field.Domain.Coverage != "complete" ||
			field.Domain.Kind != "string" || len(field.Domain.JSON) == 0 || field.ValidateDomain() != nil {
			return false
		}
		for _, encoded := range field.Domain.JSON {
			var value string
			if json.Unmarshal([]byte(encoded), &value) != nil || jsonprofile.IsPlaceholderNoise(value) {
				return false
			}
		}
		return true
	}
	return false
}

func fieldValueRelationshipType(kind string) (string, bool) {
	switch kind {
	case "string":
		return fieldvalue.TypeString, true
	case "boolean":
		return fieldvalue.TypeBoolean, true
	case "integer":
		// Relation binding admits "integer" only when both complete schema
		// populations are exact signed int64 JSON tokens. Wide integers,
		// decimals and exponents never enter this logical type and therefore
		// cannot be silently combined or text-coerced here.
		return fieldvalue.TypeInteger, true
	default:
		return "", false
	}
}

func fieldValueSchemaSource(coverage fieldvalue.Coverage) (jsonprofile.Source, bool) {
	snapshot, err := strconv.ParseInt(coverage.Source.Snapshot, 10, 64)
	if err != nil || snapshot <= 0 {
		return jsonprofile.Source{}, false
	}
	collection := jsonprofile.Collection{TenantID: coverage.Tenant, CollectionID: coverage.Collection}
	return schemaSnapshotIdentity(collection, TableSnapshot{TableUUID: coverage.Source.TableUUID, SnapshotID: snapshot, SchemaSnapshotID: coverage.Source.SchemaSnapshotID}), true
}

func fieldValueSourceMatches(g schemacatalog.Generation, coverage fieldvalue.Coverage) bool {
	want, ok := fieldValueSchemaSource(coverage)
	return ok && g.Profile.Source == want
}

func populationEvidence(p fieldvalue.Population, memberships bool) schemacatalog.ExactKeyPopulation {
	out := schemacatalog.ExactKeyPopulation{Records: p.TotalRecords, KeyedRecords: p.KeyedRecords,
		DistinctKeys: p.DistinctValues, DuplicateKeys: p.DuplicateValues, MaxMultiplicity: p.MaxMultiplicity,
		MatchedRecords: p.MatchedRecords}
	if memberships {
		out.KeyMemberships = p.Memberships
		out.MatchedKeyMemberships = p.MatchedMemberships
	}
	return out
}

// fieldValueRelationshipEvidence returns handled=false for a shape or coverage
// the index cannot safely serve. Unexpected adapter failures remain errors; they
// are not silently reinterpreted as valid empty/fallback evidence.
func (a *CollectionAPI) fieldValueRelationshipEvidence(ctx context.Context, tenant string,
	d schemacatalog.RelationDefinition, left, right schemacatalog.Generation) (out schemacatalog.ExactRelationshipEvidence, handled bool, resultErr error) {
	if a.fieldValues == nil || len(d.Pairs) < 1 || len(d.Pairs) > 4 {
		return out, false, nil
	}
	for _, pair := range d.Pairs {
		if pair.LeftTransform != nil || pair.RightTransform != nil {
			return out, false, nil
		}
	}
	scope := func(collection string) fieldvalue.Scope {
		return fieldvalue.Scope{Tenant: tenant, Namespace: a.admission.namespace, Collection: collection}
	}
	leftScope, rightScope := scope(d.Left.Collection), scope(d.Right.Collection)
	var measurement fieldvalue.PairMeasurement
	var err error
	if len(d.Pairs) == 1 {
		kind, ok := fieldValueRelationshipType(d.Pairs[0].Type)
		if !ok {
			return out, false, nil
		}
		measurement, err = a.fieldValues.Measure(ctx, fieldvalue.PairRequest{
			Left:                 fieldvalue.FieldRef{Scope: leftScope, FieldID: d.Pairs[0].Left, Type: kind},
			Right:                fieldvalue.FieldRef{Scope: rightScope, FieldID: d.Pairs[0].Right, Type: kind},
			LeftPostingComplete:  fieldValuePostingComplete(left, d.Pairs[0].Left, kind),
			RightPostingComplete: fieldValuePostingComplete(right, d.Pairs[0].Right, kind),
		})
	} else {
		// Automatic compound refinement currently nominates scalar tuples only.
		// Bind first so array ancestry, mixed numeric kinds and stale field IDs
		// cannot be reinterpreted by the physical index.
		if d.KeyMode != "" {
			return out, false, nil
		}
		if _, bindErr := schemacatalog.BindRelation(d, left, right); bindErr != nil {
			return out, false, nil
		}
		compound, ok := a.fieldValues.(fieldvalue.CompoundMeasurer)
		if !ok {
			return out, false, nil
		}
		request := fieldvalue.CompoundRequest{Left: make([]fieldvalue.FieldRef, 0, len(d.Pairs)), Right: make([]fieldvalue.FieldRef, 0, len(d.Pairs))}
		for _, pair := range d.Pairs {
			kind, supported := fieldValueRelationshipType(pair.Type)
			if !supported {
				return out, false, nil
			}
			request.Left = append(request.Left, fieldvalue.FieldRef{Scope: leftScope, FieldID: pair.Left, Type: kind})
			request.Right = append(request.Right, fieldvalue.FieldRef{Scope: rightScope, FieldID: pair.Right, Type: kind})
		}
		measurement, err = compound.MeasureCompound(ctx, request)
	}
	if err != nil {
		if errors.Is(err, fieldvalue.ErrIncompleteCoverage) || errors.Is(err, fieldvalue.ErrFieldNotFound) {
			return out, false, nil
		}
		return out, true, err
	}
	if measurement.Validate() != nil || !fieldValueSourceMatches(left, measurement.LeftSource) ||
		!fieldValueSourceMatches(right, measurement.RightSource) {
		return out, false, nil
	}
	memberships := d.KeyMode == schemacatalog.ElementTupleV1
	out = schemacatalog.ExactRelationshipEvidence{
		Algorithm: "exact_grouped_keys_v1", Left: populationEvidence(measurement.Left, memberships),
		Right: populationEvidence(measurement.Right, memberships), MatchedDistinctKeys: measurement.MatchedDistinctValues,
		JoinPairs: measurement.JoinPairs, MaxKeyJoinPairs: measurement.MaxKeyJoinPairs,
		MaxMatchesPerLeft: measurement.MaxMatchesPerLeft, MaxMatchesPerRight: measurement.MaxMatchesPerRight,
	}
	if memberships {
		out.Algorithm = "exact_parent_key_memberships_v1"
	}
	if n := measurement.KnownNoise; n != nil && len(d.Pairs) == 1 {
		out.KnownNoise = &schemacatalog.RelationshipNoiseCounts{Version: schemacatalog.RelationshipNoiseVersion,
			DistinctKeys: n.DistinctValues, LeftMemberships: n.LeftMemberships,
			RightMemberships: n.RightMemberships, JoinPairs: n.JoinPairs}
	}
	if !out.Valid() {
		return schemacatalog.ExactRelationshipEvidence{}, true, ErrEvidence
	}
	return out, true, nil
}
