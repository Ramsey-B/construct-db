package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Group keys BEFORE joining. This computes pair counts without generating the
// potentially quadratic physical row-pair result. No keys or raw records leave
// the engine; exact counts refer to the whole protected collection cuts.
func relationshipEvidenceSQL(ctes, coverage []string, invalid string, pairs int, noise ...bool) string {
	var keys, present, on []string
	for i := 0; i < pairs; i++ {
		k := fmt.Sprintf("key_%d", i)
		keys = append(keys, k)
		present = append(present, k+" IS NOT NULL")
		on = append(on, "l."+k+"=r."+k)
	}
	ctes = append(ctes, "coverage AS (SELECT sum(blocked) blocked FROM ("+strings.Join(coverage, " UNION ALL ")+") c)")
	var columns []string
	for _, side := range []string{"left", "right"} {
		g := side + "_key_counts"
		ctes = append(ctes, g+" AS MATERIALIZED (SELECT "+strings.Join(keys, ",")+",count(*) n FROM "+side+"_keyed WHERE "+strings.Join(present, " AND ")+" GROUP BY "+strings.Join(keys, ",")+")")
		columns = append(columns, "(SELECT count(*) FROM "+side+"_keyed)", "(SELECT coalesce(sum(n),0)::BIGINT FROM "+g+")", "(SELECT count(*) FROM "+g+")", "(SELECT count(*) FROM "+g+" WHERE n>1)", "(SELECT coalesce(max(n),0) FROM "+g+")")
	}
	ctes = append(ctes, "key_matches AS MATERIALIZED (SELECT l.key_0,l.n ln,r.n rn FROM left_key_counts l JOIN right_key_counts r ON "+strings.Join(on, " AND ")+")")
	columns = append(columns, "(SELECT count(*) FROM key_matches)", "(SELECT coalesce(sum(ln),0)::BIGINT FROM key_matches)", "(SELECT coalesce(sum(rn),0)::BIGINT FROM key_matches)", "(SELECT coalesce(sum(ln::HUGEINT*rn::HUGEINT),0)::VARCHAR FROM key_matches)", "(SELECT coalesce(max(rn),0) FROM key_matches)", "(SELECT coalesce(max(ln),0) FROM key_matches)")
	columns = append(columns, "(SELECT coalesce(max(ln::HUGEINT*rn::HUGEINT),0)::VARCHAR FROM key_matches)")
	if len(noise) > 0 && noise[0] {
		ctes, columns = relationshipNoiseColumns(ctes, columns)
	}
	return "WITH " + strings.Join(ctes, ",\n") + " SELECT (SELECT blocked FROM coverage)," + invalid + "," + strings.Join(columns, ",")
}

func (r *QueryReader) validateRelationship(ctx context.Context, cut QueryCut, catalog QueryCatalog) (out schemacatalog.ExactRelationshipEvidence, err error) {
	p := QueryPlan{Relation: "candidate", Output: "left", Mode: "count"}
	err = r.runCompiledQuery(ctx, cut, catalog, p, QueryLimits{Rows: 1, Bytes: 1024}, func(ctx context.Context, db *sql.DB, q querySQL) error {
		var e error
		out, e = executeRelationshipEvidence(ctx, db, q)
		return e
	})
	if err != nil {
		out = schemacatalog.ExactRelationshipEvidence{}
	}
	return
}

func executeRelationshipEvidence(ctx context.Context, db *sql.DB, q querySQL) (out schemacatalog.ExactRelationshipEvidence, resultErr error) {
	defer func() {
		if err := q.cleanupStages(db); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
		if resultErr != nil {
			out = schemacatalog.ExactRelationshipEvidence{}
		}
	}()
	if q.validationText == "" {
		return out, ErrQueryPlan
	}
	var err error
	q, err = q.checkSources(ctx, db)
	if err != nil {
		return out, err
	}
	var blocked, invalid int64
	out.Algorithm = "exact_grouped_keys_v1"
	l, r := &out.Left, &out.Right
	dest := []any{&blocked, &invalid, &l.Records, &l.KeyedRecords, &l.DistinctKeys, &l.DuplicateKeys, &l.MaxMultiplicity, &r.Records, &r.KeyedRecords, &r.DistinctKeys, &r.DuplicateKeys, &r.MaxMultiplicity, &out.MatchedDistinctKeys, &l.MatchedRecords, &r.MatchedRecords, &out.JoinPairs, &out.MaxMatchesPerLeft, &out.MaxMatchesPerRight}
	if q.validationArray {
		out.Algorithm = "exact_parent_key_memberships_v1"
		dest = append(dest, &l.KeyMemberships, &l.MatchedKeyMemberships, &r.KeyMemberships, &r.MatchedKeyMemberships)
	}
	dest = append(dest, &out.MaxKeyJoinPairs)
	if q.validationNoise {
		out.KnownNoise = &schemacatalog.RelationshipNoiseCounts{Version: schemacatalog.RelationshipNoiseVersion}
		n := out.KnownNoise
		dest = append(dest, &n.DistinctKeys, &n.LeftMemberships, &n.RightMemberships, &n.JoinPairs)
	}
	statement, err := bindQueryStatement(q.validationText, q.args)
	if err != nil {
		return out, err
	}
	endMeasure := queryPhase(ctx, "relationship_grouped_keys", -1)
	e := db.QueryRowContext(ctx, statement.text, statement.args...).Scan(dest...)
	endMeasure()
	if e != nil {
		return schemacatalog.ExactRelationshipEvidence{}, e
	}
	if invalid != 0 && q.transforms {
		return schemacatalog.ExactRelationshipEvidence{}, ErrQueryPlan
	}
	if blocked != 0 || invalid != 0 {
		return schemacatalog.ExactRelationshipEvidence{}, ErrQueryCoverage
	}
	if !out.Valid() {
		return schemacatalog.ExactRelationshipEvidence{}, ErrEvidence
	}
	return out, nil
}

func (a *CollectionAPI) ValidateRelationship(ctx context.Context, c jsonprofile.Collection, in collectionapi.RelationshipValidationRequest) (out collectionapi.RelationshipValidation, resultErr error) {
	defer queryPhase(ctx, "relationship_total", -1)()
	d := in.Definition
	if d.Validate(c.TenantID) != nil || d.Left.Collection != c.CollectionID {
		return out, collectionapi.ErrInvalid
	}
	if len(in.After) == 0 && len(in.RightAfter) == 0 {
		if v, handled, err := a.validateRelationshipMetadata(ctx, c.TenantID, d); handled {
			return v, err
		}
	}
	endCapture := queryPhase(ctx, "relationship_capture", -1)
	cut, e := a.relationCut(ctx, c.TenantID, d, in.After, in.RightAfter)
	endCapture()
	if e != nil {
		return out, e
	}
	defer func() {
		defer queryPhase(ctx, "relationship_release", -1)()
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = collectionapi.RelationshipValidation{}
		}
	}()
	li, ri := pairIDs(d)
	endSchema := queryPhase(ctx, "relationship_schema", -1)
	left, e := a.relationGeneration(ctx, cut, d.Left.Collection, d.Left.Generation, li)
	if e != nil {
		endSchema()
		return out, apiError(e)
	}
	right, e := a.relationGeneration(ctx, cut, d.Right.Collection, d.Right.Generation, ri)
	endSchema()
	if e != nil {
		return out, apiError(e)
	}
	return a.validationAtCut(ctx, cut, d, left, right)
}

func (a *CollectionAPI) validationAtCut(ctx context.Context, cut QueryCut, d schemacatalog.RelationDefinition, left, right schemacatalog.Generation) (out collectionapi.RelationshipValidation, resultErr error) {
	if evidence, handled, err := a.fieldValueRelationshipEvidence(ctx, cut.tenant, d, left, right); handled {
		if err != nil {
			return out, apiError(err)
		}
		return a.validationWithMeasure(ctx, cut.tenant, d, left, right, func() (schemacatalog.ExactRelationshipEvidence, error) {
			queryPhase(ctx, "relationship_field_value", -1)()
			return evidence, nil
		})
	}
	return a.validationWithMeasure(ctx, cut.tenant, d, left, right, func() (schemacatalog.ExactRelationshipEvidence, error) {
		if v, exact := schemacatalog.ExactRelationshipFromDomains(d, left, right); exact {
			queryPhase(ctx, "relationship_exact_domain", -1)()
			return v, nil
		}
		return a.reader.validateRelationship(ctx, cut, relationshipQueryCatalog(cut.tenant, d, left, right))
	})
}

// Both paths bind identical source identities and retain the same cache,
// single-flight, measurement and inference contracts. Only the evidence producer
// differs: complete metadata or an exact protected bucket scan.
func (a *CollectionAPI) validationWithMeasure(ctx context.Context, tenant string, d schemacatalog.RelationDefinition, left, right schemacatalog.Generation, measure func() (schemacatalog.ExactRelationshipEvidence, error)) (out collectionapi.RelationshipValidation, resultErr error) {
	bindings, e := schemacatalog.BindRelation(d, left, right)
	if e != nil {
		return out, apiError(e)
	}
	catalog := relationshipQueryCatalog(left.Profile.Source.TenantID, d, left, right)
	id := schemacatalog.ValidationIdentity{KeyMode: d.KeyMode, Tenant: catalog.Tenant, LeftCollection: d.Left.Collection, RightCollection: d.Right.Collection, LeftSource: left.Profile.Source.Snapshot, RightSource: right.Profile.Source.Snapshot, Bindings: bindings}
	cache, enabled := a.repo.(schemacatalog.ValidationCache)
	var evidence schemacatalog.ExactRelationshipEvidence
	hit := false
	status := "disabled"
	if enabled {
		evidence, hit, e = cache.LoadValidation(ctx, id)
		if e != nil {
			return out, apiError(e)
		}
		status = "miss"
		if hit {
			status = "hit"
		}
	}
	if !hit {
		var shared bool
		evidence, shared, e = a.validationWork.Do(ctx, id, func() (schemacatalog.ExactRelationshipEvidence, error) {
			// A previous leader may have saved evidence after our initial miss.
			if enabled {
				v, found, err := cache.LoadValidation(ctx, id)
				if err != nil || found {
					return v, err
				}
			}
			v, err := measure()
			if err == nil && enabled {
				err = cache.SaveValidation(ctx, id, v)
			}
			return v, err
		})
		if shared {
			status = "shared"
		}
	}
	if e != nil {
		return out, apiError(e)
	}
	if err := ctx.Err(); err != nil {
		return out, apiError(err)
	}
	measurement, e := schemacatalog.MeasureExactRelationship(evidence, left.Profile.Source.Snapshot, right.Profile.Source.Snapshot)
	if e != nil {
		return out, apiError(e)
	}
	out = collectionapi.RelationshipValidation{Cache: status, Definition: d, Bindings: bindings, LeftSource: left.Profile.Source.Snapshot, RightSource: right.Profile.Source.Snapshot, Complete: true, Evidence: evidence, Measurement: &measurement, Assessment: schemacatalog.AssessReference(evidence)}
	// Unsupported constructed/compound feature vectors remain absent. This does
	// not disable their existing exact validation or caller-defined mappings.
	if features, err := schemacatalog.BuildInferredFeatures(d, evidence, left, right); err == nil {
		identity := schemacatalog.AssessIdentityContext(a.automaticScopes, tenant, d, bindings)
		source := schemacatalog.AssessSourceContext(left.Profile, right.Profile)
		if reader, ok := a.repo.(schemacatalog.RelationshipSourceContextReader); ok {
			source, e = reader.RelationshipSourceContext(ctx, tenant, d.Left, d.Right)
			if e != nil {
				return out, apiError(e)
			}
		}
		features.IdentityContext = &identity
		features.SourceContext = &source
		out.InferenceFeatures = &features
	}
	return out, nil
}

var _ collectionapi.RelationshipValidator = (*CollectionAPI)(nil)
