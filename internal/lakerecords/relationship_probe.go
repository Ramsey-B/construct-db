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

// Group the bounded reference domain and matching target keys, not all distinct
// target keys. Equality stays native/typed; no hash approximation or coercion.
// LIMIT+1 is an overflow witness, never a representative sample. If exceeded,
// all match counts are discarded and the caller must escalate or defer.
func relationshipProbeSQL(ctes, coverage []string, invalid string, pairs int, side string, maxKeys int) string {
	target := "right"
	if side == "right" {
		target = "left"
	}
	var keys, present, on, selected []string
	for i := 0; i < pairs; i++ {
		k := fmt.Sprintf("key_%d", i)
		keys = append(keys, k)
		present = append(present, k+" IS NOT NULL")
		on = append(on, "t."+k+"=s."+k)
		selected = append(selected, "s."+k)
	}
	ctes = append(append([]string(nil), ctes...), queryCoverageCTE(coverage))
	ctes = append(ctes,
		fmt.Sprintf("probe_domain AS MATERIALIZED (SELECT DISTINCT %s FROM %s_keyed WHERE %s LIMIT %d)", strings.Join(keys, ","), side, strings.Join(present, " AND "), maxKeys+1),
		"probe_matches AS (SELECT DISTINCT "+strings.Join(selected, ",")+" FROM "+target+"_keyed t JOIN probe_domain s ON "+strings.Join(on, " AND ")+fmt.Sprintf(" WHERE (SELECT count(*) FROM probe_domain)<=%d)", maxKeys))
	return "WITH " + strings.Join(ctes, ",\n") + " SELECT (SELECT blocked FROM coverage)," + invalid + ",(SELECT count(*) FROM probe_domain),(SELECT count(*) FROM probe_matches)"
}

func executeRelationshipProbe(ctx context.Context, db *sql.DB, q querySQL, in schemacatalog.RelationshipProbe) (out schemacatalog.RelationshipProbeEvidence, resultErr error) {
	defer func() {
		resultErr = errors.Join(resultErr, q.cleanupStages(db))
		if resultErr != nil {
			out = schemacatalog.RelationshipProbeEvidence{}
		}
	}()
	if q.validationText == "" || len(q.evidenceCTEs) == 0 || (in.Side != "left" && in.Side != "right") || in.MaxKeys < 1 || in.MaxKeys > 4096 || len(in.Definition.Pairs) == 0 {
		return out, ErrQueryPlan
	}
	var err error
	q, err = q.checkSources(ctx, db)
	if err != nil {
		return out, err
	}
	statement, err := bindQueryStatement(relationshipProbeSQL(q.evidenceCTEs, q.evidenceCoverage, q.evidenceInvalid, len(in.Definition.Pairs), in.Side, in.MaxKeys), q.args)
	if err != nil {
		return out, err
	}
	var blocked, invalid, distinct, matched int64
	if err = db.QueryRowContext(ctx, statement.text, statement.args...).Scan(&blocked, &invalid, &distinct, &matched); err != nil {
		return out, err
	}
	if invalid != 0 && q.transforms {
		return out, ErrQueryPlan
	}
	if blocked != 0 || invalid != 0 {
		return out, ErrQueryCoverage
	}
	if distinct < 0 || distinct > int64(in.MaxKeys+1) || matched < 0 || matched > distinct {
		return out, ErrEvidence
	}
	out.Method, out.Status, out.Side, out.MaxKeys, out.Access = "exact_bounded_membership_v1", "exact", in.Side, in.MaxKeys, q.strategy
	out.ObservedDistinct = distinct
	if distinct > int64(in.MaxKeys) {
		out.Status = "domain_limit_exceeded"
	} else {
		out.ReferenceDistinct, out.MatchedDistinct = &distinct, &matched
	}
	return out, nil
}

func (a *CollectionAPI) ProbeRelationship(ctx context.Context, c jsonprofile.Collection, in schemacatalog.RelationshipProbe) (out schemacatalog.RelationshipProbeEvidence, resultErr error) {
	d := in.Definition
	if !in.Validate(c.TenantID) || d.Left.Collection != c.CollectionID || c.Validate() != nil {
		return out, collectionapi.ErrInvalid
	}
	cut, err := a.relationCut(ctx, c.TenantID, d, nil, nil)
	if err != nil {
		return out, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = schemacatalog.RelationshipProbeEvidence{}
		}
	}()
	li, ri := pairIDs(d)
	left, err := a.relationGeneration(ctx, cut, d.Left.Collection, d.Left.Generation, li)
	if err != nil {
		return out, apiError(err)
	}
	right, err := a.relationGeneration(ctx, cut, d.Right.Collection, d.Right.Generation, ri)
	if err != nil {
		return out, apiError(err)
	}
	if _, err = schemacatalog.BindRelation(d, left, right); err != nil {
		return out, apiError(err)
	}
	catalog := relationshipQueryCatalog(c.TenantID, d, left, right)
	err = a.reader.runCompiledQuery(ctx, cut, catalog, QueryPlan{Relation: "candidate", Output: "left", Mode: "count"}, QueryLimits{Rows: 1, Bytes: 1024}, func(ctx context.Context, db *sql.DB, q querySQL) error {
		var e error
		out, e = executeRelationshipProbe(ctx, db, q, in)
		return e
	})
	if err != nil {
		return out, apiError(err)
	}
	out.LeftSource, out.RightSource = left.Profile.Source.Snapshot, right.Profile.Source.Snapshot
	return out, nil
}

// Shared bindings ensure probes, full measurements and execution use the same
// scalar/array/compound semantics and projected-to-raw fallback.
func relationshipQueryCatalog(tenant string, d schemacatalog.RelationDefinition, left, right schemacatalog.Generation) QueryCatalog {
	rel := QueryRelation{Left: d.Left.Collection, Right: d.Right.Collection, KeyMode: d.KeyMode}
	for _, p := range d.Pairs {
		rel.Pairs = append(rel.Pairs, QueryPair{Left: p.Left, Right: p.Right, LeftTransform: p.LeftTransform, RightTransform: p.RightTransform})
	}
	return QueryCatalog{Tenant: tenant, Collections: map[string]QueryCollection{rel.Left: {Fields: inferredQueryFields(left)}, rel.Right: {Fields: inferredQueryFields(right)}}, Relations: map[string]QueryRelation{"candidate": rel}}
}

var _ schemacatalog.RelationshipProber = (*CollectionAPI)(nil)
