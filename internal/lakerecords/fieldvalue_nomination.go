package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

type postingCoverageGroup struct {
	table, uuid, snapshot string
	representative        fieldvalue.Scope
	coverages             map[string]fieldvalue.Coverage
	contentRevisions      map[string]string
}

func (r *FieldValueLakeReader) postingCoverageGroups(ctx context.Context, tenant string) ([]postingCoverageGroup, error) {
	rows, err := r.admission.control.QueryContext(ctx, `SELECT c.collection,
w.source_table_uuid,w.source_snapshot,COALESCE(w.schema_snapshot_id,0),w.expected_records,w.indexed_records,
w.extraction_version,w.normalization_version,w.digest_key_id,
w.posting_table_name,w.posting_table_uuid,w.posting_snapshot,COALESCE(w.posting_content_revision,'')
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete'
AND w.posting_table_name IS NOT NULL AND w.posting_table_uuid IS NOT NULL AND w.posting_snapshot IS NOT NULL
ORDER BY w.posting_table_name,w.posting_snapshot,c.collection`, r.admission.namespace, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := map[string]*postingCoverageGroup{}
	var order []string
	for rows.Next() {
		var collection, sourceUUID, sourceSnapshot, extraction, normalization, digestKey, table, uuid, snapshot, contentRevision string
		var expected, indexed, schemaSnapshot int64
		if err = rows.Scan(&collection, &sourceUUID, &sourceSnapshot, &schemaSnapshot, &expected, &indexed, &extraction,
			&normalization, &digestKey, &table, &uuid, &snapshot, &contentRevision); err != nil {
			return nil, err
		}
		scope := fieldvalue.Scope{Tenant: tenant, Namespace: r.admission.namespace, Collection: collection}
		coverage := fieldvalue.Coverage{Scope: scope, Source: fieldvalue.SourceCut{TableUUID: sourceUUID, Snapshot: sourceSnapshot, SchemaSnapshotID: schemaSnapshot},
			Status: "complete", ExpectedRecords: expected, IndexedRecords: indexed, Extraction: extraction,
			Normalization: normalization, DigestKeyID: digestKey}
		if !coverage.Complete() || digestKey != r.extractor.DigestKeyID || !identifier.MatchString(table) || uuid == "" || snapshot == "" {
			return nil, ErrEvidence
		}
		key := table + "\x00" + uuid + "\x00" + snapshot
		group := groups[key]
		if group == nil {
			group = &postingCoverageGroup{table: table, uuid: uuid, snapshot: snapshot, representative: scope, coverages: map[string]fieldvalue.Coverage{}, contentRevisions: map[string]string{}}
			groups[key] = group
			order = append(order, key)
		}
		if _, duplicate := group.coverages[collection]; duplicate {
			return nil, ErrEvidence
		}
		group.coverages[collection] = coverage
		group.contentRevisions[collection] = contentRevision
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	out := make([]postingCoverageGroup, 0, len(order))
	for _, key := range order {
		out = append(out, *groups[key])
	}
	return out, nil
}

func nominationPlaceholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

type postingNominationRow struct {
	referenceIndex    int
	collection, field string
	shared            int64
}

func validBatchNomination(request fieldvalue.BatchNominationRequest, namespace string) bool {
	if len(request.References) < 1 || len(request.References) > fieldvalue.MaxNominationBatch ||
		request.MaxValues < 1 || request.MaxValues > 4096 || request.MaxFieldsPerValue < 2 || request.MaxFieldsPerValue > 64 ||
		request.MaxCandidates < 1 || request.MaxCandidates > 64 {
		return false
	}
	first := request.References[0]
	if request.ExpectedSchema != (jsonprofile.Source{}) &&
		(request.ExpectedSchema.Collection != (jsonprofile.Collection{TenantID: first.Tenant, CollectionID: first.Collection}) ||
			request.ExpectedSchema.Slice == "" || request.ExpectedSchema.Snapshot == "") {
		return false
	}
	seen := make(map[string]struct{}, len(request.References))
	for _, reference := range request.References {
		if !reference.Valid() || reference.Namespace != namespace || reference.Scope != first.Scope ||
			(reference.Type != fieldvalue.TypeString && reference.Type != fieldvalue.TypeInteger) {
			return false
		}
		key := reference.FieldID + "\x00" + reference.Type
		if _, duplicate := seen[key]; duplicate {
			return false
		}
		seen[key] = struct{}{}
	}
	return true
}

func nominationReferenceValues(n int) string {
	return strings.TrimSuffix(strings.Repeat("(?,?,?),", n), ",")
}

func nominationProbeDigests(digests [][]string) []string {
	seen := make(map[string]struct{})
	for _, values := range digests {
		for _, digest := range values {
			seen[digest] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for digest := range seen {
		out = append(out, digest)
	}
	sort.Strings(out)
	return out
}

// nominationProbeGroups emits one bounded statement. With postings-sorted-v2,
// Parquet row-group bounds are fine enough for exact digest pruning, while one
// statement initializes each pinned Iceberg snapshot once instead of up to 32
// times. The probe set is already capped by the nomination request, and exact
// occurrence validation remains mandatory downstream.
func nominationProbeGroups(probes []string, buckets int) [][]string {
	if len(probes) == 0 {
		return nil
	}
	_ = buckets // Physical-layout adapter boundary retained for compatibility.
	return [][]string{probes}
}

func (r *FieldValueLakeReader) scanNominationDomains(ctx context.Context, cut FieldValueCut,
	request fieldvalue.BatchNominationRequest) ([][]string, []int64, error) {
	digests := make([][]string, len(request.References))
	observed := make([]int64, len(request.References))
	err := r.admission.UseFieldValueCut(ctx, cut, func(useCtx context.Context, snapshot TableSnapshot) error {
		return r.withDiscoveryDB(useCtx, request.References[0].Tenant, false, func(db *sql.DB) error {
			query := fmt.Sprintf(`WITH requested(reference_index,field_id,value_type) AS (VALUES %s),
raw AS MATERIALIZED (
 SELECT q.reference_index,f.value_digest,f.known_noise
 FROM iceberg_scan(?,snapshot_from_id:=?) f JOIN requested q USING(field_id,value_type)
 WHERE f.tenant=? AND f.namespace=? AND f.collection=?
), values_by_field AS MATERIALIZED (
 SELECT reference_index,value_digest,bool_or(known_noise) known_noise
 FROM raw GROUP BY reference_index,value_digest
), ranked AS (
 SELECT reference_index,value_digest,count(*) OVER(PARTITION BY reference_index)::BIGINT observed,
        row_number() OVER(PARTITION BY reference_index ORDER BY value_digest) ordinal
 FROM values_by_field WHERE NOT known_noise
)
SELECT reference_index,value_digest,observed FROM ranked WHERE ordinal<=?
ORDER BY reference_index,ordinal`, nominationReferenceValues(len(request.References)))
			args := make([]any, 0, len(request.References)*3+6)
			for index, reference := range request.References {
				args = append(args, index, reference.FieldID, reference.Type)
			}
			args = append(args, snapshot.MetadataLocation, snapshot.SnapshotID, request.References[0].Tenant,
				request.References[0].Namespace, request.References[0].Collection, request.MaxValues+1)
			rows, queryErr := db.QueryContext(useCtx, query, args...)
			if queryErr != nil {
				return queryErr
			}
			defer rows.Close()
			for rows.Next() {
				var index int
				var digest string
				var count int64
				if queryErr = rows.Scan(&index, &digest, &count); queryErr != nil {
					return queryErr
				}
				if index < 0 || index >= len(digests) {
					return ErrEvidence
				}
				digests[index] = append(digests[index], digest)
				observed[index] = count
			}
			return rows.Err()
		})
	})
	return digests, observed, err
}

func insertNominationRows(ctx context.Context, conn *sql.Conn, table string, columns int, rows [][]any) error {
	const chunkSize = 256
	for start := 0; start < len(rows); start += chunkSize {
		end := start + chunkSize
		if end > len(rows) {
			end = len(rows)
		}
		placeholders := "(" + nominationPlaceholders(columns) + ")"
		statement := "INSERT INTO " + table + " VALUES " + strings.TrimSuffix(strings.Repeat(placeholders+",", end-start), ",")
		args := make([]any, 0, (end-start)*columns)
		for _, row := range rows[start:end] {
			args = append(args, row...)
		}
		if _, err := conn.ExecContext(ctx, statement, args...); err != nil {
			return err
		}
	}
	return nil
}

func (r *FieldValueLakeReader) usePostingCuts(ctx context.Context, cuts []FieldValueCut, index int,
	read func(context.Context) error) error {
	if index == len(cuts) {
		return read(ctx)
	}
	return r.admission.UseFieldValueCut(ctx, cuts[index], func(useCtx context.Context, snapshot TableSnapshot) error {
		if snapshot.TableUUID != cuts[index].Snapshot.TableUUID || snapshot.SnapshotID != cuts[index].Snapshot.SnapshotID ||
			snapshot.MetadataLocation != cuts[index].Snapshot.MetadataLocation {
			return ErrEvidence
		}
		return r.usePostingCuts(useCtx, cuts, index+1, read)
	})
}

func (r *FieldValueLakeReader) scanPostingNominations(ctx context.Context, cuts []FieldValueCut,
	groups []postingCoverageGroup, request fieldvalue.BatchNominationRequest, digests [][]string) ([]postingNominationRow, []int64, error) {
	var candidates []postingNominationRow
	truncated := make([]int64, len(request.References))
	probes := nominationProbeDigests(digests)
	if len(probes) == 0 {
		return candidates, truncated, nil
	}
	err := r.usePostingCuts(ctx, cuts, 0, func(useCtx context.Context) error {
		return r.withDiscoveryDB(useCtx, request.References[0].Tenant, true, func(db *sql.DB) error {
			conn, connErr := db.Conn(useCtx)
			if connErr != nil {
				return connErr
			}
			defer conn.Close()
			if _, connErr = conn.ExecContext(useCtx, `CREATE TEMP TABLE nomination_values(
reference_index INTEGER,source_collection VARCHAR,value_type VARCHAR,value_digest VARCHAR)`); connErr != nil {
				return connErr
			}
			valueRows := make([][]any, 0)
			for index, values := range digests {
				for _, digest := range values {
					valueRows = append(valueRows, []any{index, request.References[index].Collection, request.References[index].Type, digest})
				}
			}
			if connErr = insertNominationRows(useCtx, conn, "nomination_values", 4, valueRows); connErr != nil {
				return connErr
			}
			if _, connErr = conn.ExecContext(useCtx, `CREATE TEMP TABLE nomination_coverage(
scan_index INTEGER,collection VARCHAR)`); connErr != nil {
				return connErr
			}
			coverageRows := make([][]any, 0)
			for index, group := range groups {
				collections := make([]string, 0, len(group.coverages))
				for collection := range group.coverages {
					collections = append(collections, collection)
				}
				sort.Strings(collections)
				for _, collection := range collections {
					coverageRows = append(coverageRows, []any{index, collection})
				}
			}
			if connErr = insertNominationRows(useCtx, conn, "nomination_coverage", 2, coverageRows); connErr != nil {
				return connErr
			}
			if _, connErr = conn.ExecContext(useCtx, `CREATE TEMP TABLE nomination_matches(
reference_index INTEGER,value_digest VARCHAR,collection VARCHAR,field_id VARCHAR)`); connErr != nil {
				return connErr
			}
			for _, probeGroup := range nominationProbeGroups(probes, r.postingBuckets) {
				branches := make([]string, 0, len(cuts))
				args := make([]any, 0, len(cuts)*(7+len(probeGroup)))
				probePredicate := nominationPlaceholders(len(probeGroup))
				for index, cut := range cuts {
					branches = append(branches, `SELECT ?::INTEGER scan_index,p.collection,p.field_id,p.value_type,p.value_digest
FROM iceberg_scan(?,snapshot_from_id:=?) p JOIN nomination_coverage c
 ON c.scan_index=? AND c.collection=p.collection
WHERE p.tenant=? AND p.namespace=? AND p.digest_key_id=?
AND p.value_digest IN (`+probePredicate+`)`)
					args = append(args, index, cut.Snapshot.MetadataLocation, cut.Snapshot.SnapshotID, index,
						request.References[0].Tenant, request.References[0].Namespace, r.extractor.DigestKeyID)
					for _, digest := range probeGroup {
						args = append(args, digest)
					}
				}
				query := `INSERT INTO nomination_matches
WITH postings AS MATERIALIZED (` + strings.Join(branches, " UNION ALL ") + `)
SELECT DISTINCT n.reference_index,p.value_digest,p.collection,p.field_id
FROM postings p JOIN nomination_values n USING(value_type,value_digest)
WHERE p.collection<>n.source_collection`
				if _, queryErr := conn.ExecContext(useCtx, query, args...); queryErr != nil {
					return queryErr
				}
			}
			query := `WITH fanout AS MATERIALIZED (
 SELECT *,count(*) OVER(PARTITION BY reference_index,value_digest)::BIGINT total_fields FROM nomination_matches
), summary AS MATERIALIZED (
 SELECT reference_index,count(DISTINCT value_digest) FILTER(WHERE total_fields>?)::BIGINT truncated
 FROM fanout GROUP BY reference_index
), candidate_counts AS MATERIALIZED (
 SELECT reference_index,collection,field_id,count(DISTINCT value_digest)::BIGINT shared
 FROM fanout WHERE total_fields<=? GROUP BY reference_index,collection,field_id
), ranked AS (
 SELECT *,row_number() OVER(PARTITION BY reference_index ORDER BY shared DESC,collection,field_id) ordinal
 FROM candidate_counts
), reference_ids AS (SELECT DISTINCT reference_index FROM nomination_values)
SELECT refs.reference_index,r.collection,r.field_id,r.shared,coalesce(s.truncated,0)::BIGINT
FROM reference_ids refs LEFT JOIN summary s USING(reference_index)
LEFT JOIN ranked r ON r.reference_index=refs.reference_index AND r.ordinal<=?
ORDER BY refs.reference_index,r.ordinal`
			rows, queryErr := conn.QueryContext(useCtx, query, request.MaxFieldsPerValue, request.MaxFieldsPerValue, request.MaxCandidates+1)
			if queryErr != nil {
				return queryErr
			}
			defer rows.Close()
			for rows.Next() {
				var index int
				var collection, field sql.NullString
				var shared sql.NullInt64
				var common int64
				if queryErr = rows.Scan(&index, &collection, &field, &shared, &common); queryErr != nil {
					return queryErr
				}
				if index < 0 || index >= len(truncated) {
					return ErrEvidence
				}
				truncated[index] = common
				if collection.Valid && field.Valid && shared.Valid {
					candidates = append(candidates, postingNominationRow{index, collection.String, field.String, shared.Int64})
				}
			}
			return rows.Err()
		})
	})
	return candidates, truncated, err
}

func sameMembershipCoverage(left, right fieldvalue.Coverage) bool {
	return left.Scope == right.Scope && left.Source == right.Source && left.Status == right.Status &&
		left.ExpectedRecords == right.ExpectedRecords && left.IndexedRecords == right.IndexedRecords &&
		left.Extraction == right.Extraction && left.Normalization == right.Normalization &&
		left.DigestKeyID == right.DigestKeyID && len(left.IncompleteReasons) == 0 && len(right.IncompleteReasons) == 0
}

func membershipCoverageByCollection(cut MembershipProjectionCut, reference fieldvalue.Coverage, digestKey string) (map[string]fieldvalue.Coverage, error) {
	if !cut.Valid() || cut.Published.Projection.DigestKeyID != digestKey {
		return nil, fieldvalue.ErrIncompleteCoverage
	}
	coverage := make(map[string]fieldvalue.Coverage, len(cut.Published.Projection.Sources))
	for _, source := range cut.Published.Projection.Sources {
		current := source.Coverage
		if _, duplicate := coverage[current.Collection]; duplicate {
			return nil, ErrEvidence
		}
		coverage[current.Collection] = current
	}
	if current, ok := coverage[reference.Collection]; !ok || !sameMembershipCoverage(current, reference) {
		return nil, fieldvalue.ErrIncompleteCoverage
	}
	return coverage, nil
}

// scanMembershipNominations probes one globally digest-ordered projection
// snapshot. It returns the same candidate contract as the older posting scan,
// but has no record-level object fanout and never returns a value or record ID.
func (r *FieldValueLakeReader) scanMembershipNominations(ctx context.Context, cut MembershipProjectionCut,
	request fieldvalue.BatchNominationRequest, digests [][]string) ([]postingNominationRow, []int64, error) {
	var candidates []postingNominationRow
	truncated := make([]int64, len(request.References))
	probes := nominationProbeDigests(digests)
	if len(probes) == 0 {
		return candidates, truncated, nil
	}
	err := r.admission.UseMembershipProjectionCut(ctx, cut, func(useCtx context.Context, snapshot TableSnapshot) error {
		return r.withDiscoveryDB(useCtx, request.References[0].Tenant, true, func(db *sql.DB) error {
			conn, connErr := db.Conn(useCtx)
			if connErr != nil {
				return connErr
			}
			defer conn.Close()
			if _, connErr = conn.ExecContext(useCtx, `CREATE TEMP TABLE nomination_values(
reference_index INTEGER,source_collection VARCHAR,value_type VARCHAR,value_digest VARCHAR)`); connErr != nil {
				return connErr
			}
			valueRows := make([][]any, 0)
			for index, values := range digests {
				for _, digest := range values {
					valueRows = append(valueRows, []any{index, request.References[index].Collection, request.References[index].Type, digest})
				}
			}
			if connErr = insertNominationRows(useCtx, conn, "nomination_values", 4, valueRows); connErr != nil {
				return connErr
			}
			probePredicate := nominationPlaceholders(len(probes))
			query := `CREATE TEMP TABLE nomination_matches AS
SELECT n.reference_index,p.value_digest,p.collection,p.field_id
FROM iceberg_scan(?,snapshot_from_id:=?) p JOIN nomination_values n USING(value_type,value_digest)
WHERE p.value_digest IN (` + probePredicate + `) AND p.collection<>n.source_collection`
			// The projection is one table per tenant, and publication has already
			// verified tenant/namespace while the source-bound build filters exactly
			// one digest-key generation. Avoid decoding those invariant columns for
			// every point lookup. Projection uniqueness plus a distinct source domain
			// also makes a post-join DISTINCT redundant: reference_index is the only
			// added dimension and is unique within each sampled field.
			args := []any{snapshot.MetadataLocation, snapshot.SnapshotID}
			for _, digest := range probes {
				args = append(args, digest)
			}
			if _, connErr = conn.ExecContext(useCtx, query, args...); connErr != nil {
				return connErr
			}
			rows, queryErr := conn.QueryContext(useCtx, `WITH fanout AS MATERIALIZED (
 SELECT *,count(*) OVER(PARTITION BY reference_index,value_digest)::BIGINT total_fields FROM nomination_matches
), summary AS MATERIALIZED (
 SELECT reference_index,count(DISTINCT value_digest) FILTER(WHERE total_fields>?)::BIGINT truncated
 FROM fanout GROUP BY reference_index
), candidate_counts AS MATERIALIZED (
 SELECT reference_index,collection,field_id,count(DISTINCT value_digest)::BIGINT shared
 FROM fanout WHERE total_fields<=? GROUP BY reference_index,collection,field_id
), ranked AS (
 SELECT *,row_number() OVER(PARTITION BY reference_index ORDER BY shared DESC,collection,field_id) ordinal
 FROM candidate_counts
), reference_ids AS (SELECT DISTINCT reference_index FROM nomination_values)
SELECT refs.reference_index,r.collection,r.field_id,r.shared,coalesce(s.truncated,0)::BIGINT
FROM reference_ids refs LEFT JOIN summary s USING(reference_index)
LEFT JOIN ranked r ON r.reference_index=refs.reference_index AND r.ordinal<=?
ORDER BY refs.reference_index,r.ordinal`, request.MaxFieldsPerValue, request.MaxFieldsPerValue, request.MaxCandidates+1)
			if queryErr != nil {
				return queryErr
			}
			defer rows.Close()
			for rows.Next() {
				var index int
				var collection, field sql.NullString
				var shared sql.NullInt64
				var common int64
				if queryErr = rows.Scan(&index, &collection, &field, &shared, &common); queryErr != nil {
					return queryErr
				}
				if index < 0 || index >= len(truncated) {
					return ErrEvidence
				}
				truncated[index] = common
				if collection.Valid && field.Valid && shared.Valid {
					candidates = append(candidates, postingNominationRow{index, collection.String, field.String, shared.Int64})
				}
			}
			return rows.Err()
		})
	})
	return candidates, truncated, err
}

// scanMembershipNominationOracle deliberately does not reuse the production
// SQL fanout/ranking pipeline. It reads the raw distinct memberships selected by
// the probe digests and performs fanout suppression, shared-value counting and
// ranking in Go. This is a finite qualification oracle for candidate semantics;
// it is not used on the serving path.
func (r *FieldValueLakeReader) scanMembershipNominationOracle(ctx context.Context, cut MembershipProjectionCut,
	request fieldvalue.BatchNominationRequest, digests [][]string) ([]postingNominationRow, []int64, error) {
	type target struct{ collection, field string }
	type typedDigest struct{ kind, digest string }
	references := make(map[typedDigest][]int)
	probes := nominationProbeDigests(digests)
	for index, values := range digests {
		for _, digest := range values {
			key := typedDigest{request.References[index].Type, digest}
			references[key] = append(references[key], index)
		}
	}
	truncated := make([]int64, len(request.References))
	if len(probes) == 0 {
		return []postingNominationRow{}, truncated, nil
	}
	byReference := make([]map[string]map[target]struct{}, len(request.References))
	for index := range byReference {
		byReference[index] = make(map[string]map[target]struct{})
	}
	err := r.admission.UseMembershipProjectionCut(ctx, cut, func(useCtx context.Context, snapshot TableSnapshot) error {
		return r.withDiscoveryDB(useCtx, request.References[0].Tenant, false, func(db *sql.DB) error {
			query := `SELECT value_type,value_digest,collection,field_id
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE value_digest IN (` + nominationPlaceholders(len(probes)) + `)`
			args := []any{snapshot.MetadataLocation, snapshot.SnapshotID}
			for _, digest := range probes {
				args = append(args, digest)
			}
			rows, queryErr := db.QueryContext(useCtx, query, args...)
			if queryErr != nil {
				return queryErr
			}
			defer rows.Close()
			for rows.Next() {
				var kind, digest, collection, field string
				if queryErr = rows.Scan(&kind, &digest, &collection, &field); queryErr != nil {
					return queryErr
				}
				indices := references[typedDigest{kind, digest}]
				for _, index := range indices {
					if collection == request.References[index].Collection {
						continue
					}
					members := byReference[index][digest]
					if members == nil {
						members = make(map[target]struct{})
						byReference[index][digest] = members
					}
					members[target{collection, field}] = struct{}{}
				}
			}
			return rows.Err()
		})
	})
	if err != nil {
		return nil, nil, err
	}
	candidates := make([]postingNominationRow, 0)
	for index, values := range byReference {
		shared := make(map[target]int64)
		for _, members := range values {
			if len(members) > request.MaxFieldsPerValue {
				truncated[index]++
				continue
			}
			for candidate := range members {
				shared[candidate]++
			}
		}
		ranked := make([]postingNominationRow, 0, len(shared))
		for candidate, count := range shared {
			ranked = append(ranked, postingNominationRow{referenceIndex: index, collection: candidate.collection, field: candidate.field, shared: count})
		}
		sort.Slice(ranked, func(i, j int) bool {
			if ranked[i].shared != ranked[j].shared {
				return ranked[i].shared > ranked[j].shared
			}
			if ranked[i].collection != ranked[j].collection {
				return ranked[i].collection < ranked[j].collection
			}
			return ranked[i].field < ranked[j].field
		})
		if len(ranked) > request.MaxCandidates+1 {
			ranked = ranked[:request.MaxCandidates+1]
		}
		candidates = append(candidates, ranked...)
	}
	return candidates, truncated, nil
}

func (r *FieldValueLakeReader) nominateFromMembershipProjection(ctx context.Context, out fieldvalue.BatchNominationResult,
	referenceCut FieldValueCut, request fieldvalue.BatchNominationRequest, digests [][]string,
	cut MembershipProjectionCut) (fieldvalue.BatchNominationResult, error) {
	coverage, err := membershipCoverageByCollection(cut, referenceCut.Coverage, r.extractor.DigestKeyID)
	if err != nil {
		return fieldvalue.BatchNominationResult{}, err
	}
	out.Method, out.PostingCuts, out.PostingQueries, out.PostingTableScans = fieldvalue.MembershipProjectionVersion, 1, 1, 1
	for index := range out.Results {
		out.Results[index].Method = out.Method
		out.Results[index].PostingCuts = 1
	}
	phaseStarted := time.Now()
	rows, truncated, err := r.scanMembershipNominations(ctx, cut, request, digests)
	observeFieldValueNominationPhase(ctx, FieldValueNominationPhaseEvent{
		Phase: "membership_scan", Success: err == nil, Elapsed: time.Since(phaseStarted),
		References: len(request.References), ProbeValues: len(nominationProbeDigests(digests)),
		CoverageCollections: len(coverage), PostingCuts: 1, Candidates: len(rows),
	})
	if err != nil {
		return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination membership projection scan: %w", err)
	}
	for index, count := range truncated {
		out.Results[index].TruncatedValueGroups = count
	}
	for _, row := range rows {
		if row.referenceIndex < 0 || row.referenceIndex >= len(out.Results) || row.shared < 1 {
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination invalid membership row: %w", ErrEvidence)
		}
		candidateCoverage, allowed := coverage[row.collection]
		if !allowed || row.collection == request.References[row.referenceIndex].Collection {
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination membership collection %q lacks coverage: %w", row.collection, ErrEvidence)
		}
		result := &out.Results[row.referenceIndex]
		result.Candidates = append(result.Candidates, fieldvalue.NominationCandidate{Field: fieldvalue.FieldRef{
			Scope: candidateCoverage.Scope, FieldID: row.field, Type: request.References[row.referenceIndex].Type},
			SharedDistinctValues: row.shared, Source: candidateCoverage})
	}
	for index := range out.Results {
		if len(out.Results[index].Candidates) > request.MaxCandidates {
			out.Results[index].CandidatesTruncated = true
			out.Results[index].Candidates = out.Results[index].Candidates[:request.MaxCandidates]
		}
	}
	return out, nil
}

// Nominate reads the reference domain from its field-hash occurrence cut, then
// probes value-hash posting cuts. It never returns values and never authorizes a
// relationship. Large domains use the lowest tenant-keyed HMAC digests as a
// stable uniform sample; the exact domain size and sampled status stay explicit,
// and every nominated pair still requires full-population exact measurement.
func (r *FieldValueLakeReader) Nominate(ctx context.Context, request fieldvalue.NominationRequest) (fieldvalue.NominationResult, error) {
	batch, err := r.NominateBatch(ctx, fieldvalue.BatchNominationRequest{References: []fieldvalue.FieldRef{request.Reference},
		ExpectedSchema: request.ExpectedSchema, MaxValues: request.MaxValues, MaxFieldsPerValue: request.MaxFieldsPerValue, MaxCandidates: request.MaxCandidates})
	if err != nil {
		return fieldvalue.NominationResult{}, err
	}
	return batch.Results[0], nil
}

// NominateBatch reads several fields from one occurrence snapshot, then probes
// every protected posting snapshot in one DuckDB statement. Fanout is therefore
// global across physical shards rather than independently underestimated inside
// each shard. Results remain hints which require full-population measurement.
func (r *FieldValueLakeReader) NominateBatch(ctx context.Context, request fieldvalue.BatchNominationRequest) (out fieldvalue.BatchNominationResult, resultErr error) {
	return r.nominateBatch(ctx, request, nominationServing)
}

// NominateBatchPostingOracle executes the protected record-posting path even
// when a membership projection is available. It exists for finite qualification
// and migration comparisons, not request serving: the posting path can scan far
// more data than the projection. Both paths read the same exact source domains
// and apply the same fanout, ranking and truncation semantics.
func (r *FieldValueLakeReader) NominateBatchPostingOracle(ctx context.Context, request fieldvalue.BatchNominationRequest) (out fieldvalue.BatchNominationResult, resultErr error) {
	return r.nominateBatch(ctx, request, nominationPostingOracle)
}

// NominateBatchProjectionOracle independently aggregates raw rows from the
// protected membership projection in Go. It is qualification-only and fails if
// a complete current projection is unavailable.
func (r *FieldValueLakeReader) NominateBatchProjectionOracle(ctx context.Context, request fieldvalue.BatchNominationRequest) (out fieldvalue.BatchNominationResult, resultErr error) {
	return r.nominateBatch(ctx, request, nominationProjectionOracle)
}

type nominationMode uint8

const (
	nominationServing nominationMode = iota
	nominationPostingOracle
	nominationProjectionOracle
)

func (r *FieldValueLakeReader) nominateBatch(ctx context.Context, request fieldvalue.BatchNominationRequest, mode nominationMode) (out fieldvalue.BatchNominationResult, resultErr error) {
	if !validBatchNomination(request, r.admission.namespace) {
		return out, fieldvalue.ErrInvalid
	}
	out = fieldvalue.BatchNominationResult{Method: "exact_digest_postings_batch_v1", OccurrenceCuts: 1, OccurrenceQueries: 1,
		Results: make([]fieldvalue.NominationResult, len(request.References))}
	referenceCut, err := r.capture(ctx, request.References[0].Scope)
	if err != nil {
		return fieldvalue.BatchNominationResult{}, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), referenceCut))
	}()
	if request.ExpectedSchema != (jsonprofile.Source{}) {
		observed, valid := fieldValueSchemaSource(referenceCut.Coverage)
		if !valid {
			return fieldvalue.BatchNominationResult{}, ErrEvidence
		}
		if observed != request.ExpectedSchema {
			return fieldvalue.BatchNominationResult{}, fieldvalue.ErrIncompleteCoverage
		}
	}
	phaseStarted := time.Now()
	digests, observed, err := r.scanNominationDomains(ctx, referenceCut, request)
	probeValues := 0
	for _, values := range digests {
		probeValues += len(values)
	}
	observeFieldValueNominationPhase(ctx, FieldValueNominationPhaseEvent{
		Phase: "source_domain", Success: err == nil, Elapsed: time.Since(phaseStarted),
		References: len(request.References), ProbeValues: probeValues,
	})
	if err != nil {
		return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination source domain: %w", err)
	}
	anyValues := false
	for index := range request.References {
		result := fieldvalue.NominationResult{Method: out.Method, Status: "exact", Candidates: []fieldvalue.NominationCandidate{},
			ObservedDistinct: observed[index], ReferenceSource: referenceCut.Coverage}
		if len(digests[index]) > request.MaxValues {
			result.Status = "sampled"
			digests[index] = digests[index][:request.MaxValues]
		}
		result.ExaminedDistinct = int64(len(digests[index]))
		anyValues = anyValues || len(digests[index]) > 0
		out.Results[index] = result
	}
	if !anyValues {
		return out, nil
	}
	if mode != nominationPostingOracle {
		projectionCut, projectionErr := r.admission.CaptureMembershipProjectionCut(ctx, request.References[0].Tenant, r.load)
		if projectionErr == nil {
			defer func() {
				resultErr = errors.Join(resultErr, r.admission.ReleaseMembershipProjectionCut(context.Background(), projectionCut))
			}()
			if mode == nominationProjectionOracle {
				coverage, coverageErr := membershipCoverageByCollection(projectionCut, referenceCut.Coverage, r.extractor.DigestKeyID)
				if coverageErr != nil {
					return fieldvalue.BatchNominationResult{}, coverageErr
				}
				rows, truncated, oracleErr := r.scanMembershipNominationOracle(ctx, projectionCut, request, digests)
				if oracleErr != nil {
					return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination membership projection oracle: %w", oracleErr)
				}
				out.Method, out.PostingCuts, out.PostingQueries, out.PostingTableScans = "membership_projection_go_oracle_v1", 1, 1, 1
				for index := range out.Results {
					out.Results[index].Method = out.Method
					out.Results[index].PostingCuts = 1
					out.Results[index].TruncatedValueGroups = truncated[index]
				}
				for _, row := range rows {
					candidateCoverage, allowed := coverage[row.collection]
					if !allowed || row.referenceIndex < 0 || row.referenceIndex >= len(out.Results) || row.shared < 1 {
						return fieldvalue.BatchNominationResult{}, ErrEvidence
					}
					result := &out.Results[row.referenceIndex]
					result.Candidates = append(result.Candidates, fieldvalue.NominationCandidate{Field: fieldvalue.FieldRef{
						Scope: candidateCoverage.Scope, FieldID: row.field, Type: request.References[row.referenceIndex].Type},
						SharedDistinctValues: row.shared, Source: candidateCoverage})
				}
				for index := range out.Results {
					if len(out.Results[index].Candidates) > request.MaxCandidates {
						out.Results[index].CandidatesTruncated = true
						out.Results[index].Candidates = out.Results[index].Candidates[:request.MaxCandidates]
					}
				}
				return out, nil
			}
			return r.nominateFromMembershipProjection(ctx, out, referenceCut, request, digests, projectionCut)
		}
		if mode == nominationProjectionOracle {
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination membership projection oracle unavailable: %w", projectionErr)
		}
		if !errors.Is(projectionErr, fieldvalue.ErrIncompleteCoverage) && !errors.Is(projectionErr, sql.ErrNoRows) {
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination membership projection: %w", projectionErr)
		}
	}
	phaseStarted = time.Now()
	groups, err := r.postingCoverageGroups(ctx, request.References[0].Tenant)
	coverageCollections := 0
	for _, group := range groups {
		coverageCollections += len(group.coverages)
	}
	observeFieldValueNominationPhase(ctx, FieldValueNominationPhaseEvent{
		Phase: "posting_coverage", Success: err == nil, Elapsed: time.Since(phaseStarted),
		References: len(request.References), ProbeValues: len(nominationProbeDigests(digests)),
		CoverageCollections: coverageCollections,
	})
	if err != nil {
		return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination posting coverage: %w", err)
	}
	coverageByCollection := make(map[string]fieldvalue.Coverage)
	cuts := make([]FieldValueCut, 0, len(groups))
	defer func() {
		for _, cut := range cuts {
			resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), cut))
		}
	}()
	phaseStarted = time.Now()
	for _, group := range groups {
		for collection, coverage := range group.coverages {
			if _, duplicate := coverageByCollection[collection]; duplicate {
				return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination duplicate collection coverage %q: %w", collection, ErrEvidence)
			}
			coverageByCollection[collection] = coverage
		}
		cut, captureErr := r.admission.CaptureFieldValuePostingCut(ctx, group.representative, r.load)
		if captureErr != nil {
			observeFieldValueNominationPhase(ctx, FieldValueNominationPhaseEvent{
				Phase: "posting_cuts", Success: false, Elapsed: time.Since(phaseStarted),
				References: len(request.References), ProbeValues: len(nominationProbeDigests(digests)),
				CoverageCollections: coverageCollections, PostingCuts: len(cuts),
			})
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination capture posting cut %q: %w", group.table, captureErr)
		}
		cuts = append(cuts, cut)
		if cut.Table != group.table || cut.Snapshot.TableUUID != group.uuid || fmtSnapshot(cut.Snapshot.SnapshotID) != group.snapshot {
			observeFieldValueNominationPhase(ctx, FieldValueNominationPhaseEvent{
				Phase: "posting_cuts", Success: false, Elapsed: time.Since(phaseStarted),
				References: len(request.References), ProbeValues: len(nominationProbeDigests(digests)),
				CoverageCollections: coverageCollections, PostingCuts: len(cuts),
			})
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination posting cut changed for %q: %w", group.table, ErrEvidence)
		}
	}
	observeFieldValueNominationPhase(ctx, FieldValueNominationPhaseEvent{
		Phase: "posting_cuts", Success: true, Elapsed: time.Since(phaseStarted),
		References: len(request.References), ProbeValues: len(nominationProbeDigests(digests)),
		CoverageCollections: coverageCollections, PostingCuts: len(cuts),
	})
	out.PostingCuts, out.PostingTableScans = len(cuts), len(cuts)
	for index := range out.Results {
		out.Results[index].PostingCuts = len(cuts)
	}
	if len(cuts) == 0 {
		return out, nil
	}
	out.PostingQueries = 1
	phaseStarted = time.Now()
	rows, truncated, err := r.scanPostingNominations(ctx, cuts, groups, request, digests)
	observeFieldValueNominationPhase(ctx, FieldValueNominationPhaseEvent{
		Phase: "posting_scan", Success: err == nil, Elapsed: time.Since(phaseStarted),
		References: len(request.References), ProbeValues: len(nominationProbeDigests(digests)),
		CoverageCollections: coverageCollections, PostingCuts: len(cuts), Candidates: len(rows),
	})
	if err != nil {
		return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination global posting scan: %w", err)
	}
	for index, count := range truncated {
		out.Results[index].TruncatedValueGroups = count
	}
	for _, row := range rows {
		if row.referenceIndex < 0 || row.referenceIndex >= len(out.Results) || row.shared < 1 {
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination invalid ranked row: %w", ErrEvidence)
		}
		coverage, allowed := coverageByCollection[row.collection]
		if !allowed || row.collection == request.References[row.referenceIndex].Collection {
			return fieldvalue.BatchNominationResult{}, fmt.Errorf("nomination ranked collection %q lacks coverage: %w", row.collection, ErrEvidence)
		}
		result := &out.Results[row.referenceIndex]
		result.Candidates = append(result.Candidates, fieldvalue.NominationCandidate{Field: fieldvalue.FieldRef{
			Scope: coverage.Scope, FieldID: row.field, Type: request.References[row.referenceIndex].Type},
			SharedDistinctValues: row.shared, Source: coverage})
	}
	for index := range out.Results {
		if len(out.Results[index].Candidates) > request.MaxCandidates {
			out.Results[index].CandidatesTruncated = true
			out.Results[index].Candidates = out.Results[index].Candidates[:request.MaxCandidates]
		}
	}
	return out, nil
}

var _ fieldvalue.Nominator = (*FieldValueLakeReader)(nil)
var _ fieldvalue.BatchNominator = (*FieldValueLakeReader)(nil)
