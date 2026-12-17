package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"jsonstorage/internal/fieldvalue"
)

// FieldValueLakeReader is the DuckDB implementation of the engine-neutral
// fieldvalue.Reader. Every read uses the exact Iceberg snapshot named by a
// complete coverage descriptor and is bracketed by durable derived-cut use.
// It never scans latest and never treats missing/incomplete coverage as empty.
type FieldValueLakeReader struct {
	admission *Admission
	open      OpenDB
	load      LoadTableSnapshot
	extractor fieldvalue.Extractor
	// postingBuckets is the native Iceberg bucket(value_digest) count for the
	// posting generation. A zero value preserves the compatibility path for
	// callers which do not own the physical layout.
	postingBuckets  int
	discoveryEngine *QueryReader
}

func NewFieldValueLakeReader(a *Admission, open OpenDB, load LoadTableSnapshot, postingBuckets ...int) (*FieldValueLakeReader, error) {
	if a == nil || open == nil || load == nil || len(postingBuckets) > 1 {
		return nil, fieldvalue.ErrInvalid
	}
	buckets := 0
	if len(postingBuckets) == 1 {
		buckets = postingBuckets[0]
		if buckets < 1 || buckets > 1024 {
			return nil, fieldvalue.ErrInvalid
		}
	}
	var secret []byte
	if err := a.control.QueryRow(`SELECT secret FROM lake_admission.policy WHERE namespace=$1`, a.namespace).Scan(&secret); err != nil || len(secret) != 32 {
		return nil, errors.Join(ErrEvidence, err)
	}
	extractor := fieldvalue.Extractor{DigestKeyID: "admission-hmac-sha256:" + hashString(string(secret)), DigestKey: secret}
	return &FieldValueLakeReader{admission: a, open: open, load: load, extractor: extractor, postingBuckets: buckets}, nil
}

func (r *FieldValueLakeReader) DigestKeyID() string { return r.extractor.DigestKeyID }

func (r *FieldValueLakeReader) EqualityDigest(tenant, kind, canonical string) (string, error) {
	return r.extractor.EqualityDigest(tenant, kind, canonical)
}

func (r *FieldValueLakeReader) capture(ctx context.Context, scope fieldvalue.Scope) (FieldValueCut, error) {
	if !scope.Valid() || scope.Namespace != r.admission.namespace {
		return FieldValueCut{}, fieldvalue.ErrInvalid
	}
	return r.admission.CaptureFieldValueCut(ctx, scope, r.load)
}

func (r *FieldValueLakeReader) Coverage(ctx context.Context, scope fieldvalue.Scope) (coverage fieldvalue.Coverage, resultErr error) {
	cut, err := r.capture(ctx, scope)
	if err != nil {
		return coverage, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), cut))
	}()
	return cut.Coverage, nil
}

func fieldValueScanCTEs(prefix string) string {
	return fmt.Sprintf(`%[1]s_raw AS MATERIALIZED (
	 SELECT record_id,occurrence_count,(canonical_value IS NOT NULL) has_canonical,
	        value_digest equality_value,known_noise
 FROM iceberg_scan(?,snapshot_from_id:=?)
 WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type=?
), %[1]s_members AS MATERIALIZED (
	 SELECT equality_value,record_id,sum(occurrence_count)::BIGINT occurrence_count,bool_or(known_noise) known_noise
	 FROM %[1]s_raw GROUP BY equality_value,record_id
), %[1]s_values AS MATERIALIZED (
	 SELECT equality_value,count(*)::BIGINT multiplicity,bool_or(known_noise) known_noise
 FROM %[1]s_members GROUP BY equality_value
)`, prefix)
}

func fieldValueScanArgs(snapshot TableSnapshot, field fieldvalue.FieldRef) []any {
	return []any{snapshot.MetadataLocation, snapshot.SnapshotID, field.Tenant, field.Namespace,
		field.Collection, field.FieldID, field.Type}
}

func (r *FieldValueLakeReader) withCut(ctx context.Context, cut FieldValueCut, read func(context.Context, *sql.DB, TableSnapshot) error) error {
	if cut.Coverage.DigestKeyID != r.extractor.DigestKeyID {
		return fieldvalue.ErrIncompleteCoverage
	}
	return r.admission.UseFieldValueCut(ctx, cut, func(useCtx context.Context, snapshot TableSnapshot) error {
		db, err := r.open(useCtx)
		if err != nil {
			return err
		}
		defer db.Close()
		return read(useCtx, db, snapshot)
	})
}

func (r *FieldValueLakeReader) Statistics(ctx context.Context, field fieldvalue.FieldRef) (out fieldvalue.FieldStatistics, resultErr error) {
	if !field.Valid() {
		return out, fieldvalue.ErrInvalid
	}
	cut, err := r.capture(ctx, field.Scope)
	if err != nil {
		return out, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), cut))
	}()
	var keyed, occurrences, memberships, distinct, maxMultiplicity, digestRows int64
	err = r.withCut(ctx, cut, func(readCtx context.Context, db *sql.DB, snapshot TableSnapshot) error {
		query := `WITH ` + fieldValueScanCTEs("f") + `
SELECT (SELECT count(DISTINCT record_id) FROM f_members),
       (SELECT coalesce(sum(occurrence_count),0)::BIGINT FROM f_members),
       (SELECT count(*) FROM f_members),(SELECT count(*) FROM f_values),
       (SELECT coalesce(max(multiplicity),0)::BIGINT FROM f_values),
       (SELECT count(*) FROM f_raw WHERE NOT has_canonical)`
		return db.QueryRowContext(readCtx, query, fieldValueScanArgs(snapshot, field)...).
			Scan(&keyed, &occurrences, &memberships, &distinct, &maxMultiplicity, &digestRows)
	})
	if err != nil {
		return out, err
	}
	// Digest equality is stable when deployments change canonical-value
	// retention. Coverage binds the tenant-scoped digest key, so mixed retention
	// cannot split one logical value into two equality domains.
	method := "exact_digest_v1"
	out = fieldvalue.FieldStatistics{Field: field, Method: method, TotalRecords: cut.Coverage.IndexedRecords,
		KeyedRecords: keyed, Occurrences: occurrences, Memberships: memberships,
		DistinctValues: distinct, MaxMultiplicity: maxMultiplicity, Source: cut.Coverage}
	return out, nil
}

func (r *FieldValueLakeReader) withPair(ctx context.Context, left, right fieldvalue.FieldRef,
	read func(context.Context, *sql.DB, TableSnapshot, TableSnapshot) error) (leftCut, rightCut FieldValueCut, resultErr error) {
	leftCut, err := r.capture(ctx, left.Scope)
	if err != nil {
		return leftCut, rightCut, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), leftCut))
	}()
	rightCut, err = r.capture(ctx, right.Scope)
	if err != nil {
		return leftCut, rightCut, err
	}
	if leftCut.Coverage.DigestKeyID != r.extractor.DigestKeyID || rightCut.Coverage.DigestKeyID != r.extractor.DigestKeyID {
		return leftCut, rightCut, fieldvalue.ErrIncompleteCoverage
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), rightCut))
	}()
	err = r.admission.UseFieldValueCut(ctx, leftCut, func(useCtx context.Context, leftSnapshot TableSnapshot) error {
		return r.admission.UseFieldValueCut(useCtx, rightCut, func(pairCtx context.Context, rightSnapshot TableSnapshot) error {
			db, openErr := r.open(pairCtx)
			if openErr != nil {
				return openErr
			}
			defer db.Close()
			return read(pairCtx, db, leftSnapshot, rightSnapshot)
		})
	})
	return leftCut, rightCut, err
}

func (r *FieldValueLakeReader) withPostingPair(ctx context.Context, left, right fieldvalue.FieldRef,
	read func(context.Context, *sql.DB, TableSnapshot, TableSnapshot) error) (leftCut, rightCut FieldValueCut, resultErr error) {
	leftCut, err := r.admission.CaptureFieldValuePostingCut(ctx, left.Scope, r.load)
	if err != nil {
		return leftCut, rightCut, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), leftCut))
	}()
	rightCut, err = r.admission.CaptureFieldValuePostingCut(ctx, right.Scope, r.load)
	if err != nil {
		return leftCut, rightCut, err
	}
	if leftCut.Coverage.DigestKeyID != r.extractor.DigestKeyID || rightCut.Coverage.DigestKeyID != r.extractor.DigestKeyID {
		return leftCut, rightCut, fieldvalue.ErrIncompleteCoverage
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), rightCut))
	}()
	err = r.admission.UseFieldValueCut(ctx, leftCut, func(useCtx context.Context, leftSnapshot TableSnapshot) error {
		return r.admission.UseFieldValueCut(useCtx, rightCut, func(pairCtx context.Context, rightSnapshot TableSnapshot) error {
			db, openErr := r.open(pairCtx)
			if openErr != nil {
				return openErr
			}
			defer db.Close()
			return read(pairCtx, db, leftSnapshot, rightSnapshot)
		})
	})
	return leftCut, rightCut, err
}

func validFieldValuePair(left, right fieldvalue.FieldRef) bool {
	return left.Valid() && right.Valid() && left.Tenant == right.Tenant && left.Type == right.Type
}

func (r *FieldValueLakeReader) Probe(ctx context.Context, request fieldvalue.ProbeRequest) (out fieldvalue.ProbeResult, resultErr error) {
	if !validFieldValuePair(request.Reference, request.Target) || request.MaxValues < 1 || request.MaxValues > 4096 {
		return out, fieldvalue.ErrInvalid
	}
	var observed, matched, leftDigest, rightDigest int64
	leftCut, rightCut, err := r.withPair(ctx, request.Reference, request.Target,
		func(readCtx context.Context, db *sql.DB, leftSnapshot, rightSnapshot TableSnapshot) error {
			query := `WITH ` + fieldValueScanCTEs("l") + `,` + fieldValueScanCTEs("r") + `,
probe_domain AS MATERIALIZED (SELECT equality_value FROM l_values LIMIT ?),
probe_matches AS (SELECT p.equality_value FROM probe_domain p JOIN r_values r
 ON r.equality_value=p.equality_value)
SELECT (SELECT count(*) FROM probe_domain),(SELECT count(*) FROM probe_matches),
       (SELECT count(*) FROM l_raw WHERE NOT has_canonical),
       (SELECT count(*) FROM r_raw WHERE NOT has_canonical)`
			args := append(fieldValueScanArgs(leftSnapshot, request.Reference), fieldValueScanArgs(rightSnapshot, request.Target)...)
			args = append(args, request.MaxValues+1)
			return db.QueryRowContext(readCtx, query, args...).Scan(&observed, &matched, &leftDigest, &rightDigest)
		})
	if err != nil {
		return out, err
	}
	method := "exact_digest_v1"
	out = fieldvalue.ProbeResult{Method: method, Status: "exact", ObservedDistinct: observed,
		ReferenceSource: leftCut.Coverage, TargetSource: rightCut.Coverage}
	if observed > int64(request.MaxValues) {
		out.Status = "domain_limit_exceeded"
		return out, nil
	}
	out.ReferenceDistinct, out.MatchedDistinct = &observed, &matched
	return out, nil
}

func (r *FieldValueLakeReader) Measure(ctx context.Context, request fieldvalue.PairRequest) (out fieldvalue.PairMeasurement, resultErr error) {
	if !validFieldValuePair(request.Left, request.Right) {
		return out, fieldvalue.ErrInvalid
	}
	if summary, summaryErr := r.measureCountSummaryPair(ctx, request); summaryErr == nil {
		return summary, nil
	} else if !errors.Is(summaryErr, fieldvalue.ErrIncompleteCoverage) {
		return fieldvalue.PairMeasurement{}, summaryErr
	}
	postingComplete := func(field fieldvalue.FieldRef, explicit bool) bool {
		return field.Type == fieldvalue.TypeInteger || field.Type == fieldvalue.TypeString && explicit
	}
	if postingComplete(request.Left, request.LeftPostingComplete) && postingComplete(request.Right, request.RightPostingComplete) {
		return r.measurePostingPair(ctx, request)
	}
	var leftDigest, rightDigest int64
	leftCut, rightCut, err := r.withPair(ctx, request.Left, request.Right,
		func(readCtx context.Context, db *sql.DB, leftSnapshot, rightSnapshot TableSnapshot) error {
			query := `WITH ` + fieldValueScanCTEs("l") + `,` + fieldValueScanCTEs("r") + `,
matches AS MATERIALIZED (
	SELECT l.equality_value,l.multiplicity left_n,r.multiplicity right_n,(l.known_noise OR r.known_noise) known_noise
	FROM l_values l JOIN r_values r USING(equality_value)
), noise AS MATERIALIZED (
 SELECT count(*)::BIGINT distinct_values,coalesce(sum(left_n),0)::BIGINT left_memberships,
        coalesce(sum(right_n),0)::BIGINT right_memberships,
        coalesce(sum(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR join_pairs
	FROM matches WHERE known_noise
)
SELECT
 (SELECT count(DISTINCT record_id) FROM l_members),(SELECT coalesce(sum(occurrence_count),0)::BIGINT FROM l_members),
 (SELECT count(*) FROM l_members),(SELECT count(*) FROM l_values),(SELECT count(*) FROM l_values WHERE multiplicity>1),
 (SELECT coalesce(max(multiplicity),0)::BIGINT FROM l_values),
 (SELECT count(DISTINCT m.record_id) FROM l_members m JOIN matches k USING(equality_value)),
 (SELECT count(*) FROM l_members m JOIN matches k USING(equality_value)),
 (SELECT count(DISTINCT record_id) FROM r_members),(SELECT coalesce(sum(occurrence_count),0)::BIGINT FROM r_members),
 (SELECT count(*) FROM r_members),(SELECT count(*) FROM r_values),(SELECT count(*) FROM r_values WHERE multiplicity>1),
 (SELECT coalesce(max(multiplicity),0)::BIGINT FROM r_values),
 (SELECT count(DISTINCT m.record_id) FROM r_members m JOIN matches k USING(equality_value)),
 (SELECT count(*) FROM r_members m JOIN matches k USING(equality_value)),
 (SELECT count(*) FROM matches),
 (SELECT coalesce(sum(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR FROM matches),
 (SELECT coalesce(max(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR FROM matches),
 (SELECT coalesce(max(right_n),0)::BIGINT FROM matches),(SELECT coalesce(max(left_n),0)::BIGINT FROM matches),
	(SELECT count(*) FROM l_raw WHERE NOT has_canonical),(SELECT count(*) FROM r_raw WHERE NOT has_canonical),
	(SELECT distinct_values FROM noise),(SELECT left_memberships FROM noise),
	(SELECT right_memberships FROM noise),(SELECT join_pairs FROM noise)`
			args := append(fieldValueScanArgs(leftSnapshot, request.Left), fieldValueScanArgs(rightSnapshot, request.Right)...)
			out.KnownNoise = &fieldvalue.NoiseMeasurement{Version: fieldvalue.NoiseVersion}
			return db.QueryRowContext(readCtx, query, args...).Scan(
				&out.Left.KeyedRecords, &out.Left.Occurrences, &out.Left.Memberships, &out.Left.DistinctValues, &out.Left.DuplicateValues, &out.Left.MaxMultiplicity,
				&out.Left.MatchedRecords, &out.Left.MatchedMemberships,
				&out.Right.KeyedRecords, &out.Right.Occurrences, &out.Right.Memberships, &out.Right.DistinctValues, &out.Right.DuplicateValues, &out.Right.MaxMultiplicity,
				&out.Right.MatchedRecords, &out.Right.MatchedMemberships,
				&out.MatchedDistinctValues, &out.JoinPairs, &out.MaxKeyJoinPairs, &out.MaxMatchesPerLeft, &out.MaxMatchesPerRight,
				&leftDigest, &rightDigest, &out.KnownNoise.DistinctValues, &out.KnownNoise.LeftMemberships,
				&out.KnownNoise.RightMemberships, &out.KnownNoise.JoinPairs)
		})
	if err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	out.Method = "exact_digest_v1"
	out.Left.TotalRecords, out.Right.TotalRecords = leftCut.Coverage.IndexedRecords, rightCut.Coverage.IndexedRecords
	out.LeftSource, out.RightSource = leftCut.Coverage, rightCut.Coverage
	if err = out.Validate(); err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	return out, nil
}

func countSummarySource(projection fieldvalue.CountSummaryProjection, field fieldvalue.FieldRef) (fieldvalue.CountSummarySource, error) {
	for _, source := range projection.Sources {
		if source.Coverage.Scope == field.Scope {
			return source, nil
		}
	}
	return fieldvalue.CountSummarySource{}, fieldvalue.ErrIncompleteCoverage
}

// measureCountSummaryPair reduces ordinary exact validation to two small,
// field-filtered summary scans. A partial repeated-domain match is the one shape
// whose distinct parent count cannot be recovered from aggregate counts; only
// that side performs a targeted lookup against the exact protected occurrence
// cut named by the summary source proof.
func (r *FieldValueLakeReader) measureCountSummaryPair(ctx context.Context, request fieldvalue.PairRequest) (out fieldvalue.PairMeasurement, resultErr error) {
	cut, err := r.admission.CaptureCountSummaryProjectionCut(ctx, request.Left.Tenant, r.load)
	if err != nil {
		return out, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.admission.ReleaseCountSummaryProjectionCut(context.Background(), cut))
	}()
	leftSummarySource, err := r.admission.CountSummaryProjectionSource(ctx, cut, request.Left)
	if err != nil {
		return out, err
	}
	rightSummarySource, err := r.admission.CountSummaryProjectionSource(ctx, cut, request.Right)
	if err != nil {
		return out, err
	}
	var leftMaxValues, rightMaxValues, mixedNoise int64
	err = r.admission.UseCountSummaryProjectionCut(ctx, cut, func(readCtx context.Context, valuesSnapshot, fieldsSnapshot TableSnapshot) error {
		db, openErr := r.open(readCtx)
		if openErr != nil {
			return openErr
		}
		defer db.Close()
		query := `WITH requested(side,collection,field_id,value_type) AS (VALUES
(0,?,?,?),(1,?,?,?)),
fields AS MATERIALIZED (
 SELECT q.side,f.* FROM iceberg_scan(?,snapshot_from_id:=?) f JOIN requested q
 ON f.collection=q.collection AND f.field_id=q.field_id AND f.value_type=q.value_type
 WHERE f.tenant=? AND f.namespace=? AND f.digest_key_id=?
), values AS MATERIALIZED (
 SELECT q.side,v.* FROM iceberg_scan(?,snapshot_from_id:=?) v JOIN requested q
 ON v.collection=q.collection AND v.field_id=q.field_id AND v.value_type=q.value_type
 WHERE v.tenant=? AND v.namespace=? AND v.digest_key_id=?
), l AS MATERIALIZED (SELECT * FROM values WHERE side=0),
r AS MATERIALIZED (SELECT * FROM values WHERE side=1),
matches AS MATERIALIZED (
 SELECT l.value_digest,l.memberships left_n,r.memberships right_n,l.known_noise left_noise,r.known_noise right_noise
 FROM l JOIN r USING(value_digest)
), noise AS MATERIALIZED (
 SELECT count(*)::BIGINT distinct_values,coalesce(sum(left_n),0)::BIGINT left_memberships,
 coalesce(sum(right_n),0)::BIGINT right_memberships,
 coalesce(sum(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR join_pairs
 FROM matches WHERE left_noise OR right_noise
)
SELECT
 (SELECT keyed_records FROM fields WHERE side=0),(SELECT occurrences FROM fields WHERE side=0),
 (SELECT memberships FROM fields WHERE side=0),(SELECT distinct_values FROM fields WHERE side=0),
 (SELECT duplicate_values FROM fields WHERE side=0),(SELECT max_multiplicity FROM fields WHERE side=0),
 (SELECT max_values_per_record FROM fields WHERE side=0),
 (SELECT coalesce(sum(left_n),0)::BIGINT FROM matches),
 (SELECT keyed_records FROM fields WHERE side=1),(SELECT occurrences FROM fields WHERE side=1),
 (SELECT memberships FROM fields WHERE side=1),(SELECT distinct_values FROM fields WHERE side=1),
 (SELECT duplicate_values FROM fields WHERE side=1),(SELECT max_multiplicity FROM fields WHERE side=1),
 (SELECT max_values_per_record FROM fields WHERE side=1),
 (SELECT coalesce(sum(right_n),0)::BIGINT FROM matches),
 (SELECT count(*)::BIGINT FROM matches),
 (SELECT coalesce(sum(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR FROM matches),
 (SELECT coalesce(max(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR FROM matches),
 (SELECT coalesce(max(right_n),0)::BIGINT FROM matches),(SELECT coalesce(max(left_n),0)::BIGINT FROM matches),
 (SELECT count(*)::BIGINT FROM matches WHERE left_noise<>right_noise),
 (SELECT distinct_values FROM noise),(SELECT left_memberships FROM noise),
 (SELECT right_memberships FROM noise),(SELECT join_pairs FROM noise)`
		args := []any{request.Left.Collection, request.Left.FieldID, request.Left.Type,
			request.Right.Collection, request.Right.FieldID, request.Right.Type,
			fieldsSnapshot.MetadataLocation, fieldsSnapshot.SnapshotID, request.Left.Tenant,
			request.Left.Namespace, cut.Published.Projection.DigestKeyID,
			valuesSnapshot.MetadataLocation, valuesSnapshot.SnapshotID, request.Left.Tenant,
			request.Left.Namespace, cut.Published.Projection.DigestKeyID}
		out.KnownNoise = &fieldvalue.NoiseMeasurement{Version: fieldvalue.NoiseVersion}
		return db.QueryRowContext(readCtx, query, args...).Scan(
			&out.Left.KeyedRecords, &out.Left.Occurrences, &out.Left.Memberships, &out.Left.DistinctValues,
			&out.Left.DuplicateValues, &out.Left.MaxMultiplicity, &leftMaxValues, &out.Left.MatchedMemberships,
			&out.Right.KeyedRecords, &out.Right.Occurrences, &out.Right.Memberships, &out.Right.DistinctValues,
			&out.Right.DuplicateValues, &out.Right.MaxMultiplicity, &rightMaxValues, &out.Right.MatchedMemberships,
			&out.MatchedDistinctValues, &out.JoinPairs, &out.MaxKeyJoinPairs, &out.MaxMatchesPerLeft,
			&out.MaxMatchesPerRight, &mixedNoise, &out.KnownNoise.DistinctValues,
			&out.KnownNoise.LeftMemberships, &out.KnownNoise.RightMemberships, &out.KnownNoise.JoinPairs)
	})
	if err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	if mixedNoise != 0 {
		return fieldvalue.PairMeasurement{}, ErrEvidence
	}
	assignMatched := func(population *fieldvalue.Population, maxValues int64) bool {
		if population.MatchedMemberships == 0 {
			return true
		}
		if population.MatchedMemberships == population.Memberships {
			population.MatchedRecords = population.KeyedRecords
			return true
		}
		if maxValues <= 1 {
			population.MatchedRecords = population.MatchedMemberships
			return true
		}
		return false
	}
	leftLookup := !assignMatched(&out.Left, leftMaxValues)
	rightLookup := !assignMatched(&out.Right, rightMaxValues)
	if leftLookup || rightLookup {
		leftParents, rightParents, lookupErr := r.measureCountSummaryMatchedParents(ctx, cut, request,
			leftSummarySource, rightSummarySource, leftLookup, rightLookup)
		if lookupErr != nil {
			return fieldvalue.PairMeasurement{}, lookupErr
		}
		if leftLookup {
			out.Left.MatchedRecords = leftParents
		}
		if rightLookup {
			out.Right.MatchedRecords = rightParents
		}
	}
	out.Method, out.LeftSource, out.RightSource = "exact_digest_v1", leftSummarySource.Coverage, rightSummarySource.Coverage
	out.Left.TotalRecords, out.Right.TotalRecords = leftSummarySource.Coverage.IndexedRecords, rightSummarySource.Coverage.IndexedRecords
	if request.Left.Type != fieldvalue.TypeString {
		out.KnownNoise = nil
	}
	if err = out.Validate(); err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	return out, nil
}

func sameCountSummaryCoverage(left, right fieldvalue.Coverage) bool {
	return left.Scope == right.Scope && left.Source == right.Source && left.Status == right.Status &&
		left.ExpectedRecords == right.ExpectedRecords && left.IndexedRecords == right.IndexedRecords &&
		left.Extraction == right.Extraction && left.Normalization == right.Normalization &&
		left.DigestKeyID == right.DigestKeyID && len(left.IncompleteReasons) == 0 && len(right.IncompleteReasons) == 0
}

func countSummaryOccurrenceCutMatches(cut FieldValueCut, source fieldvalue.CountSummarySource) bool {
	if !cut.Valid() || !sameCountSummaryCoverage(cut.Coverage, source.Coverage) ||
		cut.Snapshot.TableUUID != source.Occurrences.TableUUID {
		return false
	}
	if source.ContentRevision != "" {
		return cut.contentRevision == source.ContentRevision
	}
	return cut.contentRevision == "" && fmtSnapshot(cut.Snapshot.SnapshotID) == source.Occurrences.Snapshot
}

// measureCountSummaryMatchedParents resolves only the information compact
// counts cannot contain: distinct parents on a partial repeated side. The
// summary values snapshot supplies the matched typed-digest set; the occurrence
// scan is source-fenced and field-filtered, and no other field totals are read
// from the record-level sidecar.
func (r *FieldValueLakeReader) measureCountSummaryMatchedParents(ctx context.Context, summaryCut CountSummaryProjectionCut,
	request fieldvalue.PairRequest, leftSource, rightSource fieldvalue.CountSummarySource,
	leftNeeded, rightNeeded bool) (leftParents, rightParents int64, resultErr error) {
	if !leftNeeded && !rightNeeded {
		return 0, 0, nil
	}
	var leftCut, rightCut FieldValueCut
	var err error
	if leftNeeded {
		leftCut, err = r.capture(ctx, request.Left.Scope)
		if err != nil {
			return 0, 0, err
		}
		defer func() {
			resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), leftCut))
		}()
		if !countSummaryOccurrenceCutMatches(leftCut, leftSource) {
			return 0, 0, fieldvalue.ErrIncompleteCoverage
		}
	}
	if rightNeeded {
		rightCut, err = r.capture(ctx, request.Right.Scope)
		if err != nil {
			return 0, 0, err
		}
		defer func() {
			resultErr = errors.Join(resultErr, r.admission.ReleaseFieldValueCut(context.Background(), rightCut))
		}()
		if !countSummaryOccurrenceCutMatches(rightCut, rightSource) {
			return 0, 0, fieldvalue.ErrIncompleteCoverage
		}
	}

	read := func(readCtx context.Context, valuesSnapshot TableSnapshot, leftSnapshot, rightSnapshot *TableSnapshot) error {
		db, openErr := r.open(readCtx)
		if openErr != nil {
			return openErr
		}
		defer db.Close()
		query := `WITH l AS MATERIALIZED (
 SELECT value_digest FROM iceberg_scan(?,snapshot_from_id:=?)
 WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type=? AND digest_key_id=?
), r AS MATERIALIZED (
 SELECT value_digest FROM iceberg_scan(?,snapshot_from_id:=?)
 WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type=? AND digest_key_id=?
), matches AS MATERIALIZED (SELECT l.value_digest FROM l JOIN r USING(value_digest))
SELECT `
		args := []any{valuesSnapshot.MetadataLocation, valuesSnapshot.SnapshotID, request.Left.Tenant,
			request.Left.Namespace, request.Left.Collection, request.Left.FieldID, request.Left.Type,
			summaryCut.Published.Projection.DigestKeyID, valuesSnapshot.MetadataLocation, valuesSnapshot.SnapshotID,
			request.Right.Tenant, request.Right.Namespace, request.Right.Collection, request.Right.FieldID,
			request.Right.Type, summaryCut.Published.Projection.DigestKeyID}
		parentExpression := func(snapshot *TableSnapshot, field fieldvalue.FieldRef) string {
			if snapshot == nil {
				args = append(args, int64(0))
				return `?::BIGINT`
			}
			args = append(args, snapshot.MetadataLocation, snapshot.SnapshotID, field.Tenant, field.Namespace,
				field.Collection, field.FieldID, field.Type, summaryCut.Published.Projection.DigestKeyID)
			return `(SELECT count(DISTINCT occurrence.record_id)::BIGINT
 FROM iceberg_scan(?,snapshot_from_id:=?) occurrence JOIN matches USING(value_digest)
 WHERE occurrence.tenant=? AND occurrence.namespace=? AND occurrence.collection=?
 AND occurrence.field_id=? AND occurrence.value_type=? AND occurrence.digest_key_id=?)`
		}
		query += parentExpression(leftSnapshot, request.Left) + `,` + parentExpression(rightSnapshot, request.Right)
		return db.QueryRowContext(readCtx, query, args...).Scan(&leftParents, &rightParents)
	}

	useErr := r.admission.UseCountSummaryProjectionCut(ctx, summaryCut,
		func(summaryCtx context.Context, valuesSnapshot, _ TableSnapshot) error {
			if leftNeeded {
				return r.admission.UseFieldValueCut(summaryCtx, leftCut, func(leftCtx context.Context, leftSnapshot TableSnapshot) error {
					if rightNeeded {
						return r.admission.UseFieldValueCut(leftCtx, rightCut, func(rightCtx context.Context, rightSnapshot TableSnapshot) error {
							return read(rightCtx, valuesSnapshot, &leftSnapshot, &rightSnapshot)
						})
					}
					return read(leftCtx, valuesSnapshot, &leftSnapshot, nil)
				})
			}
			return r.admission.UseFieldValueCut(summaryCtx, rightCut, func(rightCtx context.Context, rightSnapshot TableSnapshot) error {
				return read(rightCtx, valuesSnapshot, nil, &rightSnapshot)
			})
		})
	return leftParents, rightParents, useErr
}

func postingPairScan(snapshot TableSnapshot, field fieldvalue.FieldRef) (string, []any) {
	return `SELECT record_id,occurrence_count,value_digest
FROM iceberg_scan(?,snapshot_from_id:=?)
WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type=?`,
		fieldValueScanArgs(snapshot, field)
}

// measurePostingPair uses the per-record/value sidecar only after the caller has
// proved that it contains the complete field population. It aggregates directly
// to one row per digest and never materializes the potentially hundred-million-
// row occurrence or posting membership set. Exact record counts use bounded
// DISTINCT state; a second scan is needed only when the matched digest set is a
// strict subset of a side's domain.
func (r *FieldValueLakeReader) measurePostingPair(ctx context.Context, request fieldvalue.PairRequest) (out fieldvalue.PairMeasurement, resultErr error) {
	leftCut, rightCut, err := r.withPostingPair(ctx, request.Left, request.Right,
		func(readCtx context.Context, db *sql.DB, leftSnapshot, rightSnapshot TableSnapshot) error {
			leftSQL, leftArgs := postingPairScan(leftSnapshot, request.Left)
			rightSQL, rightArgs := postingPairScan(rightSnapshot, request.Right)
			for _, statement := range []struct {
				name string
				sql  string
				args []any
			}{{"l_values", leftSQL, leftArgs}, {"r_values", rightSQL, rightArgs}} {
				query := `CREATE TEMP TABLE ` + statement.name + ` AS
SELECT value_digest,count(*)::BIGINT multiplicity,sum(occurrence_count)::BIGINT occurrences
FROM (` + statement.sql + `) source GROUP BY value_digest`
				if _, execErr := db.ExecContext(readCtx, query, statement.args...); execErr != nil {
					return execErr
				}
			}
			if _, execErr := db.ExecContext(readCtx, `CREATE TEMP TABLE matches AS
SELECT l.value_digest,l.multiplicity left_n,r.multiplicity right_n
FROM l_values l JOIN r_values r USING(value_digest)`); execErr != nil {
				return execErr
			}
			readPopulation := func(scan string, args []any, values string, side *fieldvalue.Population) error {
				query := `SELECT
 (SELECT count(DISTINCT record_id) FROM (` + scan + `) source),
 (SELECT coalesce(sum(occurrences),0)::BIGINT FROM ` + values + `),
 (SELECT coalesce(sum(multiplicity),0)::BIGINT FROM ` + values + `),
 (SELECT count(*) FROM ` + values + `),
 (SELECT count(*) FROM ` + values + ` WHERE multiplicity>1),
 (SELECT coalesce(max(multiplicity),0)::BIGINT FROM ` + values + `)`
				return db.QueryRowContext(readCtx, query, args...).Scan(&side.KeyedRecords, &side.Occurrences,
					&side.Memberships, &side.DistinctValues, &side.DuplicateValues, &side.MaxMultiplicity)
			}
			if readErr := readPopulation(leftSQL, leftArgs, "l_values", &out.Left); readErr != nil {
				return readErr
			}
			if readErr := readPopulation(rightSQL, rightArgs, "r_values", &out.Right); readErr != nil {
				return readErr
			}
			readMatched := func(scan string, args []any, values string, side *fieldvalue.Population) error {
				var matchedDistinct int64
				if scanErr := db.QueryRowContext(readCtx, `SELECT count(*) FROM `+values+` v JOIN matches m USING(value_digest)`).Scan(&matchedDistinct); scanErr != nil {
					return scanErr
				}
				if matchedDistinct == side.DistinctValues {
					side.MatchedRecords = side.KeyedRecords
				} else if matchedDistinct > 0 {
					query := `SELECT count(DISTINCT record_id) FROM (` + scan + `) source
WHERE value_digest IN (SELECT value_digest FROM matches)`
					if scanErr := db.QueryRowContext(readCtx, query, args...).Scan(&side.MatchedRecords); scanErr != nil {
						return scanErr
					}
				}
				return db.QueryRowContext(readCtx, `SELECT coalesce(sum(multiplicity),0)::BIGINT
FROM `+values+` v JOIN matches m USING(value_digest)`).Scan(&side.MatchedMemberships)
			}
			if readErr := readMatched(leftSQL, leftArgs, "l_values", &out.Left); readErr != nil {
				return readErr
			}
			if readErr := readMatched(rightSQL, rightArgs, "r_values", &out.Right); readErr != nil {
				return readErr
			}
			return db.QueryRowContext(readCtx, `SELECT count(*)::BIGINT,
 coalesce(sum(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR,
 coalesce(max(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR,
 coalesce(max(right_n),0)::BIGINT,coalesce(max(left_n),0)::BIGINT FROM matches`).Scan(
				&out.MatchedDistinctValues, &out.JoinPairs, &out.MaxKeyJoinPairs,
				&out.MaxMatchesPerLeft, &out.MaxMatchesPerRight)
		})
	if err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	// Physical source selection does not change the engine-neutral equality
	// method or the evidence contract.
	out.Method = "exact_digest_v1"
	out.Left.TotalRecords, out.Right.TotalRecords = leftCut.Coverage.IndexedRecords, rightCut.Coverage.IndexedRecords
	out.LeftSource, out.RightSource = leftCut.Coverage, rightCut.Coverage
	if request.Left.Type == fieldvalue.TypeString {
		out.KnownNoise = &fieldvalue.NoiseMeasurement{Version: fieldvalue.NoiseVersion, JoinPairs: "0"}
	}
	if err = out.Validate(); err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	return out, nil
}

func validCompoundRequest(request fieldvalue.CompoundRequest) bool {
	if len(request.Left) < 2 || len(request.Left) > 4 || len(request.Left) != len(request.Right) {
		return false
	}
	leftScope, rightScope := request.Left[0].Scope, request.Right[0].Scope
	if leftScope == rightScope || leftScope.Tenant != rightScope.Tenant || leftScope.Namespace != rightScope.Namespace {
		return false
	}
	leftSeen, rightSeen := map[string]bool{}, map[string]bool{}
	for i := range request.Left {
		left, right := request.Left[i], request.Right[i]
		if !validFieldValuePair(left, right) || left.Scope != leftScope || right.Scope != rightScope ||
			leftSeen[left.FieldID] || rightSeen[right.FieldID] {
			return false
		}
		switch left.Type {
		case fieldvalue.TypeString, fieldvalue.TypeInteger, fieldvalue.TypeBoolean:
		default:
			return false
		}
		leftSeen[left.FieldID], rightSeen[right.FieldID] = true, true
	}
	return true
}

func compoundSideCTEs(prefix string, snapshot TableSnapshot, fields []fieldvalue.FieldRef) ([]string, []any) {
	ctes := make([]string, 0, len(fields)+3)
	first := fields[0]
	args := []any{snapshot.MetadataLocation, snapshot.SnapshotID, first.Tenant, first.Namespace, first.Collection}
	filters := make([]string, len(fields))
	for i, field := range fields {
		filters[i] = "(field_id=? AND value_type=?)"
		args = append(args, field.FieldID, field.Type)
	}
	ctes = append(ctes, prefix+`_raw AS MATERIALIZED (
 SELECT record_id,field_id,value_digest equality_value
 FROM iceberg_scan(?,snapshot_from_id:=?)
 WHERE tenant=? AND namespace=? AND collection=? AND (`+strings.Join(filters, " OR ")+`)
)`, prefix+`_grouped AS MATERIALIZED (
 SELECT record_id,field_id,equality_value FROM `+prefix+`_raw
 GROUP BY record_id,field_id,equality_value
)`)
	keys, selects := make([]string, len(fields)), []string{prefix + "0.record_id"}
	from := prefix + "0 " + prefix + "0"
	for i, field := range fields {
		name := fmt.Sprintf("%s%d", prefix, i)
		ctes = append(ctes, name+" AS MATERIALIZED (SELECT record_id,equality_value FROM "+prefix+"_grouped WHERE field_id=?)")
		args = append(args, field.FieldID)
		keys[i] = fmt.Sprintf("key_%d", i)
		selects = append(selects, name+".equality_value "+keys[i])
		if i > 0 {
			from += " JOIN " + name + " " + name + " USING(record_id)"
		}
	}
	ctes = append(ctes,
		prefix+"_members AS MATERIALIZED (SELECT "+strings.Join(selects, ",")+" FROM "+from+")",
		prefix+"_values AS MATERIALIZED (SELECT "+strings.Join(keys, ",")+",count(*)::BIGINT multiplicity FROM "+prefix+"_members GROUP BY "+strings.Join(keys, ",")+")")
	return ctes, args
}

// MeasureCompound constructs complete ordered tuples inside DuckDB from the
// exact protected occurrence cuts. Each side is grouped before the cross-side
// join, so popular tuples affect numeric counts rather than memory through a
// quadratic physical row product. No digest or tuple leaves the engine.
func (r *FieldValueLakeReader) MeasureCompound(ctx context.Context, request fieldvalue.CompoundRequest) (out fieldvalue.PairMeasurement, resultErr error) {
	if !validCompoundRequest(request) {
		return out, fieldvalue.ErrInvalid
	}
	leftCut, rightCut, err := r.withPair(ctx, request.Left[0], request.Right[0],
		func(readCtx context.Context, db *sql.DB, leftSnapshot, rightSnapshot TableSnapshot) error {
			leftCTEs, leftArgs := compoundSideCTEs("l", leftSnapshot, request.Left)
			rightCTEs, rightArgs := compoundSideCTEs("r", rightSnapshot, request.Right)
			keys, on := make([]string, len(request.Left)), make([]string, len(request.Left))
			for i := range request.Left {
				keys[i] = fmt.Sprintf("key_%d", i)
				on[i] = fmt.Sprintf("l.key_%d=r.key_%d", i, i)
			}
			ctes := append(leftCTEs, rightCTEs...)
			ctes = append(ctes, `matches AS MATERIALIZED (
 SELECT l.`+strings.Join(keys, ",l.")+`,l.multiplicity left_n,r.multiplicity right_n
 FROM l_values l JOIN r_values r ON `+strings.Join(on, " AND ")+`)`)
			matchLeft := make([]string, len(keys))
			matchRight := make([]string, len(keys))
			for i := range keys {
				matchLeft[i] = "m." + keys[i] + "=l." + keys[i]
				matchRight[i] = "m." + keys[i] + "=r." + keys[i]
			}
			query := `WITH ` + strings.Join(ctes, ",") + `
SELECT
 (SELECT count(DISTINCT record_id) FROM l_members),(SELECT count(*) FROM l_members),(SELECT count(*) FROM l_members),
 (SELECT count(*) FROM l_values),(SELECT count(*) FROM l_values WHERE multiplicity>1),(SELECT coalesce(max(multiplicity),0)::BIGINT FROM l_values),
 (SELECT count(DISTINCT record_id) FROM l_members l WHERE EXISTS(SELECT 1 FROM matches m WHERE ` + strings.Join(matchLeft, " AND ") + `)),
 (SELECT count(*) FROM l_members l WHERE EXISTS(SELECT 1 FROM matches m WHERE ` + strings.Join(matchLeft, " AND ") + `)),
 (SELECT count(DISTINCT record_id) FROM r_members),(SELECT count(*) FROM r_members),(SELECT count(*) FROM r_members),
 (SELECT count(*) FROM r_values),(SELECT count(*) FROM r_values WHERE multiplicity>1),(SELECT coalesce(max(multiplicity),0)::BIGINT FROM r_values),
 (SELECT count(DISTINCT record_id) FROM r_members r WHERE EXISTS(SELECT 1 FROM matches m WHERE ` + strings.Join(matchRight, " AND ") + `)),
 (SELECT count(*) FROM r_members r WHERE EXISTS(SELECT 1 FROM matches m WHERE ` + strings.Join(matchRight, " AND ") + `)),
 (SELECT count(*) FROM matches),(SELECT coalesce(sum(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR FROM matches),
 (SELECT coalesce(max(left_n::HUGEINT*right_n::HUGEINT),0)::VARCHAR FROM matches),
 (SELECT coalesce(max(right_n),0)::BIGINT FROM matches),(SELECT coalesce(max(left_n),0)::BIGINT FROM matches)`
			args := append(leftArgs, rightArgs...)
			return db.QueryRowContext(readCtx, query, args...).Scan(
				&out.Left.KeyedRecords, &out.Left.Occurrences, &out.Left.Memberships, &out.Left.DistinctValues, &out.Left.DuplicateValues, &out.Left.MaxMultiplicity,
				&out.Left.MatchedRecords, &out.Left.MatchedMemberships,
				&out.Right.KeyedRecords, &out.Right.Occurrences, &out.Right.Memberships, &out.Right.DistinctValues, &out.Right.DuplicateValues, &out.Right.MaxMultiplicity,
				&out.Right.MatchedRecords, &out.Right.MatchedMemberships,
				&out.MatchedDistinctValues, &out.JoinPairs, &out.MaxKeyJoinPairs, &out.MaxMatchesPerLeft, &out.MaxMatchesPerRight)
		})
	if err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	out.Method = "exact_compound_digest_v1"
	out.Left.TotalRecords, out.Right.TotalRecords = leftCut.Coverage.IndexedRecords, rightCut.Coverage.IndexedRecords
	out.LeftSource, out.RightSource = leftCut.Coverage, rightCut.Coverage
	if err = out.Validate(); err != nil {
		return fieldvalue.PairMeasurement{}, err
	}
	return out, nil
}

var _ fieldvalue.Reader = (*FieldValueLakeReader)(nil)
var _ fieldvalue.CompoundMeasurer = (*FieldValueLakeReader)(nil)
