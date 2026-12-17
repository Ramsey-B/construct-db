package lakerecords

func rawSourceIdentityGuard(tenant, col string) string {
	return `tenant_id IS DISTINCT FROM ` + tenant + ` OR collection_id IS DISTINCT FROM ` + col + ` OR record_id IS NULL OR record_id='' OR revision IS NULL OR revision<1 OR operation_id IS NULL OR operation_id='' OR deleted IS NULL OR projection_complete IS DISTINCT FROM false`
}

// Complete catalog bindings do not need a second scan for type drift. Validate
// the same raw bytes that feed the aggregate. A NULL document signals failed
// validation, while a valid tombstone decodes to a non-NULL empty string.
// The caller requires the exact-cut uniqueness receipt. Incomplete live
// profiles still check the selected path on the original JSON.
func (q querySQL) rawCollectionAggregate(source, tenant, col string, fields []QueryField) (querySQL, error) {
	q.validateRawPayload = true
	q.serialRawAggregate = true
	q.strategy = "pinned_raw_json"
	integrity := rawSourceIdentityGuard(tenant, col) + " OR j IS NULL OR (deleted AND (raw_size<>0 OR profile_bytes<>0))"
	coverage := q.rawCoveragePredicate(fields, tenant, col)
	doc, err := q.rawQueryDocument(fields, queryProfileEvidence)
	if err != nil {
		return querySQL{}, err
	}
	total, invalid := "NULL::VARCHAR", "0::BIGINT"
	values := ""
	if len(fields) != 0 {
		f := fields[0]
		if f.Type != "integer" || f.Array != nil || len(f.Nested) != 0 {
			return querySQL{}, ErrQueryPlan
		}
		path, err := q.fieldCoverage("TRY_CAST(j AS JSON)", f)
		if err != nil {
			return querySQL{}, err
		}
		coverage += " OR CASE WHEN profile[3]='false'::JSON THEN (" + rawCoverageRecoverable + " AND " + path + ") IS DISTINCT FROM TRUE ELSE FALSE END"
		value, _, err := q.value("TRY_CAST(j AS JSON)", f)
		if err != nil {
			return querySQL{}, err
		}
		values = ",CASE WHEN NOT deleted THEN " + value + " END sum_value"
		total = "CAST(sum(CAST(sum_value AS HUGEINT)) AS VARCHAR)"
		invalid = "count(*) FILTER(WHERE NOT deleted AND sum_value IS NULL)"
	}
	q.text = `WITH checked AS NOT MATERIALIZED (
 SELECT tenant_id,collection_id,record_id,record_id id,revision,operation_id,deleted,projection_complete,
        octet_length(raw_bytes) raw_size,octet_length(profile_json) profile_bytes,` + queryProfileEvidence + ` profile,
        CASE WHEN lake_raw_valid(raw_bytes,content_hash,deleted) THEN ` + doc + ` END j
 FROM ` + source + `
), inputs AS NOT MATERIALIZED (
 SELECT deleted,CASE WHEN ` + integrity + ` THEN TRUE WHEN NOT deleted THEN (` + coverage + `) ELSE FALSE END bad` + values + `
 FROM checked
)
SELECT count(*) FILTER(WHERE bad),count(*) FILTER(WHERE NOT deleted),
       0::HUGEINT,` + total + "," + invalid + `,NULL::VARCHAR,NULL::BLOB,0::BIGINT FROM inputs`
	return q, nil
}

// Validate the entire immutable source before filtering or consuming a projection.
// Array-bearing sides stage a validated narrow document; other sides stream the
// integrity and syntax/profile predicates in one aggregate. Native
// incomplete-path checks and referenced type checks remain separate statements:
// malformed documents must never reach those parsers, and schema drift must not
// conceal an integrity failure on this or a later collection.
func (q *querySQL) rawSourceChecks(side, source, tenant, col string, required []QueryField, validateTypes bool) (string, error) {
	scope, base := side+"_scope", side+"_base"
	ctes := []string{scope + " AS NOT MATERIALIZED (SELECT " + rawQueryScopeColumns + ",record_id id,decode(raw_bytes) j FROM " + source + ")"}
	q.validateRawPayload = true
	identity := rawSourceIdentityGuard(tenant, col)
	integrity := identity + ` OR raw_bytes IS NULL OR lake_raw_valid(raw_bytes,content_hash,deleted) IS DISTINCT FROM TRUE OR (deleted AND (octet_length(raw_bytes)<>0 OR profile_bytes<>0))`
	for _, f := range required {
		if f.Array == nil && !q.coalesceRawStages {
			continue
		}
		stage, err := q.stageRawSource(side, source, required)
		if err != nil {
			return "", err
		}
		ctes[0] = scope + " AS NOT MATERIALIZED (SELECT *,record_id id,doc j FROM " + stage + ")"
		integrity = identity + ` OR doc IS NULL OR (deleted AND (raw_size<>0 OR profile_bytes<>0))`
		break
	}
	// The combined original-byte validator above already proves full syntax.
	coverage := q.rawCoveragePredicate(required, tenant, col)
	extra := ""
	if len(required) > 0 {
		extra = ",count(*) FILTER(WHERE NOT deleted AND profile[3]='false'::JSON) incomplete"
	}
	checks := []string{"SELECT count(*)-count(DISTINCT record_id)+count(*) FILTER(WHERE CASE WHEN " + integrity + " THEN TRUE WHEN NOT deleted THEN (" + coverage + ") ELSE FALSE END) blocked" + extra + " FROM " + scope}
	ctes = append(ctes, base+" AS NOT MATERIALIZED (SELECT id,revision,j,profile FROM "+scope+" WHERE NOT deleted AND tenant_id="+tenant+" AND collection_id="+col+")")
	if q.stagedSources[side] != "" {
		// Duplicate/path evidence and type checks must see ORIGINAL documents,
		// not the projection (which intentionally retains last-key-wins values).
		ctes[len(ctes)-1] = base + " AS NOT MATERIALIZED (SELECT record_id id,revision,decode(raw_bytes) j," + queryProfileEvidence + " profile FROM " + source + " WHERE NOT deleted AND tenant_id=" + tenant + " AND collection_id=" + col + ")"
	}
	if len(required) > 0 {
		incomplete, check, err := q.rawIncompleteCoverage(base, required)
		if err != nil {
			return "", err
		}
		ctes = append(ctes, incomplete...)
		checks = append(checks, check)
	}
	if validateTypes {
		check, err := q.schemaContractGuard(base, required)
		if err != nil {
			return "", err
		}
		checks = append(checks, check)
	}
	first := len(q.checks)
	result, err := q.sourceChecks(ctes, checks)
	if err == nil && len(required) > 0 {
		q.checks[first].reportsIncomplete = true
		q.checks[first+1].requiresIncomplete = true
	}
	return result, err
}
