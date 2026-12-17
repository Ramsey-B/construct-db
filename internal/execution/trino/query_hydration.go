package trino

// recordHydration binds selected prepared identities to the SAME protected raw
// snapshot. It is not a second, latest-state lookup. Physical file pruning is an
// engine/layout concern; the compiler bounds hydrated rows, not scanned files.
type recordHydration struct {
	source, tenant, collection string
}

func (q *queryExpressions) hydrateRecords(keys string) string {
	if q.hydration == nil {
		return "SELECT b.id,b.raw_bytes,b.content_hash FROM n0_base b JOIN " + keys + " k ON b.id=k.id"
	}
	h := q.hydration
	// Keep the left side when raw data is missing. An inner join would silently
	// undercount. Detect duplicate raw IDs even if only one copy has the right
	// hash, and bind both the operation identity and the exact original bytes.
	bad := "r.tenant_id IS DISTINCT FROM " + q.param(h.tenant) +
		" OR r.collection_id IS DISTINCT FROM " + q.param(h.collection) +
		" OR r.record_id IS NULL OR r.deleted IS DISTINCT FROM FALSE" +
		" OR r.revision IS DISTINCT FROM b.revision OR r.operation_id IS DISTINCT FROM b.operation_id" +
		" OR r.content_hash IS DISTINCT FROM b.content_hash OR r.raw_bytes IS NULL" +
		" OR lower(to_hex(sha256(r.raw_bytes))) IS DISTINCT FROM b.content_hash" +
		" OR r.projection_complete IS DISTINCT FROM FALSE" +
		" OR to_utf8(from_utf8(r.raw_bytes)) IS DISTINCT FROM r.raw_bytes" +
		" OR TRY(json_parse(from_utf8(r.raw_bytes))) IS NULL" +
		" OR count(*) OVER (PARTITION BY b.id)<>1"
	return "SELECT b.id,r.raw_bytes,b.content_hash,(" + bad + ") hydration_invalid FROM n0_base b JOIN " + keys + " k ON b.id=k.id LEFT JOIN " + h.source + " r ON r.record_id=b.id CROSS JOIN query_parameters p"
}

func (q *queryExpressions) recordInvalid() string {
	if q.hydration != nil {
		return "count_if(hydration_invalid IS DISTINCT FROM FALSE)"
	}
	return "CAST(0 AS BIGINT)"
}
