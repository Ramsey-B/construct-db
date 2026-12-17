package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
)

// QueryRecordPage is an internal executor result. This is not yet the public
// HTTP cursor protocol. The caller owns query/authority binding; the reader owns
// snapshot/coverage protection. It never substitutes a newer cut between pages.
type QueryRecordPage struct {
	queryspec.RecordPageInfo
	Records   []QueryRecord
	Snapshots []QuerySnapshot
	Strategy  string
}

// Keep matching identities separate from original bytes. Full-selection raw
// integrity is still checked, but in a streaming statement before the bounded
// page hydration statement, under the same immutable cut and execution use.
func (q *querySQL) prepareRecordPages(ctes []string, identities, source string, coverage []string) {
	q.recordCTEs = append([]string(nil), ctes...)
	q.recordCTEs = append(q.recordCTEs, "matched AS MATERIALIZED ("+identities+")",
		"record_payloads AS NOT MATERIALIZED (SELECT record_id,raw_bytes FROM "+source+")", queryCoverageCTE(coverage))
	q.recordPayloads = true
}

func (r *QueryReader) ExecuteRecordPage(ctx context.Context, cut QueryCut, catalog QueryCatalog, p QueryPlan, window queryspec.RecordPageRequest) (out QueryRecordPage, resultErr error) {
	if err := window.Validate(p); err != nil {
		return out, err
	}
	if !r.protectCuts || cut.pin == "" {
		return out, ErrQueryCut
	}
	resultErr = r.runCompiledQuery(ctx, cut, catalog, p, QueryLimits(window.Limits), func(ctx context.Context, db *sql.DB, q querySQL) error {
		if err := q.recordPageQuery(window); err != nil {
			return err
		}
		var err error
		out, err = executeRecordPage(ctx, db, q, cut, window)
		return err
	})
	if resultErr != nil {
		out = QueryRecordPage{}
	}
	return
}

// Keep all matched-parent deduplication, correlated witnesses and whole-source
// coverage checks. Keyset selection happens only AFTER those semantics. Fetch
// at most rows+1 candidates; the extra candidate establishes has_more without
// counting the entire result or fetching every match into Go. Bytes select a
// contiguous prefix: an oversized next record must never be silently skipped.
func (q *querySQL) recordPageQuery(w queryspec.RecordPageRequest) error {
	if len(q.recordCTEs) == 0 || q.recordInvalid == "" {
		return ErrQueryPlan
	}
	ctes := append([]string(nil), q.recordCTEs...)
	filter := "TRUE"
	if w.AfterID != "" {
		filter = "encode(id)>encode(" + q.param(w.AfterID) + ")"
	}
	order := "encode(id)"
	if q.recordOrder != nil {
		direction, op := "ASC", ">"
		if q.recordOrder.Desc {
			direction, op = "DESC", "<"
		}
		order = "sort_key " + direction + " NULLS LAST,encode(id)"
		if w.AfterID != "" {
			anchor := q.param(w.AfterID)
			filter = "EXISTS (SELECT 1 FROM matched anchor WHERE anchor.id=" + anchor + " AND ((anchor.sort_key IS NOT NULL AND (matched.sort_key IS NULL OR matched.sort_key " + op + " anchor.sort_key)) OR (matched.sort_key IS NOT DISTINCT FROM anchor.sort_key AND encode(matched.id)>encode(anchor.id))))"
		}
	}
	keyColumns := "id"
	if q.recordOrder != nil {
		keyColumns += ",sort_key"
	}
	if q.recordPayloads {
		// Hash before ANY join, including membership filtering. Passing wide
		// raw vectors through a pre-hash SEMI/MARK/proof join retains enough
		// native memory to OOM repeated Iceberg pages despite the engine limit.
		// This scan may hash unrelated rows, but only compact IDs/digests cross
		// the materialization/join boundary. The proof join still validates
		// exactly the complete matching selection, including off-page records,
		// and rejects missing/null/corrupt payloads. No raw population is staged.
		q.recordIntegrityText = "WITH " + strings.Join(ctes, ",\n") + ",record_hashes AS MATERIALIZED (SELECT record_id,raw_bytes IS NULL missing,lake_raw_sha256(raw_bytes) content_hash FROM record_payloads) SELECT count(*) FROM record_hashes r RIGHT JOIN matched m ON r.record_id=m.id WHERE r.record_id IS NULL OR r.missing OR m.content_hash IS DISTINCT FROM r.content_hash"
		ctes = append(ctes, fmt.Sprintf("page_keys AS MATERIALIZED (SELECT %s FROM matched WHERE %s ORDER BY %s LIMIT %d)", keyColumns, filter, order, w.Limits.Rows+1))
		ctes = append(ctes, "page_ranked AS (SELECT id,row_number() OVER (ORDER BY "+order+") page_order FROM page_keys)")
		ctes = append(ctes, "page_candidates AS MATERIALIZED (SELECT k.id,k.page_order,r.raw_bytes raw FROM page_ranked k JOIN record_payloads r ON r.record_id=k.id)")
	} else {
		ctes = append(ctes, fmt.Sprintf("page_candidates AS MATERIALIZED (SELECT id,raw,row_number() OVER (ORDER BY %s) page_order FROM matched WHERE %s ORDER BY %s LIMIT %d)", order, filter, order, w.Limits.Rows+1))
	}
	ctes = append(ctes, "page_window AS MATERIALIZED (SELECT id,raw,row_number() OVER (ORDER BY page_order) ordinal,sum(octet_length(raw)) OVER (ORDER BY page_order ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) prefix_bytes FROM page_candidates)")
	prefix := fmt.Sprintf("ordinal<=%d AND prefix_bytes<=%d", w.Limits.Rows, w.Limits.Bytes)
	ctes = append(ctes, "page_stats AS (SELECT count(*) candidates,count(*) FILTER(WHERE "+prefix+") returned,coalesce(sum(octet_length(raw)) FILTER(WHERE "+prefix+"),0)::BIGINT bytes FROM page_window)")
	ctes = append(ctes, "page_rows AS (SELECT w.id,w.raw,w.ordinal FROM page_window w CROSS JOIN coverage c WHERE c.blocked=0 AND ("+q.recordInvalid+")=0 AND "+prefix+")")
	expectedHash := "NULL::VARCHAR"
	if q.recordPayloads {
		expectedHash = "(SELECT m.content_hash FROM matched m WHERE m.id=o.id)"
	}
	q.text = "WITH " + strings.Join(ctes, ",\n") + " SELECT c.blocked,s.candidates,s.returned,s.bytes,(" + q.recordInvalid + "),o.id,o.raw," + expectedHash + " FROM coverage c CROSS JOIN page_stats s LEFT JOIN page_rows o ON TRUE ORDER BY o.ordinal"
	return nil
}

func executeRecordPage(ctx context.Context, db *sql.DB, q querySQL, cut QueryCut, w queryspec.RecordPageRequest) (out QueryRecordPage, resultErr error) {
	defer func() {
		if err := q.cleanupStages(db); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
		if resultErr != nil {
			out = QueryRecordPage{}
		}
	}()
	var err error
	q, err = q.checkSources(ctx, db)
	if err != nil {
		return QueryRecordPage{}, err
	}
	if q.recordIntegrityText != "" {
		statement, err := bindQueryStatement(q.recordIntegrityText, q.args)
		if err != nil {
			return QueryRecordPage{}, err
		}
		end := queryPhase(ctx, "page_integrity", -1)
		var blocked int64
		err = db.QueryRowContext(ctx, statement.text, statement.args...).Scan(&blocked)
		end()
		if err != nil {
			return QueryRecordPage{}, err
		}
		if blocked != 0 {
			return QueryRecordPage{}, ErrQueryCoverage
		}
	}
	defer queryPhase(ctx, "matching_page", -1)()
	statement, err := bindQueryStatement(q.text, q.args)
	if err != nil {
		return QueryRecordPage{}, err
	}
	rows, err := db.QueryContext(ctx, statement.text, statement.args...)
	if err != nil {
		return QueryRecordPage{}, err
	}
	defer rows.Close()
	out = QueryRecordPage{Snapshots: cut.Snapshots(), Strategy: q.strategy}
	seen := false
	var candidates, returned, size int64
	previous := w.AfterID
	for rows.Next() {
		var blocked, n, count, bytes, invalid int64
		var id sql.NullString
		var expectedHash sql.NullString
		var raw []byte
		if err := rows.Scan(&blocked, &n, &count, &bytes, &invalid, &id, &raw, &expectedHash); err != nil {
			return QueryRecordPage{}, err
		}
		if invalid != 0 && q.transforms {
			return QueryRecordPage{}, ErrQueryPlan
		}
		if blocked == -1 {
			return QueryRecordPage{}, ErrQuerySchemaChanged
		}
		if blocked != 0 || invalid != 0 {
			return QueryRecordPage{}, ErrQueryCoverage
		}
		if n < 0 || n > int64(w.Limits.Rows+1) || count < 0 || count > n || count > int64(w.Limits.Rows) || bytes < 0 || bytes > int64(w.Limits.Bytes) || (seen && (n != candidates || count != returned || bytes != size)) {
			return QueryRecordPage{}, ErrEvidence
		}
		candidates, returned, size, seen = n, count, bytes, true
		if n > 0 && count == 0 {
			return QueryRecordPage{}, ErrQueryBudget
		}
		if id.Valid != (raw != nil) {
			return QueryRecordPage{}, ErrEvidence
		}
		if id.Valid {
			// The cut is immutable, but also reject corruption that occurs after
			// the streaming integrity pass and before bounded raw hydration.
			if q.recordPayloads && (!expectedHash.Valid || expectedHash.String != fmt.Sprintf("%x", sha256.Sum256(raw))) {
				return QueryRecordPage{}, ErrQueryCoverage
			}
			if (q.recordOrder == nil && id.String <= previous) || (q.recordOrder != nil && id.String == w.AfterID) || len(out.Records) >= w.Limits.Rows || out.Bytes+len(raw) > w.Limits.Bytes {
				return QueryRecordPage{}, ErrEvidence
			}
			record := QueryRecord{ID: id.String, Raw: string(raw)}
			if q.recordOrder != nil && len(out.Records) > 0 {
				cmp, err := queryspec.CompareOrderedRecords(out.Records[len(out.Records)-1], record, *q.recordOrder, q.recordOrderField)
				if err != nil || cmp >= 0 {
					return QueryRecordPage{}, ErrEvidence
				}
			}
			out.Records = append(out.Records, record)
			out.Bytes += len(raw)
			previous = id.String
		}
	}
	if err := rows.Err(); err != nil {
		return QueryRecordPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return QueryRecordPage{}, err
	}
	if !seen || int64(len(out.Records)) != returned || int64(out.Bytes) != size {
		return QueryRecordPage{}, ErrEvidence
	}
	out.PageComplete, out.Returned, out.HasMore = true, len(out.Records), candidates > returned
	if out.HasMore {
		out.NextAfterID = previous
	}
	return out, nil
}
