package trino

import (
	"fmt"

	"jsonstorage/internal/queryspec"
)

// CompileRecordPage retains whole-source guards and all matching semantics.
// The window is internal resume state, not a public authorization token.
func CompileRecordPage(in QueryInput, plan queryspec.Plan, window queryspec.RecordPageRequest) (QueryProgram, error) {
	if err := window.Validate(plan); err != nil {
		return QueryProgram{}, err
	}
	return compileQuery(in, plan, window.Limits, &window)
}

func (q *queryExpressions) recordPageOutput(w queryspec.RecordPageRequest, sort *queryspec.RecordOrder, field queryspec.Field) (summary, payload string, err error) {
	filter := "TRUE"
	if w.AfterID != "" {
		filter = "to_utf8(id)>to_utf8(" + q.param(w.AfterID) + ")"
	}
	order, keys := "to_utf8(id)", "id"
	source := "(SELECT DISTINCT id FROM matching_ids)"
	if sort != nil {
		direction, op := "ASC", ">"
		if sort.Desc {
			direction, op = "DESC", "<"
		}
		value := "to_utf8(id)"
		if sort.Field != "" {
			value = "output_0_v"
			if field.Type == "string" {
				value = "to_utf8(" + value + ")"
			}
		}
		q.ctes = append(q.ctes, "ordered_ids AS (SELECT DISTINCT id,"+value+" sort_key FROM matching_ids)")
		source, keys = "ordered_ids", "id,sort_key"
		order = "sort_key " + direction + " NULLS LAST,to_utf8(id)"
		if w.AfterID != "" {
			filter = "EXISTS (SELECT 1 FROM ordered_ids anchor WHERE anchor.id=" + q.param(w.AfterID) + " AND ((anchor.sort_key IS NOT NULL AND (m.sort_key IS NULL OR m.sort_key " + op + " anchor.sort_key)) OR (m.sort_key IS NOT DISTINCT FROM anchor.sort_key AND to_utf8(m.id)>to_utf8(anchor.id))))"
		}
	}
	// Sort compact keys in the engine, then hydrate only the bounded page.
	q.ctes = append(q.ctes, fmt.Sprintf("page_keys AS (SELECT %s FROM %s m CROSS JOIN query_parameters p WHERE %s ORDER BY %s LIMIT %d)", keys, source, filter, order, w.Limits.Rows+1))
	q.ctes = append(q.ctes, "page_ranked AS (SELECT id,row_number() OVER (ORDER BY "+order+") page_order FROM page_keys)")
	q.ctes = append(q.ctes, "page_candidates AS (SELECT h.*,k.page_order FROM ("+q.hydrateRecords("(SELECT id FROM page_keys)")+") h JOIN page_ranked k ON h.id=k.id)")
	q.ctes = append(q.ctes, "page_window AS (SELECT *,row_number() OVER (ORDER BY page_order) ordinal,sum(length(raw_bytes)) OVER (ORDER BY page_order ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) prefix_bytes FROM page_candidates)")
	prefix := fmt.Sprintf("ordinal<=%d AND prefix_bytes<=%d", w.Limits.Rows, w.Limits.Bytes)
	summary, err = q.statement("SELECT count_if(" + prefix + ") n,CAST(NULL AS VARCHAR) total," + q.recordInvalid() + " invalid,coalesce(sum(length(raw_bytes)) FILTER (WHERE " + prefix + "),0) bytes,CAST(0 AS BIGINT) ngroups,count(*) candidates FROM page_window")
	if err != nil {
		return
	}
	payload, err = q.statement("SELECT id,to_base64(raw_bytes) payload,content_hash FROM page_window WHERE " + prefix + " ORDER BY page_order")
	return
}

type RecordPageOutput struct {
	queryspec.RecordPageInfo
	Records []queryspec.Record
}

// DecodeRecordPage verifies hashes, order, exact byte/row reconciliation and
// strict progression. It deliberately does not label the page as a whole result.
func (p QueryProgram) DecodeRecordPage(summary Result, payload *Result) (RecordPageOutput, error) {
	if p.page == nil {
		return RecordPageOutput{}, ErrQueryOutputInvalid
	}
	s, err := p.outputSummary(summary)
	if err != nil {
		return RecordPageOutput{}, err
	}
	decoded, err := p.decodeOutput(summary, payload)
	if err != nil {
		return RecordPageOutput{}, err
	}
	if len(decoded.Records) > 0 && p.order == nil && decoded.Records[0].ID <= p.page.AfterID {
		return RecordPageOutput{}, ErrQueryOutputInvalid
	}
	out := RecordPageOutput{Records: decoded.Records, RecordPageInfo: queryspec.RecordPageInfo{PageComplete: true, Returned: len(decoded.Records), Bytes: int(s.bytes), HasMore: s.candidates > s.count}}
	if out.HasMore {
		out.NextAfterID = out.Records[len(out.Records)-1].ID
	}
	return out, nil
}
