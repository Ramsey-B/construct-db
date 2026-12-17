package trino

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"jsonstorage/internal/queryspec"
)

var (
	ErrQueryOutputBudget  = errors.New("Trino query output exceeds budget")
	ErrQueryOutputInvalid = errors.New("Trino query has invalid aggregate or output status")
)

// PayloadSQL must only receive the terminal result of this program's Summary.
// Both queries require the same protected source vector. This is not admission
// or remote-lifetime tracking; the host must supply those before execution.
// Grouped answers include bounded payload in Summary and require no second
// execution. Record retrieval still uses a separate, budget-admitted statement.
func (p QueryProgram) PayloadSQL(r Result) (string, error) {
	_, err := p.outputSummary(r)
	if err != nil {
		return "", err
	}
	return p.payload, nil
}

type queryOutputSummary struct {
	count, bytes, groups int64
	candidates           int64
	sum                  *string
}

func (p QueryProgram) outputSummary(r Result) (queryOutputSummary, error) {
	bad := func() (queryOutputSummary, error) { return queryOutputSummary{}, ErrQueryOutputInvalid }
	columns := []Column{{"n", "bigint"}, {"total", "varchar"}, {"invalid", "bigint"}, {"bytes", "bigint"}, {"ngroups", "bigint"}}
	if p.page != nil {
		columns = append(columns, Column{"candidates", "bigint"})
	}
	if p.grouped {
		columns = append(columns, Column{"id", "varchar"}, Column{"payload", "varchar"})
	}
	if p.Summary == "" || !queryResultShape(r, columns) || len(r.Rows) == 0 || !p.grouped && len(r.Rows) != 1 || p.grouped && len(r.Rows) > p.limits.Rows+1 {
		return bad()
	}
	for _, row := range r.Rows {
		if len(row) != len(columns) {
			return bad()
		}
		// Every grouped row carries the same full-population receipt. Reject
		// disagreement rather than trusting the first row of a partial answer.
		for i := 0; i < 5; i++ {
			if !bytes.Equal(row[i], r.Rows[0][i]) {
				return bad()
			}
		}
	}
	row := r.Rows[0]
	numbers := make([]int64, 5)
	for _, i := range []int{0, 2, 3, 4} {
		n, err := strconv.ParseInt(string(row[i]), 10, 64)
		if err != nil || n < 0 || strconv.FormatInt(n, 10) != string(row[i]) {
			return bad()
		}
		numbers[i] = n
	}
	if numbers[2] != 0 {
		return bad()
	}
	var total *string
	if json.Unmarshal(row[1], &total) != nil {
		return bad()
	}
	if p.mode == "sum" {
		if (total == nil) != (numbers[0] == 0) || total != nil && !queryExactSum(*total) {
			return bad()
		}
	} else if total != nil {
		return bad()
	}
	if !p.grouped && numbers[4] != 0 || p.grouped && numbers[4] > numbers[0] {
		return bad()
	}
	if p.grouped && (numbers[4] == 0) != (numbers[0] == 0) || numbers[0] == 0 && numbers[3] != 0 || !p.grouped && p.mode != "records" && numbers[3] != 0 {
		return bad()
	}
	rows := numbers[0]
	if p.grouped {
		rows = numbers[4]
	}
	if (p.grouped || p.mode == "records") && (rows > int64(p.limits.Rows) || numbers[3] > int64(p.limits.Bytes)) {
		return queryOutputSummary{}, ErrQueryOutputBudget
	}
	s := queryOutputSummary{count: numbers[0], sum: total, bytes: numbers[3], groups: numbers[4]}
	if p.page != nil {
		n, err := strconv.ParseInt(string(row[5]), 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != string(row[5]) || n < s.count || n > int64(p.limits.Rows+1) || p.mode != "records" || p.grouped {
			return bad()
		}
		if n > 0 && s.count == 0 {
			return queryOutputSummary{}, ErrQueryOutputBudget
		}
		s.candidates = n
	}
	return s, nil
}

func (q *queryExpressions) queryOutput(p queryspec.Plan, fields map[string]queryspec.Field, limits queryspec.Limits) (summary, payload string, err error) {
	total, invalid := "CAST(NULL AS VARCHAR)", "CAST(0 AS BIGINT)"
	if p.Mode == "sum" {
		v, _, e := q.value("j", fields[p.SumField])
		if e != nil {
			return "", "", e
		}
		total = "CAST(sum(CAST(" + v + " AS DECIMAL(38,0))) AS VARCHAR)"
		invalid = "count(*)-count(" + v + ")"
	}
	var bad, selectKeys, groupKeys, keyJSON []string
	for i, id := range p.GroupBy {
		f := fields[id]
		v, kind, e := q.value("j", f)
		if e != nil {
			return "", "", e
		}
		value, state := fmt.Sprintf("g%dv", i), fmt.Sprintf("g%ds", i)
		selectKeys = append(selectKeys, v+" "+value, "CASE WHEN ("+kind+") IS NULL THEN 'missing' WHEN ("+kind+")='null' THEN 'null' ELSE 'value' END "+state)
		groupKeys = append(groupKeys, value, state)
		bad = append(bad, "(("+kind+") IS NOT NULL AND ("+kind+")<>'null' AND ("+v+") IS NULL)")
		keyJSON = append(keyJSON, literal(`{"type":"`+f.Type+`","state":"`)+" || "+state+" || "+literal(`","value":`)+" || coalesce(json_format(CAST("+value+" AS JSON)),'null') || '}'")
	}
	if len(bad) > 0 {
		invalid += "+count_if(" + strings.Join(bad, " OR ") + ")"
	}
	if len(p.GroupBy) > 0 {
		q.ctes = append(q.ctes, "group_input AS (SELECT matched.*,"+strings.Join(selectKeys, ",")+" FROM matched CROSS JOIN query_parameters p)")
		q.ctes = append(q.ctes, "group_values AS (SELECT "+strings.Join(groupKeys, ",")+",count(*) n,"+total+" total,"+invalid+" invalid FROM group_input CROSS JOIN query_parameters p GROUP BY "+strings.Join(groupKeys, ",")+")")
		keys := "'[' || " + strings.Join(keyJSON, " || ',' || ") + " || ']'"
		body := literal(`{"keys":`) + " || (" + keys + ") || " + literal(`,"count":`) + " || CAST(n AS VARCHAR) || " + literal(`,"sum":`) + " || coalesce(json_format(CAST(total AS JSON)),'null') || '}'"
		q.ctes = append(q.ctes, "group_payloads AS (SELECT n,total,invalid,"+body+" payload FROM group_values)")
		grandTotal := "CAST(NULL AS VARCHAR)"
		if p.Mode == "sum" {
			grandTotal = "CAST(sum(CAST(total AS DECIMAL(38,0))) AS VARCHAR)"
		}
		// One reference to each CTE avoids replaying the join tree. The payload
		// reducer is capped in BOTH rows and bytes during partial and final
		// aggregation; a global window/array_agg would gather an unbounded group
		// population merely to refuse it. The ordinary aggregates still compute
		// exact whole-result totals even after payload retention overflows.
		q.ctes = append(q.ctes, "group_status AS (SELECT coalesce(sum(n),0) n,"+grandTotal+" total,coalesce(sum(invalid),0) invalid,coalesce(sum(length(to_utf8(payload))),0) bytes,count(*) ngroups,"+boundedGroupPayload(limits)+" packed FROM group_payloads)")
		allowed := fmt.Sprintf("invalid=0 AND ngroups<=%d AND bytes<=%d", limits.Rows, limits.Bytes)
		summary, err = q.statement("SELECT n,total,invalid,bytes,ngroups,json_format(json_extract(payload,'$.keys')) id,payload FROM group_status CROSS JOIN UNNEST(CASE WHEN " + allowed + " AND ngroups>0 AND packed<>'!' THEN slice(split(substr(packed,strpos(packed,':')+1),chr(10)),1,CAST(ngroups AS INTEGER)) ELSE ARRAY[CAST(NULL AS VARCHAR)] END) AS output(payload) ORDER BY id")
		return
	}
	bytes := "CAST(0 AS BIGINT)"
	if p.Mode == "records" {
		bytes = "coalesce(sum(length(raw_bytes)),0)"
		invalid = q.recordInvalid()
	}
	summary, err = q.statement("SELECT count(*) n," + total + " total," + invalid + " invalid," + bytes + " bytes,CAST(0 AS BIGINT) ngroups FROM matched CROSS JOIN query_parameters p")
	if err != nil || p.Mode != "records" {
		return
	}
	payload, err = q.statement(fmt.Sprintf("SELECT id,to_base64(raw_bytes) payload,content_hash FROM matched ORDER BY id LIMIT %d", limits.Rows+1))
	return
}

// State is count:payload\npayload\n (serialized JSON contains no literal
// newline). '!' is an absorbing overflow state. Combining disjoint subsets is
// associative modulo payload order; final ORDER BY supplies canonical order.
// Bounds are applied before concatenation, including at distributed combines.
func boundedGroupPayload(limits queryspec.Limits) string {
	count := "(CAST(split_part(s,':',1) AS BIGINT)+CAST(split_part(x,':',1) AS BIGINT))"
	s, x := "substr(s,strpos(s,':')+1)", "substr(x,strpos(x,':')+1)"
	combine := fmt.Sprintf("(s,x) -> CASE WHEN s='!' OR x='!' THEN '!' WHEN %s>%d OR length(to_utf8(%s))+length(to_utf8(%s))>%d THEN '!' ELSE CAST(%s AS VARCHAR)||':'||%s||%s END", count, limits.Rows, s, x, limits.Bytes+limits.Rows, count, s, x)
	return "reduce_agg('1:'||payload||chr(10),'0:'," + combine + "," + combine + ")"
}
