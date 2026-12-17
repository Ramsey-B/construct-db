package lakerecords

import (
	"fmt"
	"strings"

	"jsonstorage/internal/schemacatalog"
)

func (q *querySQL) preparedTransformCovered(side string, t *schemacatalog.KeyTransform, fields map[string]QueryField) bool {
	for _, p := range q.probes {
		if p.side == side && p.prepared && p.snapshot.projectionArtifact != nil {
			return p.snapshot.fieldContracts.CoversTransform(*p.snapshot.projectionArtifact, p.columns, t, fields)
		}
	}
	return false
}

// Only a registered domain operator is lowered here. Caller literals remain
// bound parameters; no identifier, function or SQL fragment comes from prose.
func (q *querySQL) keyValue(base, field string, t *schemacatalog.KeyTransform, fields map[string]QueryField) (value, typ, invalid string, err error) {
	if t == nil {
		f, ok := fields[field]
		if !ok || f.Array != nil || len(f.Nested) > 0 {
			return "", "", "", ErrQueryPlan
		}
		v, _, e := q.value(base, f)
		return v, f.Type, "FALSE", e
	}
	if field != "" || t.Validate() != nil {
		return "", "", "", ErrQueryPlan
	}
	values := []string{}
	if t.Operator == schemacatalog.SegmentKeyV1 {
		values = append(values, q.param(t.Prefix))
	}
	bad := []string{}
	for i, id := range t.Fields {
		f, ok := fields[id]
		if !ok || f.Type != "string" || f.Array != nil || len(f.Nested) > 0 {
			return "", "", "", ErrQueryPlan
		}
		v, kind, e := q.value(base, f)
		if e != nil {
			return "", "", "", e
		}
		bad = append(bad, "("+kind+" IS NOT NULL AND "+kind+" NOT IN ('NULL','VARCHAR'))", fmt.Sprintf("(octet_length(encode(%s))>%d)", v, schemacatalog.SegmentInputBytes), "(strpos("+v+",chr(0))>0)")
		if t.Operator == schemacatalog.SegmentKeyV1 {
			bad = append(bad, "(strpos("+v+","+q.param(t.Separator)+")>0)")
		}
		if i > 0 {
			values = append(values, q.param(t.Separator))
		}
		values = append(values, "("+v+")")
	}
	if t.Operator == schemacatalog.DelimiterPrefixV1 {
		f := fields[t.Fields[0]]
		v, _, e := q.value(base, f)
		if e != nil {
			return "", "", "", e
		}
		valuePosition := "strpos(" + v + "," + q.param(t.Separator) + ")"
		startPosition := "strpos(" + v + "," + q.param(t.Separator) + ")"
		endPosition := "strpos(" + v + "," + q.param(t.Separator) + ")"
		bad = append(bad, "("+startPosition+"<=1)", "("+endPosition+"=length("+v+"))")
		return "substr(" + v + ",1," + valuePosition + "-1)", "string", "(" + strings.Join(bad, " OR ") + ")", nil
	}
	values = append(values, q.param(t.Suffix))
	// || propagates NULL; concat/concat_ws would incorrectly skip missing inputs.
	return "(" + strings.Join(values, " || ") + ")", "string", "(" + strings.Join(bad, " OR ") + ")", nil
}
