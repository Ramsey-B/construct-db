package trino

import (
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
)

// ProjectionArtifactColumns maps the shared immutable registry to an Iceberg
// table definition. It does not authorize registration or publication: the host
// must bind the exact file set and retain its existing artifact ownership. No
// caller identifiers or SQL enter this definition.
func ProjectionArtifactColumns(version string, layout []queryspec.Projection) (string, error) {
	if !queryspec.ValidProjectionLayout(layout) || len(layout) == 0 || (version != queryspec.ScalarArtifactVersion && version != queryspec.TypedArtifactVersion) {
		return "", queryspec.ErrPlan
	}
	cols := []string{"tenant_id VARCHAR", "collection_id VARCHAR", "record_id VARCHAR", "revision BIGINT", "operation_id VARCHAR", "deleted BOOLEAN", "content_hash VARCHAR", "projection_complete BOOLEAN"}
	// Match the writer's order: all scalar columns, followed by typed groups.
	for _, p := range queryspec.ScalarProjectionLayout(layout) {
		cols = append(cols, p.Alias+" "+p.SQLType(), p.Alias+"_s INTEGER", p.Alias+"_h VARCHAR")
	}
	if version == queryspec.TypedArtifactVersion {
		for _, p := range layout {
			if p.Type != queryspec.CompactSubtreeProjection {
				continue
			}
			n, err := queryspec.TypedProjectionTree(p)
			if err != nil {
				return "", err
			}
			cols = append(cols, p.Alias+"_s INTEGER", p.Alias+"_t "+projectionNodeType(p, n), p.Alias+"_h VARCHAR")
		}
	} else if len(queryspec.ScalarProjectionLayout(layout)) == 0 {
		return "", queryspec.ErrPlan
	}
	return strings.Join(cols, ","), nil
}

func projectionNodeType(p queryspec.Projection, n *queryspec.TypedProjectionNode) string {
	fields := []string{"ordinal BIGINT"}
	for _, i := range n.Fields {
		fields = append(fields, fmt.Sprintf("f%d_v %s,f%d_s INTEGER", i, (queryspec.Projection{Type: p.Fields[i].Type}).SQLType(), i))
	}
	for _, child := range n.Children {
		fields = append(fields, child.Alias+" ROW(s INTEGER,items ARRAY("+projectionNodeType(p, child)+"))")
	}
	return "ROW(" + strings.Join(fields, ",") + ")"
}

// ProjectionArtifactProof reproduces the existing writer's ordered JSON proof
// without loading raw records. It is a dialect expression, not a source guard:
// population, identity, coverage and type/shape checks remain mandatory.
func ProjectionArtifactProof(layout []queryspec.Projection, index int) (string, error) {
	if !queryspec.ValidProjectionLayout(layout) || index < 0 || index >= len(layout) {
		return "", queryspec.ErrPlan
	}
	p := layout[index]
	value := p.Alias
	valueType := p.SQLType()
	if p.Type == queryspec.CompactSubtreeProjection {
		value += "_t"
		n, err := queryspec.TypedProjectionTree(p)
		if err != nil {
			return "", err
		}
		valueType = projectionNodeType(p, n)
	}
	prefix := literal(queryspec.ProjectionProofPrefix(p, p.Type == queryspec.CompactSubtreeProjection))
	tail := projectionProofJSON([]string{"tenant_id", "collection_id", "record_id", "revision", "operation_id", "content_hash", p.Alias + "_s", value}, []string{"tenant VARCHAR", "collection VARCHAR", "id VARCHAR", "revision BIGINT", "operation VARCHAR", "digest VARCHAR", "state INTEGER", "value " + valueType})
	// Go emits the invariant prefix once, without a schema-sized SQL ROW or
	// repeated regex-lambda expressions. Only dynamic row data is normalized.
	encoded := prefix + "||substr(" + tail + ",2)"
	return "lower(to_hex(sha256(to_utf8(" + encoded + "))))", nil
}

func projectionProofJSON(values, types []string) string {
	// json_object uses an unordered map in Trino 483. A named ROW preserves
	// the writer's field order, including nested structs, without re-signing data.
	encoded := "json_format(CAST(CAST(ROW(" + strings.Join(values, ",") + ") AS ROW(" + strings.Join(types, ",") + ")) AS JSON))"
	// Jackson emits supplementary Unicode as surrogate escapes; the existing
	// DuckDB proof uses UTF-8. Consume escaped backslash pairs FIRST so literal
	// text such as \\uD83D\\uDE00 is never decoded or otherwise changed.
	encoded = "regexp_replace(" + encoded + "," + literal(`(\\\\)|(\\u[Dd][89aAbB][0-9a-fA-F]{2}\\u[Dd][c-fC-F][0-9a-fA-F]{2})`) + ",proof_escape -> IF(proof_escape[1] IS NOT NULL,proof_escape[1],json_extract_scalar(chr(34)||proof_escape[2]||chr(34),'$')))"
	return encoded
}
