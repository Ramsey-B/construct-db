package trino

import (
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestProjectionArtifactDialect(t *testing.T) {
	layout := []queryspec.Projection{{Alias: "p_0001", Path: []string{"cost"}, Type: "integer"}, {Alias: "p_0002", Path: []string{}, Type: queryspec.CompactSubtreeProjection, Fields: []queryspec.Field{
		{Array: []string{"a"}, Path: []string{"name"}, Type: "string"},
		{Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"enabled"}, Type: "boolean"},
	}}}
	ddl, err := ProjectionArtifactColumns(queryspec.TypedArtifactVersion, layout)
	if err != nil || !strings.Contains(ddl, "p_0001 BIGINT,p_0001_s INTEGER,p_0001_h VARCHAR") || !strings.Contains(ddl, "p_0002_t ROW(ordinal BIGINT,a0 ROW(s INTEGER,items ARRAY(ROW(ordinal BIGINT,f0_v VARCHAR,f0_s INTEGER,a0 ROW(s INTEGER,items ARRAY(ROW(ordinal BIGINT,f1_v BOOLEAN,f1_s INTEGER)))))))") {
		t.Fatal(ddl, err)
	}
	legacy, err := ProjectionArtifactColumns(queryspec.ScalarArtifactVersion, layout)
	if err != nil || strings.Contains(legacy, "p_0002") {
		t.Fatal(legacy, err)
	}
	for i := range layout {
		proof, err := ProjectionArtifactProof(layout, i)
		if err != nil || strings.Contains(proof, "raw_bytes") || !strings.Contains(proof, "revision BIGINT") || strings.Contains(proof, "json_object(") {
			t.Fatal(proof, err)
		}
	}
	for _, version := range []string{"", "unknown"} {
		if _, err := ProjectionArtifactColumns(version, layout); err == nil {
			t.Fatal("unknown version accepted")
		}
	}
	layout[1].Alias = "caller SQL"
	if _, err := ProjectionArtifactColumns(queryspec.TypedArtifactVersion, layout); err == nil {
		t.Fatal("unsafe registry accepted")
	}
	if _, err := ProjectionArtifactProof(layout, 1); err == nil {
		t.Fatal("unsafe proof accepted")
	}
}
