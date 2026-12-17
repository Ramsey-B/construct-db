package trino

import (
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestPreparedRecordHydrationCompile(t *testing.T) {
	layout := []queryspec.Projection{{Alias: "p_0001", Path: []string{"cost"}, Type: "integer"}}
	artifact := queryspec.ScalarArtifact{Version: queryspec.ScalarArtifactVersion, TableUUID: "raw-uuid", SnapshotID: 17, Location: "s3://bucket/artifact.parquet", LayoutHash: queryspec.ScalarLayoutHash(layout), RowCount: 10}
	in := QueryInput{Catalog: queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{"c": {ValidateTypes: true, Fields: map[string]queryspec.Field{"cost": {Path: []string{"cost"}, Type: "integer"}}}}}, Sources: map[string]QuerySource{"c": {
		Table: TableName{"lake", "test", "raw"}, SnapshotID: 17, TableUUID: "raw-uuid",
		Prepared: &PreparedQuerySource{Table: TableName{"lake", "test", "prepared"}, SnapshotID: 23, Artifact: artifact, Layout: layout},
	}}}
	plan := queryspec.Plan{Collection: "c", Output: "left", Mode: "records", Predicates: []queryspec.Predicate{{Side: "left", Field: "cost", Op: "gt", Value: []byte("0")}}}
	limits := queryspec.Limits{Rows: 2, Bytes: 4096}
	regular, err := CompileQuery(in, plan, limits)
	if err != nil {
		t.Fatal(err)
	}
	page, err := CompileRecordPage(in, plan, queryspec.RecordPageRequest{AfterID: "0", Limits: limits})
	if err != nil || !reflect.DeepEqual(page.Integrity, regular.Integrity) {
		t.Fatal("page weakened full-selection integrity", err)
	}
	for _, p := range []QueryProgram{regular, page} {
		if !reflect.DeepEqual(p.PreparedCollections, []string{"c"}) || len(p.Integrity) != 2 {
			t.Fatal("record query bypassed prepared selection")
		}
		for _, sql := range []string{p.Summary, p.payload} {
			for _, want := range []string{"LIMIT 3", `LEFT JOIN "lake"."test"."raw" FOR VERSION AS OF 17`, "FOR VERSION AS OF 23", "hydration_invalid", "r.content_hash IS DISTINCT FROM b.content_hash", "r.revision IS DISTINCT FROM b.revision", "count(*) OVER (PARTITION BY b.id)<>1"} {
				if !strings.Contains(sql, want) {
					t.Fatalf("missing %s", want)
				}
			}
			if strings.Contains(sql, "json_extract(") {
				t.Fatal("prepared filtering re-extracted raw fields")
			}
		}
		if strings.Contains(p.Integrity[1], "LIMIT") || !strings.Contains(p.Integrity[1], "SELECT DISTINCT id FROM matching_ids") {
			t.Fatal("off-page integrity lost")
		}
	}
}
