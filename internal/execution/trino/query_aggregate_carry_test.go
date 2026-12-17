package trino

import (
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestAggregateCarriesScalarInputs(t *testing.T) {
	fields := map[string]queryspec.Field{"amount": {Path: []string{"amount"}, Type: "integer"}, "label": {Path: []string{"label"}, Type: "string"}}
	in := QueryInput{Catalog: queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{"c": {Fields: fields}}}, Sources: map[string]QuerySource{"c": {Table: TableName{"lake", "s", "c"}, TableUUID: "raw", SnapshotID: 1}}}
	for _, mode := range []string{"count", "sum"} {
		for _, grouped := range []bool{false, true} {
			p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: mode}
			if mode == "sum" {
				p.SumField = "amount"
			}
			if grouped {
				p.GroupBy = []string{"label"}
			}
			program, err := CompileQuery(in, p, queryspec.Limits{Rows: 10, Bytes: 4096})
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(program.Summary, "n0_base b JOIN") || !strings.Contains(program.Summary, "matched AS (SELECT DISTINCT * FROM matching_ids)") {
				t.Fatal("aggregate rescans root")
			}
			if (mode == "sum" || grouped) && (!strings.Contains(program.Summary, "output_0_v") || !strings.Contains(program.Summary, "output_0_k")) {
				t.Fatal("lost scalar value/state")
			}
		}
	}
}
