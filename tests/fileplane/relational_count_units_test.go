package fileplane

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestCountWorkUnits(t *testing.T) {
	left := StringProjection{Scope: jsonprofile.Collection{TenantID: "t", CollectionID: "left"}, Paths: []string{`$["key"]`}}
	right := StringProjection{Scope: jsonprofile.Collection{TenantID: "t", CollectionID: "right"}, Paths: []string{`$["key"]`}}
	c := RelationalContext{Evidence: projectionContextEvidence, Relation: CollectionRelation{ID: "r", Left: "left", Right: "right", LeftField: catalogHash("t", "left", `$["key"]`), RightField: catalogHash("t", "right", `$["key"]`)}, Fields: map[string][]jsonprofile.Field{"left": projectionContractFields(left), "right": projectionContractFields(right)}}
	pair := RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 1, ItemsSnapshot: 2}, RouteVersion: 1}
	proposal := CollectionQueryProposal{Status: "ready", Relation: "r", Result: "left_count"}
	var slices []string
	for _, d := range "0123456789abcdef" {
		slices = append(slices, string(d))
	}
	parts, err := projectedCountWorkUnits("fp_1", "t", pair, c, proposal, left, right, slices)
	if err != nil || len(parts) != 4 {
		t.Fatal(parts, err)
	}
	for _, bad := range [][]string{nil, {"a", "a"}, append(slices, "g")} {
		if _, err = projectedCountWorkUnits("fp_1", "t", pair, c, proposal, left, right, bad); err == nil {
			t.Fatal("unproven disjoint count")
		}
	}
	proposal.Result = "right_count"
	if _, err = projectedCountWorkUnits("fp_1", "t", pair, c, proposal, left, right, slices); err == nil {
		t.Fatal("join-distinct count treated as additive")
	}
	var total int64
	var stats trino.Stats
	for _, n := range []string{"12", "30"} {
		if err = accumulateCountUnit(&total, &stats, trino.Result{Rows: [][]json.RawMessage{{json.RawMessage(n)}}, Stats: trino.Stats{ProcessedRows: 20, ProcessedBytes: 40}}); err != nil {
			t.Fatal(err)
		}
	}
	if total != 42 || stats.ProcessedRows != 40 || stats.ProcessedBytes != 80 {
		t.Fatal(total, stats)
	}
	for _, bad := range []string{"-1", "null", "1.5", "\"2\""} {
		if err = accumulateCountUnit(&total, &stats, trino.Result{Rows: [][]json.RawMessage{{json.RawMessage(bad)}}}); err == nil {
			t.Fatal("invalid partial count", bad)
		}
	}
	total = math.MaxInt64
	if err = accumulateCountUnit(&total, &stats, trino.Result{Rows: [][]json.RawMessage{{json.RawMessage("1")}}}); err == nil {
		t.Fatal("overflow")
	}
}

func TestCountWorkUnitFailureDoesNotReturnPartialAnswer(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			fmt.Fprint(w, `{"id":"first","columns":[{"name":"n","type":"bigint"}],"data":[[12]],"stats":{"state":"FINISHED"}}`)
		} else {
			http.Error(w, "injected failure", http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	q, err := trino.New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result, err := executeCountWorkUnits(ctx, q, &PreparedCollectionQuery{result: "left_count", countSQL: []string{"SELECT 12", "SELECT 30"}})
	if err == nil || len(result.Rows) != 0 || calls.Load() != 2 {
		t.Fatal("partial count escaped", result, err, calls.Load())
	}
}
