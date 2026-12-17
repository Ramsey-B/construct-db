package fileplane

import (
	"context"
	"encoding/json"
	"math"

	"jsonstorage/internal/execution/trino"
)

// This is a bounded synchronous count plan, not a general distributed aggregate
// coordinator. Keep <=16 routes and <=8 MiB total selected input. Four slices
// have at most 32 admitted files; execute the <=4 work units sequentially.
func projectedCountWorkUnits(ns, tenant string, pair RoutedPublication, c RelationalContext, proposal CollectionQueryProposal, left, right StringProjection, slices []string) ([]string, error) {
	if proposal.Result != "left_count" || len(slices) == 0 || len(slices) > 16 {
		return nil, ErrRelational
	}
	seen := map[string]bool{}
	for _, slice := range slices {
		if slice == "" || seen[slice] {
			return nil, ErrRelational
		}
		seen[slice] = true
	}
	var out []string
	for i := 0; i < len(slices); i += 4 {
		batch := slices[i:min(i+4, len(slices))]
		statement, _, _, err := projectedRelationalSQLSlices(ns, tenant, pair, batch, c, proposal, left, right, &projectedSlices{Left: batch})
		if err != nil {
			return nil, err
		}
		out = append(out, statement)
	}
	return out, nil
}

func accumulateCountUnit(total *int64, stats *trino.Stats, result trino.Result) error {
	var n *int64
	if len(result.Rows) != 1 || len(result.Rows[0]) != 1 || json.Unmarshal(result.Rows[0][0], &n) != nil || n == nil || *n < 0 || *total > math.MaxInt64-*n {
		return ErrRelational
	}
	*total += *n
	for _, v := range []struct {
		dst *int64
		n   int64
	}{
		{&stats.ProcessedRows, result.Stats.ProcessedRows}, {&stats.ProcessedBytes, result.Stats.ProcessedBytes},
		{&stats.CPUTimeMillis, result.Stats.CPUTimeMillis}, {&stats.WallTimeMillis, result.Stats.WallTimeMillis},
	} {
		if v.n < 0 || *v.dst > math.MaxInt64-v.n {
			return ErrRelational
		}
		*v.dst += v.n
	}
	stats.Nodes = max(stats.Nodes, result.Stats.Nodes)
	return nil
}

func executeCountWorkUnits(ctx context.Context, q *trino.Client, a *PreparedCollectionQuery) (trino.Result, error) {
	if a.result != "left_count" || len(a.countSQL) < 1 || len(a.countSQL) > 4 || a.InputBytes > 8<<20 {
		return trino.Result{}, ErrRelational
	}
	var count int64
	var stats trino.Stats
	for _, statement := range a.countSQL {
		part, err := q.Query(ctx, statement)
		if err != nil {
			return trino.Result{}, err
		}
		if err = accumulateCountUnit(&count, &stats, part); err != nil {
			return trino.Result{}, err
		}
	}
	stats.State = "FINISHED"
	b, _ := json.Marshal(count)
	return trino.Result{Rows: [][]json.RawMessage{{b}}, Stats: stats}, nil
}
