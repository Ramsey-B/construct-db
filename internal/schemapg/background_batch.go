package schemapg

import (
	"context"
	"encoding/json"
	"sort"

	"jsonstorage/internal/backgroundwork"
)

func (r *Repository) EnqueueBatch(ctx context.Context, requests []backgroundwork.EnqueueRequest) ([]backgroundwork.EnqueueResult, error) {
	if len(requests) == 0 || len(requests) > backgroundwork.MaxEnqueueBatch {
		return nil, backgroundwork.ErrInvalidSpec
	}
	ids, raws := make([]string, len(requests)), make([][]byte, len(requests))
	for i, request := range requests {
		var err error
		ids[i], err = request.Spec.ID()
		if err != nil || request.Priority < -1024 || request.Priority > 1024 || request.NotBefore.IsZero() || request.Spec.Tenant != requests[0].Spec.Tenant {
			return nil, backgroundwork.ErrInvalidSpec
		}
		raws[i], err = json.Marshal(request.Spec)
		if err != nil || len(raws[i]) > 128<<10 {
			return nil, backgroundwork.ErrInvalidSpec
		}
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	out := make([]backgroundwork.EnqueueResult, len(requests))
	// A candidate page can contain several downstream kinds in arbitrary field
	// order. Concurrent batches must acquire kind/group/job rows in one stable
	// order or PostgreSQL can deadlock two otherwise independent collection
	// workers. Preserve caller result order while sorting only lock acquisition.
	order := make([]int, len(requests))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := requests[order[i]].Spec, requests[order[j]].Spec
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.SchedulingGroup != b.SchedulingGroup {
			return a.SchedulingGroup < b.SchedulingGroup
		}
		if a.Target != b.Target {
			return a.Target < b.Target
		}
		return ids[order[i]] < ids[order[j]]
	})
	for _, i := range order {
		request := requests[i]
		out[i], err = r.enqueueTx(ctx, tx, request.Spec, ids[i], raws[i], request.Priority, request.NotBefore)
		if err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

var _ backgroundwork.BatchQueue = (*Repository)(nil)
