package schemapg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
)

func TestBackgroundBatchPostgres(t *testing.T) {
	if os.Getenv("SCHEMA_TEST_POSTGRES_DSN") == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", os.Getenv("SCHEMA_TEST_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	ns := fmt.Sprintf("enqueue-batch-%d", time.Now().UnixNano())
	r, _ := New(db, ns)
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, table := range []string{"background_jobs", "background_group_turns", "background_kind_service"} {
			if _, e := db.ExecContext(context.Background(), "DELETE FROM json_schema."+table+" WHERE namespace=$1", ns); e != nil {
				t.Error(e)
			}
		}
	}()
	request := func(tenant, target, revision string) backgroundwork.EnqueueRequest {
		return backgroundwork.EnqueueRequest{Spec: backgroundwork.JobSpec{Tenant: tenant, Kind: "validate", HandlerVersion: 1, Target: target, SchedulingGroup: "group", PolicyRevision: "v1", Inputs: []backgroundwork.Revision{{Name: "source", Value: revision}}, Required: backgroundwork.Budget{WallTime: time.Second}}, NotBefore: time.Now()}
	}
	a, b := request("t", "a", "v1"), request("t", "b", "v1")
	bad := b
	bad.Priority = 1025
	for _, input := range [][]backgroundwork.EnqueueRequest{nil, make([]backgroundwork.EnqueueRequest, 33), {a, bad}, {a, request("other", "b", "v1")}} {
		if out, e := r.EnqueueBatch(ctx, input); !errors.Is(e, backgroundwork.ErrInvalidSpec) || out != nil {
			t.Fatal("invalid batch accepted", out, e)
		}
	}
	var count int
	if e := db.QueryRowContext(ctx, "SELECT count(*) FROM json_schema.background_jobs WHERE namespace=$1", ns).Scan(&count); e != nil || count != 0 {
		t.Fatal("invalid batch partially committed", count, e)
	}
	created, err := r.EnqueueBatch(ctx, []backgroundwork.EnqueueRequest{a, b})
	if err != nil || len(created) != 2 || !created[0].Created || !created[1].Created {
		t.Fatal(created, err)
	}
	b.Priority = 7
	duplicate, err := r.EnqueueBatch(ctx, []backgroundwork.EnqueueRequest{a, b})
	if err != nil || len(duplicate) != 2 || duplicate[0].Created || duplicate[1].Created || duplicate[0].JobID != created[0].JobID || duplicate[1].JobID != created[1].JobID {
		t.Fatal("batch retry changed identities", duplicate, err)
	}
	claim, found, err := r.Claim(ctx, time.Minute)
	if err != nil || !found || claim.JobID != created[1].JobID {
		t.Fatal("duplicate priority upgrade lost", claim, found, err)
	}
	b.Spec.Inputs[0].Value = "v2"
	replaced, err := r.EnqueueBatch(ctx, []backgroundwork.EnqueueRequest{b, a})
	if err != nil || !replaced[0].Created || replaced[0].Superseded != 1 || replaced[1].Created {
		t.Fatal("supersession changed", replaced, err)
	}
	if err := r.Complete(ctx, claim, backgroundwork.Complete("old"), backgroundwork.Usage{}); !errors.Is(err, backgroundwork.ErrStaleClaim) {
		t.Fatal("superseded lease published", err)
	}
	// Opposite caller order must not become opposite database lock order.
	mixed := func(reverse bool, suffix string) []backgroundwork.EnqueueRequest {
		var batch []backgroundwork.EnqueueRequest
		for _, kind := range []string{"relationship_context", "relationship_validate"} {
			for i := 0; i < 8; i++ {
				v := request("deadlock", fmt.Sprintf("%s-%s-%d", suffix, kind, i), "v1")
				v.Spec.Kind = kind
				v.Spec.SchedulingGroup = fmt.Sprintf("group-%d", i%4)
				batch = append(batch, v)
			}
		}
		if reverse {
			for i, j := 0, len(batch)-1; i < j; i, j = i+1, j-1 {
				batch[i], batch[j] = batch[j], batch[i]
			}
		}
		return batch
	}
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, e := r.EnqueueBatch(ctx, mixed(i == 1, fmt.Sprint(i)))
			errs <- e
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal("stable batch lock order", e)
		}
	}
	// Fresh durable inserts, not replay of already-coalesced jobs. Each arm has
	// the same 128 jobs/four groups in its own tenant; no timing assertion.
	for _, size := range []int{1, 4, 8, 16, 32} {
		start := time.Now()
		for i := 0; i < 128; i += size {
			batch := make([]backgroundwork.EnqueueRequest, size)
			for j := range batch {
				batch[j] = request(fmt.Sprintf("cost-%d", size), fmt.Sprintf("job-%03d", i+j), "v1")
				batch[j].Spec.SchedulingGroup = fmt.Sprintf("group-%d", (i+j)%4)
			}
			if size == 1 {
				v := batch[0]
				_, err = r.Enqueue(ctx, v.Spec, v.Priority, v.NotBefore)
			} else {
				_, err = r.EnqueueBatch(ctx, batch)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("fresh_jobs=128 batch_size=%d elapsed_ms=%.3f", size, float64(time.Since(start))/float64(time.Millisecond))
	}
}
