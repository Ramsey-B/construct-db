package readcapacity

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/tests/capacitymetrics"
)

func retainedFixture(t *testing.T, c client, growth int) (corpus, []collectionapi.RelationshipVersion) {
	t.Helper()
	d := growthFixture(growth)
	for i := 0; i < 4; i++ {
		for _, op := range capacityBatch(i) {
			if op.raw == "" {
				delete(d[op.col], op.id)
			} else {
				d[op.col][op.id] = op.raw
			}
		}
	}
	return d, retainedRelations(t, c)
}

func retainedRelations(t *testing.T, c client) []collectionapi.RelationshipVersion {
	t.Helper()
	var rels []collectionapi.RelationshipVersion
	for _, id := range []string{"ownership", "membership"} {
		var r schemacatalog.DeclaredRelation
		if e := c.call("GET", "relationships/"+id, nil, "", &r); e != nil {
			t.Fatal(e)
		}
		rels = append(rels, collectionapi.RelationshipVersion{ID: id, Revision: r.Revision})
	}
	return rels
}

// Replay against a completed four-burst capacity arm. Acquire a
// new pin, then alternate the same queries as the timed harness. Keep every
// observation, including first use. Only run on an otherwise idle bucket.
// Optional fifth burst requires a disposable fixture with a writer on
// 19093. Counters then include background work and are not attributable
// to individual reads. Restore the original logical records on exit.
func TestRetainedReadWork(t *testing.T) {
	arm := os.Getenv("READ_RETAINED_WORK")
	if arm == "" {
		t.Skip("requires isolated completed live-growth reader")
	}
	growth := map[string]int{"two": 1, "growth": 16}[arm]
	if growth == 0 {
		t.Fatal("unknown retained arm")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	c := client{base: "http://127.0.0.1:19094", ctx: ctx, growth: true}
	d, rels := retainedFixture(t, c, growth)
	held, e := c.capture(d, nil, rels)
	if e != nil {
		t.Fatal(e)
	}
	const path = "collections/items/queries/snapshots/"
	burst := os.Getenv("READ_RETAINED_BURST") == "1"
	var checkQuestion func(cut)
	if burst {
		if os.Getenv("CAPACITY_TENANT") == "" {
			t.Fatal("missing CAPACITY_TENANT for preparation check")
		}
		writer := client{base: "http://127.0.0.1:19093", ctx: ctx, growth: true}
		if err := c.call("POST", path+"close", map[string]string{"token": held.Token}, "", nil); err != nil {
			t.Fatal(err)
		}
		after := map[string][]collectionapi.After{}
		var undo []struct{ col, id, raw string }
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			restore := writer
			restore.ctx = cleanup
			receipts := map[string][]collectionapi.After{}
			for _, op := range undo {
				receipt, err := restore.write(op.col, op.id, op.raw)
				if err != nil {
					t.Error(err)
					continue
				}
				receipts[op.col] = append(receipts[op.col], receipt)
				if op.raw == "" {
					delete(d[op.col], op.id)
				} else {
					d[op.col][op.id] = op.raw
				}
			}
			if len(undo) > 0 {
				original, err := restore.capture(d, receipts, rels)
				if err != nil {
					t.Error(err)
					return
				}
				if err = restore.call("POST", path+"close", map[string]string{"token": original.Token}, "", nil); err != nil {
					t.Error(err)
				}
			}
		}()
		if os.Getenv("READ_DELAYED_QUESTION") == "1" {
			checkQuestion = pauseQuestion(t, c, held)
		}
		for _, op := range capacityBatch(4) {
			saved := d[op.col][op.id]
			receipt, e := writer.write(op.col, op.id, op.raw)
			if e != nil {
				t.Fatal(e)
			}
			undo = append(undo, struct{ col, id, raw string }{op.col, op.id, saved})
			after[op.col] = append(after[op.col], receipt)
			if op.raw == "" {
				delete(d[op.col], op.id)
			} else {
				d[op.col][op.id] = op.raw
			}
		}
		held, e = writer.capture(d, after, rels)
		if e != nil {
			t.Fatal(e)
		}
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		closer := c
		closer.ctx = cleanup
		if err := closer.call("POST", path+"close", map[string]string{"token": held.Token}, "", nil); err != nil {
			t.Error(err)
		}
	}()
	if checkQuestion != nil {
		checkQuestion(held)
		return
	}
	counters := func() (out [3]uint64) {
		m, e := capacitymetrics.LocalBucketCounters(ctx)
		if e != nil {
			t.Fatal(e)
		}
		for k, v := range m {
			switch {
			case strings.HasPrefix(k, "minio_api_requests_traffic_sent_bytes{"):
				out[2] += v
			case strings.HasPrefix(k, `minio_api_requests_total{name="GetObject"`):
				out[0] += v
			case strings.HasPrefix(k, `minio_api_requests_total{name="HeadObject"`):
				out[1] += v
			}
		}
		return
	}
	turns := 20
	// Also execute the same token after autonomous preparation catches up.
	// No new snapshot or expected result is acquired for this pair.
	if burst {
		turns += 2
	}
	for i := 0; i < turns; i++ {
		if i == 20 {
			tenant := os.Getenv("CAPACITY_TENANT")
			if tenant == "" {
				t.Fatal("missing CAPACITY_TENANT for preparation check")
			}
			started := time.Now()
			for {
				backlog := observeNamespaceBacklog(ctx, started, tenant)
				if backlog.Error != "" {
					t.Fatal(backlog.Error)
				}
				// The diagnostic writer runs without Spark. Only source schema,
				// typed files and posting coverage participate in these reads.
				if backlog.Schema == 0 && backlog.Typed == 0 && backlog.Fields == 0 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(250 * time.Millisecond):
				}
			}
			t.Logf("post_preparation after_ms=%d", time.Since(started).Milliseconds())
		}

		q := held.Q
		if i%2 == 1 {
			q.Plan.Mode = "records"
			q.Plan.SumField = ""
			q.Plan.Predicates = append(slices.Clone(q.Plan.Predicates), *held.RecordPredicate)
		}
		var answer collectionapi.Result
		before := counters()
		start := time.Now()
		err := c.call("POST", path+"execute", map[string]any{"token": held.Token, "query": q}, "", &answer)
		elapsed := time.Since(start)
		after := counters()
		if err != nil {
			t.Fatal(err)
		}
		if err = check(answer, held, q.Plan.Mode); err != nil {
			t.Fatal(err)
		}
		for j := range before {
			if after[j] < before[j] {
				t.Fatal("bucket counter reset")
			}
		}
		t.Logf("read_work arm=%s turn=%d mode=%s count=%d elapsed_us=%d get=%d head=%d sent=%d", arm, i, q.Plan.Mode, answer.Count, elapsed.Microseconds(), after[0]-before[0], after[1]-before[1], after[2]-before[2])
	}
}
