package readcapacity

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

// A finite diagnostic of the retained, completed growth fixture. It is not a
// new growth verdict: no seeding, shortened workload or changed acceptance bound.
func TestRetainedRefreshTrace(t *testing.T) {
	if os.Getenv("READ_CAPACITY_REFRESH_TRACE") != "1" {
		t.Skip("requires retained final growth fixture and explicit diagnostic opt-in")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	d := growthFixture(16)
	for b := 0; b < 4; b++ {
		d["items"][fmt.Sprintf("i%03d", b)] = item(b, 1000+b)
		d["items"][fmt.Sprintf("new%d", b)] = item(256+b, 2000+b)
		delete(d["items"], fmt.Sprintf("i%03d", 240+b))
		d["owners"][fmt.Sprintf("o%02d", b)] = fmt.Sprintf(`{"id":"u%d","realm":"r%d","team":"g%d"}`, b, b%2, (b+1)%8)
		d["groups"][fmt.Sprintf("g%d", b)] = fmt.Sprintf(`{"code":"g%d","active":%t}`, b, b%2 != 0)
	}
	c := client{base: "http://127.0.0.1:19093", ctx: ctx, growth: true,
		observe: func(method, path string, elapsed time.Duration) {
			t.Logf("request %s %s elapsed_ms=%d", method, path, elapsed.Milliseconds())
		}}
	rels := []collectionapi.RelationshipVersion{{ID: "ownership", Revision: 2}, {ID: "membership", Revision: 2}}
	before, err := c.capture(d, nil, rels)
	if err != nil {
		t.Fatal(err)
	}
	tokens := []string{before.Token}
	defer func() {
		for _, token := range tokens {
			c.call("POST", "collections/items/queries/snapshots/close", map[string]string{"token": token}, "", nil)
		}
	}()
	current := before
	var mu sync.RWMutex
	var wg sync.WaitGroup
	loadCtx, stopLoad := context.WithCancel(ctx)
	defer stopLoad()
	for reader := 0; reader < 2; reader++ {
		for worker := 0; worker < 2; worker++ {
			wg.Add(1)
			go func(reader, worker int) {
				defer wg.Done()
				c := client{base: fmt.Sprintf("http://127.0.0.1:%d", 19094+reader), ctx: loadCtx}
				for turn := worker; loadCtx.Err() == nil; turn++ {
					mu.RLock()
					held := current
					mu.RUnlock()
					q := held.Q
					if turn%2 == 1 {
						q.Plan.Mode = "records"
						q.Plan.SumField = ""
						q.Plan.Predicates = append(q.Plan.Predicates[:len(q.Plan.Predicates):len(q.Plan.Predicates)], *held.RecordPredicate)
					}
					var out collectionapi.Result
					if err := c.call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": held.Token, "query": q}, "", &out); err != nil {
						if loadCtx.Err() == nil {
							t.Error(err)
						}
						return
					}
					if err := check(out, held, q.Plan.Mode); err != nil {
						t.Error(err)
						return
					}
				}
			}(reader, worker)
		}
	}
	defer wg.Wait()
	defer stopLoad()
	// A real replacement, or a frozen-shape five-operation burst. Restore each
	// exact prior record through CRUD after observation; never reset queue state.
	type operation struct{ col, id, raw string }

	var restored []operation
	defer func() {
		for i := len(restored) - 1; i >= 0; i-- {
			op := restored[i]
			if _, e := c.write(op.col, op.id, op.raw); e != nil {
				t.Error(e)
			}
		}
	}()
	start := time.Now()
	bursts := 1
	if os.Getenv("READ_CAPACITY_REFRESH_BURSTS") == "4" {
		bursts = 4
	}
	for batch := 0; batch < bursts; batch++ {
		scheduled := start.Add(time.Duration(batch) * 15 * time.Second)
		if delay := time.Until(scheduled); delay > 0 {
			time.Sleep(delay)
		}
		ops := []operation{{"items", fmt.Sprintf("i%03d", batch), item(batch, 17001+batch)}}
		if os.Getenv("READ_CAPACITY_REFRESH_BURST") == "1" {
			ops = append(ops, operation{"items", fmt.Sprintf("trace-new%d", batch), item(512+batch, 18002+batch)}, operation{"items", fmt.Sprintf("i%03d", 200+batch), ""}, operation{"owners", fmt.Sprintf("o%02d", batch), fmt.Sprintf(`{"id":"u%d","realm":"r%d","team":"g%d"}`, batch, batch%2, (batch+2)%8)}, operation{"groups", fmt.Sprintf("g%d", batch), fmt.Sprintf(`{"code":"g%d","active":%t}`, batch, batch%2 == 0)})
		}
		after := map[string][]collectionapi.After{}
		for _, op := range ops {
			original := d[op.col][op.id]
			receipt, e := c.write(op.col, op.id, op.raw)
			if e != nil {
				t.Fatal(e)
			}
			restored = append(restored, operation{op.col, op.id, original})
			after[op.col] = append(after[op.col], receipt)
			if op.raw == "" {
				delete(d[op.col], op.id)
			} else {
				d[op.col][op.id] = op.raw
			}
			t.Logf("batch=%d admitted col=%s since_ms=%d", batch, op.col, time.Since(start).Milliseconds())
		}
		refreshed, e := c.capture(d, after, rels)
		if e != nil {
			t.Fatal(e)
		}
		t.Logf("batch=%d verified_refresh_ms=%d since_ms=%d", batch, time.Since(scheduled).Milliseconds(), time.Since(start).Milliseconds())
		tokens = append(tokens, refreshed.Token)
		mu.Lock()
		current = refreshed
		mu.Unlock()
	}
}
