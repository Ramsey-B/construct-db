package readcapacity

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// This is a diagnostic on a retained synthetic growth tenant, not a replacement
// acceptance arm. It changes five existing owner records through ordinary CRUD
// and reports catch-up transitions alongside the publisher's stage timings.
func TestRetainedDerivationTail(t *testing.T) {
	if os.Getenv("READ_CAPACITY_DIAGNOSE_TAIL") != "1" {
		t.Skip("explicit retained-fixture diagnostic")
	}
	if os.Getenv("CAPACITY_TENANT") == "" {
		t.Fatal("explicit retained tenant required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c := client{ctx: ctx, base: "http://127.0.0.1:19093"}
	start := time.Now()
	wait := func(limit time.Duration) bool {
		t.Helper()
		deadline := time.Now().Add(limit)
		var previous backlogObservation
		for time.Now().Before(deadline) && ctx.Err() == nil {
			b := observeBacklog(ctx, start)
			if b.Error != "" || b.Schema != previous.Schema || b.Fields != previous.Fields || b.Typed != previous.Typed || b.Counts != previous.Counts || b.Membership != previous.Membership || b.empty() {
				t.Logf("tail_queue %+v", b)
			}
			if b.empty() {
				return true
			}
			previous = b
			time.Sleep(500 * time.Millisecond)
		}
		return false
	}
	if !wait(time.Minute) {
		t.Fatal("retained tenant was not caught up before diagnostic; no writes issued")
	}
	start = time.Now()
	wanted := map[int]string{}
	for i := 27; i < 32; i++ {
		id := fmt.Sprintf("s15o%02d", i)
		var current map[string]any
		if err := c.call("GET", fmt.Sprintf("collections/owners/records/%s", id), nil, "", &current); err != nil {
			t.Fatal(err)
		}
		team, ok := current["team"].(string)
		var number int
		if _, err := fmt.Sscanf(team, "g%d", &number); !ok || err != nil || number < 120 || number > 127 {
			t.Fatal("unexpected diagnostic owner team", team)
		}
		wanted[i] = fmt.Sprintf("g%d", 120+(number-120+1)%8)
		raw := fmt.Sprintf(`{"id":"u%d","realm":"r%d","team":"%s"}`, 480+i, i%2, wanted[i])
		if _, err := c.write("owners", id, raw); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("five_owner_replacements_admitted_ms=%d", time.Since(start).Milliseconds())
	// Await ordinary publication, not merely the initially empty derived queues.
	for i := 27; i < 32; i++ {
		var got map[string]any
		want := wanted[i]
		for {
			if err := c.call("GET", fmt.Sprintf("collections/owners/records/s15o%02d", i), nil, "", &got); err != nil {
				t.Fatal(err)
			}
			if got["team"] == want {
				break
			}
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	t.Logf("raw_replacements_visible_ms=%d", time.Since(start).Milliseconds())
	if !wait(90 * time.Second) {
		t.Fatal("diagnostic tail exceeded 90 seconds; frozen growth acceptance remains unchanged at 30 seconds")
	}
	t.Logf("diagnostic_caught_up_ms=%d", time.Since(start).Milliseconds())
}
