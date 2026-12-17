package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
)

// Nine reads, no writes/workers: isolate service time on the failed baseline's
// retained corpus before another sustained run. This is not host capacity proof.
func TestLakeScaleoutServiceProfile(t *testing.T) {
	warehouse := os.Getenv("LAKE_SCALEOUT_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SCALEOUT_SERVICE_PROFILE") != "1" || warehouse == "" {
		t.Skip("explicit retained service-time diagnosis")
	}
	db := queueControl(t)
	const n = 33213
	requireLayoutPopulation(t, context.Background(), db, warehouse, n)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	s = s.WithSubtreeProjections()
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, noWorkers: true}
	h.open()
	defer h.close()
	h.server.Config.Handler = observeLayoutRequests(h.server.Config.Handler, 0, func(trace layoutRequestTrace) { b, _ := json.Marshal(trace); t.Logf("service_trace %s", b) })
	queries := layoutQueries(t, h)
	f, err := os.CreateTemp("/tmp", "scaleout-service-*.pprof")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = pprof.StartCPUProfile(f); err != nil {
		t.Fatal(err)
	}
	defer pprof.StopCPUProfile()
	t.Logf("service_profile=%s", f.Name())
	var snaps []collectionapi.QuerySnapshot
	for _, q := range queries {
		b := h.expect("primary", "exhibitions", "POST", "/queries/snapshots/start", q, "", 200)
		var got collectionapi.Result
		if json.Unmarshal(b, &got) != nil || got.Snapshot == nil {
			t.Fatal("snapshot missing")
		}
		if err = gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got); err != nil {
			t.Fatal(err)
		}
		snaps = append(snaps, *got.Snapshot)
	}
	defer func() {
		for _, s := range snaps {
			h.expect("primary", "exhibitions", "POST", "/queries/snapshots/close", map[string]string{"token": s.Token}, "", 204)
		}
	}()
	replay := func(k int) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		b, _ := json.Marshal(map[string]any{"token": snaps[k].Token, "query": queries[k]})
		wire, err := volumeReplay(ctx, h.server.URL, b)
		var got collectionapi.Result
		if err == nil {
			err = json.Unmarshal(wire, &got)
		}
		if err == nil {
			err = gradeColdVolume(n, queries[k].Plan.Mode, coldArrayRaw, got)
		}
		if err != nil {
			t.Error(err)
		}
	}
	for k := range queries {
		replay(k)
	}
	var wg sync.WaitGroup
	for k := range queries {
		wg.Add(1)
		go func(k int) { defer wg.Done(); replay(k) }(k)
	}
	wg.Wait()
	t.Log("nine exact checks required: three snapshot starts, three serial replays, one concurrent three-query wave")
}
