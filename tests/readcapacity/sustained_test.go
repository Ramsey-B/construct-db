package readcapacity

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

// All times except ScheduledMS are durations from the actual issue time
// or, for individual HTTP operations, the duration of that operation.
type churnTiming struct {
	ScheduledMS                                 int64
	Admitted, StartAttempts                     int
	ReadStartMS, SchemaMS, VisibleMS, AnswersMS int64
	SumMS, PriorMS, RecordsMS, InventoryMS      int64
}

type churnArrival struct {
	round, admitted int
	start, ack      time.Time
	after           map[string][]collectionapi.After
	err             error
}

func admitChurn(c client, round int) churnArrival {
	b := churnArrival{round: round, start: time.Now(), after: make(map[string][]collectionapi.After)}
	for _, op := range churnBatch(round - 1) {
		r, err := c.write(op.col, op.id, op.raw)
		if err != nil {
			b.err = err
			return b
		}
		b.admitted++
		b.after[op.col] = append(b.after[op.col], r)
	}
	b.ack = time.Now()
	return b
}

// Each burst has its own deadline and receipt slot. Neither a slow request
// nor the reader consuming a previous slot can move the next deadline.
func scheduleChurn(ctx context.Context, c client, epoch time.Time, rounds int, period time.Duration, wg *sync.WaitGroup) []chan churnArrival {
	c.ctx = ctx
	slots := make([]chan churnArrival, rounds)
	for i := range slots {
		slots[i] = make(chan churnArrival, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(epoch.Add(time.Duration(i) * period))):
				slots[i] <- admitChurn(c, i+1)
			}
		}()
	}
	return slots
}

// Sample the same five queues as the drain assertion without gating writes.
func watchQueues(ctx context.Context, t *testing.T, db *sql.DB, epoch time.Time, tenant string) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b := queryBacklog(ctx, db, backlogObservation{AtMS: time.Since(epoch).Milliseconds()}, tenant)
			if ctx.Err() != nil {
				return
			}
			if b.Error != "" {
				t.Errorf("queue observation failed: %v", b.Error)
				return
			}
			data, _ := json.Marshal(b)
			t.Logf("sustained_queues %s", data)
		}
	}
}

func TestChurnIndependentArrivals(t *testing.T) {
	// Block the very first operation until the second burst has returned
	// all five receipts. The reader never drains the first slot in between.
	blocked, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/i000/operations") {
			close(blocked)
			<-release
		}
		_, _ = io.WriteString(w, `{"operation_id":"ok","revision":1}`)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	defer close(release)
	slots := scheduleChurn(ctx, client{base: server.URL}, time.Now(), 2, 10*time.Millisecond, &wg)
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("first burst did not start")
	}
	select {
	case b := <-slots[1]:
		if b.err != nil || b.round != 2 || b.admitted != 5 || len(b.after["items"]) != 3 {
			t.Fatal("second burst", b)
		}
	case <-ctx.Done():
		t.Fatal("second burst blocked by first")
	}
}

func TestChurnCheckpointTurnover(t *testing.T) {
	old, next := churnVersion{"stats", "old"}, churnVersion{"stats", "new"}
	test := func(t *testing.T, receipts []churnVersion, visible churnVersion, pass bool, want int) {
		t.Helper()
		calls := 0
		read := func() (map[churnVersion]bool, error) {
			version := receipts[min(calls, len(receipts)-1)]
			calls++
			return map[churnVersion]bool{version: true}, nil
		}
		var sample churnSample
		err := stableInventory(&sample, read, func(s *churnSample, missing map[churnVersion]bool) error {
			s.Objects++
			delete(missing, visible)
			return nil
		})
		if (err == nil) != pass || calls != want+1 || (pass && (sample.Objects != 1 || sample.InventoryAttempts != want)) {
			t.Fatalf("err=%v calls=%d objects=%d attempts=%d", err, calls, sample.Objects, sample.InventoryAttempts)
		}
	}
	test(t, []churnVersion{old, next}, next, true, 2)
	test(t, []churnVersion{old, next}, old, false, 2)
	test(t, []churnVersion{old}, next, false, 1)
	test(t, []churnVersion{old, next, old, next, old}, next, false, 4)
}

const (
	sustainedWindow   = retentionBursts * 15 * time.Second
	sustainedProtocol = "sustained-growth-protocol.json"
)

func (r armReport) window() time.Duration {
	if r.Sustained {
		return sustainedWindow
	}
	return time.Minute
}

// 0 denotes publisher-served reads, 1 denotes round-robin readers.
// Reject incomplete or mixed placements even when the reported QPS is high.
func (r armReport) captureRoute() int {
	if len(r.Batches) != retentionBursts || r.Readers < 1 {
		return -1
	}
	first := r.Batches[0].CaptureReader
	for i, b := range r.Batches {
		if b.CaptureReader != first*(1+i%r.Readers) || first < 0 || first > 1 {
			return -1
		}
	}
	return first
}

// Keep the selective reader workload unchanged. Separately check the entire
// previous joined set, paging when the larger fixture exceeds a single response.
func replayGrowth(c client, prior cut) (err error) {
	const path = "collections/items/queries/"
	var sum collectionapi.Result
	if err = c.call("POST", path+"snapshots/execute", map[string]any{"token": prior.Token, "query": prior.Q}, "", &sum); err != nil {
		return err
	}
	if err = check(sum, prior, "sum"); err != nil {
		return err
	}
	prior.SelectedRaw = nil
	q := prior.Q
	q.Plan.Mode, q.Plan.SumField = "records", ""
	var page collectionapi.RecordPage
	if err = c.call("POST", path+"snapshots/page", map[string]any{"token": prior.Token, "query": q}, "", &page); err != nil {
		return err
	}
	if cursor := page.NextCursor; cursor != "" {
		defer func() {
			if e := c.call("POST", path+"pages/close", map[string]string{"cursor": cursor}, "", nil); err == nil {
				err = e
			}
		}()
	}
	var records []collectionapi.QueryRecord
	for {
		if !page.PageComplete || page.Snapshot == nil || page.Snapshot.Token != prior.Token || !reflect.DeepEqual(page.Collections, prior.Sources) ||
			page.Returned != len(page.Records) || page.Returned < 1 || page.HasMore != (page.NextCursor != "") || len(records)+page.Returned > len(prior.Raw) {
			return fmt.Errorf("invalid pinned page after %d records", len(records))
		}
		records = append(records, page.Records...)
		if !page.HasMore {
			break
		}
		token := page.NextCursor
		page = collectionapi.RecordPage{}
		if err = c.call("POST", path+"pages/continue", map[string]string{"cursor": token}, "", &page); err != nil {
			return err
		}
	}
	return check(collectionapi.Result{Count: int64(len(records)), Complete: true, Collections: prior.Sources, Records: records}, prior, "records")
}

func runSustainedGrowth(t *testing.T, writer client, readers int, start time.Time, live *liveSuite, data corpus, initial cut, swap func(cut) (*sync.WaitGroup, cut)) []batchObservation {
	ctx, cancel := context.WithCancel(writer.ctx)
	var producers sync.WaitGroup
	defer func() { cancel(); producers.Wait() }()
	slots := scheduleChurn(ctx, writer, start, retentionBursts, 15*time.Second, &producers)
	questions := map[int]int{1: 1, 31: 2, 48: 3, 64: 4}
	out := make([]batchObservation, 0, len(slots))
	for i, slot := range slots {
		var b churnArrival
		select {
		case <-ctx.Done():
			return out
		case b = <-slot:
		}
		at := start.Add(time.Duration(i) * 15 * time.Second)
		o := batchObservation{Batch: i, ScheduledMS: int64(i) * 15000, IssueMS: b.start.Sub(at).Milliseconds(), Admitted: b.admitted}
		if b.err != nil || b.admitted != 5 || b.round != i+1 {
			o.Error = fmt.Sprintf("admission failed on burst %d: %v", i+1, b.err)
			return append(out, o)
		}
		o.AckMS = b.ack.Sub(at).Milliseconds()
		for _, op := range churnBatch(i) {
			if op.raw == "" {
				delete(data[op.col], op.id)
			} else {
				data[op.col][op.id] = op.raw
			}
		}
		// Keep the publisher dedicated to admission and derivation. Exercise
		// the same capped, already loaded API readers as ordinary clients.
		// A snapshot captured on one reader must replay on the other.
		reader := writer
		reader.ctx = ctx
		reader.base = fmt.Sprintf("http://127.0.0.1:%d", 19094+i%readers)
		o.CaptureReader = i%readers + 1
		o.CaptureStartMS = time.Since(at).Milliseconds()
		reader.observe = func(_, path string, elapsed time.Duration) {
			switch {
			case strings.HasSuffix(path, "/fields/search"):
				// Last completed lookup across the three receipt-bound schemas.
				o.SchemaReadyMS = time.Since(at).Milliseconds()
			case strings.HasSuffix(path, "/snapshots/start"):
				o.CurrentQueryMS += elapsed.Milliseconds()
			}
		}
		next, err := reader.capture(data, b.after, initial.Q.Relationships)
		reader.observe = nil
		o.VisibilityMS = time.Since(at).Milliseconds()
		if err != nil {
			o.Error = "capture: " + err.Error()
			return append(out, o)
		}
		o.Visible = true
		o.Sources = next.Sources
		o.ExpectedCount, o.ExpectedSum = len(next.Raw), next.Sum
		if question, ok := questions[b.round]; ok {
			live.launch(ctx, readers, question, next)
		}
		// No new use of the prior token can start after the atomic swap.
		uses, prior := swap(next)
		err = replayGrowth(reader, prior)
		o.ReplayMS = time.Since(at).Milliseconds() - o.VisibilityMS
		uses.Wait()
		closeErr := reader.call("POST", "collections/items/queries/snapshots/close", map[string]string{"token": prior.Token}, "", nil)
		o.AnswersMS = time.Since(at).Milliseconds()
		if err != nil || closeErr != nil {
			o.Error = fmt.Sprintf("replay: %v close: %v", err, closeErr)
			return append(out, o)
		}
		o.PinnedRecords = len(prior.Raw)
		out = append(out, o)
		t.Logf("burst=%d issue_ms=%d ack_ms=%d visible_ms=%d answers_ms=%d pinned=%d", b.round, o.IssueMS, o.AckMS, o.VisibilityMS, o.AnswersMS, o.PinnedRecords)
	}
	return out
}

func TestSustainedGrade(t *testing.T) {
	// Both requests are exact. Only the one that finishes at the deadline
	// earns throughput, even though both started in the window.
	r := armReport{Sustained: true, Drained: true, QueueSamples: []backlogObservation{{}},
		Queries: []queryObservation{
			{Exact: true, StartedMS: 1079990, LatencyMS: 10},
			{Exact: true, StartedMS: 1079991, LatencyMS: 10},
		},
	}
	for i := 0; i < 72; i++ {
		r.Batches = append(r.Batches, batchObservation{
			Batch: i, ScheduledMS: int64(i) * 15000, IssueMS: 1, AckMS: 2, Admitted: 5, Visible: true,
			VisibilityMS: 7000, AnswersMS: 15000, PinnedRecords: 128,
		})
	}
	grade(&r)
	if !r.Pass || r.ExactQPS != 1.0/1080 || r.SuccessFraction != 1 {
		t.Fatalf("pass=%v qps=%v exact=%v", r.Pass, r.ExactQPS, r.SuccessFraction)
	}
	for name, damage := range map[string]func(*armReport){
		"missed slot":        func(a *armReport) { a.Batches = a.Batches[:71] },
		"repeated slot":      func(a *armReport) { a.Batches[71] = a.Batches[70] },
		"late replay":        func(a *armReport) { a.Batches[39].AnswersMS++ },
		"missing receipt":    func(a *armReport) { a.Batches[35].Admitted-- },
		"missing originals":  func(a *armReport) { a.Batches[35].PinnedRecords = 0 },
		"failed close":       func(a *armReport) { a.Batches[0].Error = "close" },
		"failed observation": func(a *armReport) { a.QueueSamples = nil },
		"undrained":          func(a *armReport) { a.Drained = false },
	} {
		t.Run(name, func(t *testing.T) {
			a := r
			a.Batches = append([]batchObservation(nil), r.Batches...)
			damage(&a)
			grade(&a)
			if a.Pass {
				t.Fatal("damaged observation passed")
			}
		})
	}
}

func TestSustainedComparison(t *testing.T) {
	one := externalCapacityReport{Pass: true, API: armReport{Readers: 1, Sustained: true, CorpusMultiplier: 1, ExactQPS: 20}, LargeExactQPS: 106.0 / 1080}
	two := one
	two.API.Readers, two.API.ExactQPS, two.LargeExactQPS = 2, 30, 159.0/1080
	if ok, _, _ := compareExternalCapacity(one, two); !ok {
		t.Fatal("rejected exact 1.5x boundary")
	}
	one.API.Batches = make([]batchObservation, retentionBursts)
	two.API.Batches = make([]batchObservation, retentionBursts)
	if c := compareLive(one, two, two); !c.Capacity {
		t.Fatal("invalid publisher comparison")
	}
	for i := range two.API.Batches {
		two.API.Batches[i].CaptureReader = 1 + i%2
	}
	if c := compareLive(one, two, two); c.Capacity {
		t.Fatal("compared different placements")
	}
	for i := range one.API.Batches {
		one.API.Batches[i].CaptureReader = 1
	}
	two.Pass = false
	if c := compareLive(one, two, two); !c.Capacity || c.LiveAccuracy || c.Pass {
		t.Fatalf("misattributed rejection: %+v", c)
	}
	two.Pass = true
	two.LargeExactQPS = 158.0 / 1080
	if ok, _, _ := compareExternalCapacity(one, two); ok {
		t.Fatal("rounded a missing completion up")
	}
	two.LargeExactQPS = 159.0 / 1080
	two.API.Sustained = false
	if ok, _, _ := compareExternalCapacity(one, two); ok {
		t.Fatal("compared different durations")
	}
}

func TestSustainedPinnedPages(t *testing.T) {
	for _, fault := range []string{"", "duplicate", "source", "truncated", "token", "bytes", "close"} {
		t.Run("fault="+fault, func(t *testing.T) {
			prior := cut{Token: "pin", Sources: []collectionapi.CollectionVersion{{Collection: "items", Source: "s1"}}, Sum: 7,
				Raw: map[string]string{"a": "{ }", "b": "{}"}, SelectedRaw: map[string]string{"a": "{ }"}}
			closed := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				enc := json.NewEncoder(w)
				page := collectionapi.RecordPage{PageComplete: true, Returned: 1, Snapshot: &collectionapi.QuerySnapshot{Token: "pin"},
					Collections: prior.Sources, Records: []collectionapi.QueryRecord{{ID: "a", Raw: "{ }"}}}
				switch strings.TrimPrefix(r.URL.Path, "/v2/collections/items/queries/") {
				case "snapshots/execute":
					sum := "7"
					_ = enc.Encode(collectionapi.Result{Collections: prior.Sources, Count: 2, Sum: &sum, Complete: true})
				case "snapshots/page":
					if fault != "truncated" {
						page.HasMore, page.NextCursor = true, "cursor"
					}
					_ = enc.Encode(page)
				case "pages/continue":
					page.Records[0] = collectionapi.QueryRecord{ID: "b", Raw: "{}"}
					switch fault {
					case "duplicate":
						page.Records[0].ID = "a"
					case "source":
						page.Collections = nil
					case "token":
						page.Snapshot.Token = "other"
					case "bytes":
						page.Records[0].Raw = "{ }"
					}
					_ = enc.Encode(page)
				case "pages/close":
					closed <- struct{}{}
					if fault == "close" {
						w.WriteHeader(http.StatusConflict)
					}
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			err := replayGrowth(client{base: server.URL, ctx: t.Context()}, prior)
			if (err == nil) != (fault == "") || (len(closed) == 1) != (fault != "truncated") {
				t.Fatalf("err=%v closed=%d", err, len(closed))
			}
		})
	}
}
