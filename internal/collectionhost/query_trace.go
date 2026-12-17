package collectionhost

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"jsonstorage/internal/lakerecords"
)

// Publication uses a separate budget from request traces. Idle queue claims
// have no records and must not exhaust the budget before the first write.
func publicationTrace(limit int) func(context.Context) context.Context {
	var emitted atomic.Int64
	return func(ctx context.Context) context.Context {
		if limit == 0 {
			return ctx
		}
		return lakerecords.WithPublicationObserver(ctx, func(event lakerecords.PublicationEvent) {
			if event.Started || event.Records == 0 || emitted.Load() >= int64(limit) || emitted.Add(1) > int64(limit) {
				return
			}
			log.Printf("publication_phase phase=%s records=%d elapsed_us=%d", event.Phase, event.Records, event.Elapsed.Microseconds())
		})
	}
}

// Opt-in, finite process-local diagnostics. No URL, header, query, token, SQL,
// source identity or error text is recorded. No data or admission authority.
type queryTrace struct {
	Sequence  uint64            `json:"sequence"`
	StartedMS int64             `json:"started_ms"`
	ElapsedUS int64             `json:"elapsed_us"`
	Status    int               `json:"status"`
	Overflow  bool              `json:"overflow"`
	Phases    []queryTracePhase `json:"phases"`
	starts    int
}
type queryTracePhase struct {
	Phase     string `json:"phase"`
	Index     int    `json:"index"`
	OffsetUS  int64  `json:"offset_us"`
	ElapsedUS int64  `json:"elapsed_us"`
}
type queryTracer struct {
	limit    uint64
	sequence atomic.Uint64
	emit     func(queryTrace)
	progress func(uint64, queryTracePhase)
}

// Caller holds the request-local trace mutex.
func (t *queryTracer) startPhase(trace *queryTrace, phase queryTracePhase) {
	if trace.starts == 256 {
		trace.Overflow = true
		return
	}
	trace.starts++
	if t.progress != nil {
		t.progress(trace.Sequence, phase)
	}
}

func newQueryTracer(limit int) *queryTracer {
	return &queryTracer{limit: uint64(max(0, limit)), emit: func(trace queryTrace) {
		wire, _ := json.Marshal(trace)
		log.Printf("query_trace %s", wire)
	}, progress: func(sequence uint64, phase queryTracePhase) {
		// Emit before work starts: a killed child cannot emit its final trace.
		// Same opt-in and finite request/phase limits; no SQL or user data.
		wire, _ := json.Marshal(struct {
			Sequence uint64 `json:"sequence"`
			queryTracePhase
		}{sequence, phase})
		log.Printf("query_phase_start %s", wire)
	}}
}
func (t *queryTracer) start(w http.ResponseWriter, r *http.Request) (http.ResponseWriter, *http.Request, func()) {
	if t.limit == 0 || t.sequence.Load() >= t.limit {
		return w, r, func() {}
	}
	sequence := t.sequence.Add(1)
	if sequence > t.limit {
		return w, r, func() {}
	}
	start := time.Now()
	trace := queryTrace{Sequence: sequence, StartedMS: start.UnixMilli()}
	var mu sync.Mutex
	appendPhase := func(phase string, index int, elapsed time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		if len(trace.Phases) == 256 {
			trace.Overflow = true
			return
		}
		trace.Phases = append(trace.Phases, queryTracePhase{phase, index, time.Since(start).Microseconds(), elapsed.Microseconds()})
	}
	ctx := lakerecords.WithQueryPhaseObserver(r.Context(), func(e lakerecords.QueryPhaseEvent) {
		if e.End {
			appendPhase(e.Phase, e.Index, e.Elapsed)
		} else {
			mu.Lock()
			defer mu.Unlock()
			t.startPhase(&trace, queryTracePhase{Phase: e.Phase, Index: e.Index, OffsetUS: time.Since(start).Microseconds()})
		}
	})
	ctx = lakerecords.WithQueryEngineObserver(ctx, func(e lakerecords.QueryEngineEvent) { appendPhase("engine_"+e.Phase, -1, e.Elapsed) })
	response := &queryTraceWriter{ResponseWriter: w}
	return response, r.WithContext(ctx), func() {
		mu.Lock()
		trace.ElapsedUS, trace.Status = time.Since(start).Microseconds(), response.status
		if trace.Status == 0 {
			trace.Status = http.StatusOK
		}
		// Copy before unlocking: observers must never race with JSON encoding.
		trace.Phases = append([]queryTracePhase(nil), trace.Phases...)
		out := trace
		mu.Unlock()
		t.emit(out)
	}
}

type queryTraceWriter struct {
	http.ResponseWriter
	status int
}

func (w *queryTraceWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	if status >= 200 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}
func (w *queryTraceWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}
func (w *queryTraceWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
