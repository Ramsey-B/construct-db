package lakecontract

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

type layoutRequestPhase struct {
	Phase     string `json:"phase"`
	Index     int    `json:"index"`
	End       bool   `json:"end"`
	OffsetUS  int64  `json:"offset_us"`
	ElapsedUS int64  `json:"elapsed_us"`
}

type layoutRequestTrace struct {
	Reader    int                  `json:"reader"`
	Sequence  uint64               `json:"sequence"`
	Status    int                  `json:"status"`
	ElapsedUS int64                `json:"elapsed_us"`
	Overflow  bool                 `json:"overflow"`
	Phases    []layoutRequestPhase `json:"phases"`
}

type layoutTraceWriter struct {
	http.ResponseWriter
	status int
}

func (w *layoutTraceWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// Request-local wall clock only. Aggregate I/O/CPU are deliberately NOT sampled
// here: overlapping requests would make those samples falsely attributable.
func observeLayoutRequests(next http.Handler, reader int, emit func(layoutRequestTrace)) http.Handler {
	var sequence atomic.Uint64
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/collections/exhibitions/queries/snapshots/execute" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		trace := layoutRequestTrace{Reader: reader, Sequence: sequence.Add(1)}
		var mu sync.Mutex
		ctx := lakerecords.WithQueryPhaseObserver(r.Context(), func(e lakerecords.QueryPhaseEvent) {
			mu.Lock()
			defer mu.Unlock()
			if len(trace.Phases) >= 256 {
				trace.Overflow = true
				return
			}
			trace.Phases = append(trace.Phases, layoutRequestPhase{e.Phase, e.Index, e.End, time.Since(start).Microseconds(), e.Elapsed.Microseconds()})
		})
		response := &layoutTraceWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(response, r.WithContext(ctx))
		mu.Lock()
		trace.Status, trace.ElapsedUS = response.status, time.Since(start).Microseconds()
		mu.Unlock()
		emit(trace)
	})
}

func TestLayoutRequestTraceIsolation(t *testing.T) {
	var mu sync.Mutex
	var traces []layoutRequestTrace
	h := observeLayoutRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusGatewayTimeout)
	}), 2, func(trace layoutRequestTrace) { mu.Lock(); defer mu.Unlock(); traces = append(traces, trace) })
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/v2/collections/exhibitions/queries/snapshots/execute", nil))
			if w.Code != 504 {
				t.Error(w.Code)
			}
		}()
	}
	wg.Wait()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/readyz", nil))
	if len(traces) != 6 {
		t.Fatal(len(traces))
	}
	seen := map[uint64]bool{}
	for _, v := range traces {
		if v.Reader != 2 || v.Status != 504 || seen[v.Sequence] || v.Sequence < 1 || v.Sequence > 6 || v.Overflow {
			t.Fatal(v)
		}
		seen[v.Sequence] = true
	}
}
