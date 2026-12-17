package collectionhost

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestQueryTraceConfiguration(t *testing.T) {
	if envConfig(t, nil).QueryTraceLimit != 0 || envConfig(t, map[string]string{"COLLECTION_QUERY_TRACE_LIMIT": "1000"}).QueryTraceLimit != 1000 {
		t.Fatal("trace opt-in")
	}
	for _, value := range []string{"-1", "1001", "true"} {
		_, err := FromEnv(func(k string) string {
			if k == "COLLECTION_QUERY_TRACE_LIMIT" {
				return value
			}
			return ""
		})
		if err == nil || err.Error() != "invalid COLLECTION_QUERY_TRACE_LIMIT" {
			t.Fatal(value, err)
		}
	}
}

func TestQueryTraceFiniteAndTransparent(t *testing.T) {
	var mu sync.Mutex
	var traces []queryTrace
	tracer := newQueryTracer(3)
	tracer.emit = func(v queryTrace) { mu.Lock(); defer mu.Unlock(); traces = append(traces, v) }
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			original := httptest.NewRecorder()
			r := httptest.NewRequest("POST", "/private/path?secret=value", nil)
			r.Header.Set("Authorization", "Bearer sensitive")
			w, next, finish := tracer.start(original, r)
			if next.Header.Get("Authorization") != r.Header.Get("Authorization") {
				t.Error("request changed")
			}
			// Engine observers are context-local; no execution needed to test trace bounds.
			if w != original {
				if w.(*queryTraceWriter).Unwrap() != original {
					t.Error("response controller")
				}
			}
			w.WriteHeader(429)
			w.WriteHeader(500)
			_, _ = w.Write([]byte("unchanged"))
			finish()
			if original.Code != 429 || original.Body.String() != "unchanged" {
				t.Error("response changed")
			}
		}()
	}
	wg.Wait()
	if len(traces) != 3 {
		t.Fatal(len(traces))
	}
	seen := map[uint64]bool{}
	for _, v := range traces {
		if v.Status != http.StatusTooManyRequests || v.StartedMS == 0 || v.Overflow || seen[v.Sequence] {
			t.Fatal(v)
		}
		seen[v.Sequence] = true
	}
	tracer = newQueryTracer(0)
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/", nil)
	nw, nr, done := tracer.start(w, r)
	done()
	if nw != w || nr != r {
		t.Fatal("disabled tracer wrapped request")
	}
}

func TestQueryTraceImplicitStatus(t *testing.T) {
	tracer := newQueryTracer(1)
	tracer.emit = func(v queryTrace) {
		if v.Status != 200 {
			t.Fatal(v)
		}
	}
	w, _, finish := tracer.start(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil))
	_, _ = w.Write([]byte("ok"))
	finish()
}

func TestQueryTraceStartsSurviveUnfinishedRequestAndAreBounded(t *testing.T) {
	tracer := newQueryTracer(1)
	trace := queryTrace{Sequence: 7}
	count := 0
	tracer.progress = func(sequence uint64, p queryTracePhase) {
		count++
		if sequence != 7 || p.Phase != "page_integrity" || p.ElapsedUS != 0 {
			t.Fatal("unexpected progress", sequence, p)
		}
	}
	tracer.emit = func(queryTrace) { t.Fatal("final trace required for progress") }
	for i := 0; i < 1024; i++ {
		tracer.startPhase(&trace, queryTracePhase{Phase: "page_integrity", Index: -1})
	}
	if count != 256 || trace.starts != 256 || !trace.Overflow || len(trace.Phases) != 0 {
		t.Fatal("unbounded or completion-dependent progress", count, trace)
	}
}
