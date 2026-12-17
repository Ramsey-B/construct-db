package records

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Real DuckDB cancellation under an intentionally synthetic CPU-heavy workload.
// This measures admission latency, not representative JSON-query throughput.
func busyDatabase(s *Store, budget time.Duration, yield bool) (<-chan error, error) {
	parent, cancel := context.WithTimeout(context.Background(), budget)
	work, err := s.mu.Background(parent, "optimizer", yield)
	if err != nil {
		cancel()
		return nil, err
	}
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		defer cancel()
		conn, err := s.db.Conn(work)
		close(started)
		if err == nil {
			var value float64
			err = conn.QueryRowContext(work, `SELECT sum(i::DOUBLE) FROM range(1000000000000) t(i)`).Scan(&value)
			_ = conn.Close()
		}
		if err == nil || work.Err() == nil {
			err = fmt.Errorf("expected a context-interrupted query, got %v", err)
		} else {
			err = nil
		}
		s.mu.Unlock()
		done <- err
	}()
	<-started
	return done, nil
}

func TestSchedulerInterruptsNativeQueryAndReusesConnection(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `{"v":1}`)
	done, err := busyDatabase(s, 3*time.Second, true)
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Get(context.Background(), "t", "r")
	if err != nil || r.Revision != 1 {
		t.Fatalf("connection recovery failed: %+v %v", r, err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if s.mu.Status().OptimizerInterruptions != 1 {
		t.Fatal("query finished without cooperative interruption")
	}
}

func BenchmarkForegroundDuringBackground(b *testing.B) {
	s, err := Open("")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "r", Data: []byte(`{"v":1}`)}}, false, ""); err != nil {
		b.Fatal(err)
	}
	for _, yield := range []bool{false, true} {
		name := "nonpreemptible"
		if yield {
			name = "cooperative"
		}
		b.Run(name, func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				done, err := busyDatabase(s, 250*time.Millisecond, yield)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				r, err := s.Get(context.Background(), "t", "r")
				if err != nil || r.Revision != 1 {
					b.Fatalf("read failed: %+v %v", r, err)
				}
				b.StopTimer()
				if err = <-done; err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}
