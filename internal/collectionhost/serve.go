package collectionhost

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"jsonstorage/internal/collectionapi"
)

type Worker func(context.Context) error

// Remote read ownership must recover on API-only replicas too. Discovery and
// publication remain optional; neither option suppresses source-safety work.
func (c Config) readProfileWorkers(background, recovery Worker) Worker {
	var optional Worker
	if background != nil {
		optional = func(ctx context.Context) error { return c.RunBackground(ctx, background) }
	}
	return joinWorkers(optional, recovery)
}

// RunBackground separates API/query capacity from publication/profiling capacity.
// An API-only replica still admits durable writes; another host must run the
// background workers to publish them. Do not construct background dependencies
// in this branch. Waiting preserves Serve's worker-liveness/shutdown contract.
func (c Config) RunBackground(ctx context.Context, worker Worker) error {
	if c.DisableBackgroundWorkers {
		<-ctx.Done()
		return ctx.Err()
	}
	if worker == nil {
		return errors.New("background worker required")
	}
	return worker(ctx)
}

// Serve drains HTTP before stopping workers. Queued writes remain durable and
// resume on restart; shutdown does not promise that every queued write published.
// A worker that cannot stop causes an error: the executable must exit rather than
// close dependencies beneath a live worker.
func (c Config) Serve(ctx context.Context, listener net.Listener, handler http.Handler, worker Worker) error {
	if c.Concurrent < 1 || c.Connections < c.Concurrent || handler == nil || worker == nil {
		listener.Close()
		return errors.New("invalid serving configuration")
	}
	l := &boundedListener{Listener: listener, slots: make(chan struct{}, c.Connections), done: make(chan struct{})}
	defer l.Close()
	var ready atomic.Bool
	tracer := newQueryTracer(c.QueryTraceLimit)
	tracePublication := publicationTrace(c.QueryTraceLimit)
	ready.Store(true)
	slots := make(chan struct{}, c.Concurrent)
	// Keep the same total bound: two slots are reserved, not extra capacity.
	// Generic embedded handlers retain their old single-lane behavior.
	classifier, classified := handler.(interface {
		AdmissionClass(*http.Request) collectionapi.AdmissionClass
	})
	var writeSlots, controlSlots chan struct{}
	if classified {
		if c.Concurrent < 3 {
			return errors.New("collection API requires at least three admission slots")
		}
		slots = make(chan struct{}, c.Concurrent-2)
		writeSlots, controlSlots = make(chan struct{}, 1), make(chan struct{}, 1)
	}
	srv := &http.Server{ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 35 * time.Second,
		WriteTimeout: 35 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	srv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path == "/livez" || r.URL.Path == "/readyz" {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if !ready.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !ready.Load() {
			http.Error(w, "stopping", http.StatusServiceUnavailable)
			return
		}
		if _, err := c.TenantResolver(r); err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		lane := slots
		if classified {
			switch classifier.AdmissionClass(r) {
			case collectionapi.AdmissionWrite:
				lane = writeSlots
			case collectionapi.AdmissionControl:
				lane = controlSlots
			}
		}
		if lane == slots {
			var finish func()
			w, r, finish = tracer.start(w, r)
			defer finish()
		} else if lane == writeSlots {
			r = r.WithContext(tracePublication(r.Context()))
		}
		select {
		case lane <- struct{}{}:
			defer func() { <-lane }()
			handler.ServeHTTP(w, r)
		default:
			w.Header().Set("Retry-After", "1")
			http.Error(w, "capacity unavailable", http.StatusTooManyRequests)
		}
	})
	workers, cancel := context.WithCancel(context.Background())
	defer cancel()
	workerDone := make(chan error, 1)
	httpDone := make(chan error, 1)
	go func() { workerDone <- worker(tracePublication(workers)) }()
	go func() { httpDone <- srv.Serve(l) }()
	var result error
	workerExited := false
	select {
	case <-ctx.Done():
	case <-workerDone:
		workerExited = true
		result = errors.New("collection workers stopped unexpectedly")
	case <-httpDone:
		result = errors.New("HTTP serving stopped unexpectedly")
	}
	ready.Store(false)
	drain, stopDrain := context.WithTimeout(context.Background(), 35*time.Second)
	if err := srv.Shutdown(drain); err != nil {
		srv.Close()
		result = errors.Join(result, errors.New("HTTP drain timed out"))
	}
	stopDrain()
	cancel()
	if !workerExited {
		timer := time.NewTimer(30 * time.Second)
		defer timer.Stop()
		select {
		case err := <-workerDone:
			if err != nil && !errors.Is(err, context.Canceled) {
				result = errors.Join(result, errors.New("worker shutdown failed"))
			}
		case <-timer.C:
			result = errors.Join(result, errors.New("worker shutdown timed out"))
		}
	}
	return result
}

type boundedListener struct {
	net.Listener
	slots chan struct{}
	done  chan struct{}
	once  sync.Once
}

func (l *boundedListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &boundedConn{Conn: c, release: func() { <-l.slots }}, nil
}
func (l *boundedListener) Close() error {
	var err error
	l.once.Do(func() { close(l.done); err = l.Listener.Close() })
	return err
}

type boundedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *boundedConn) Close() error { err := c.Conn.Close(); c.once.Do(c.release); return err }
