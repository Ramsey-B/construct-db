package authority

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

const readerPoolRequests = 32
const readerPoolIdle = time.Second

type pooledReaderRequest struct {
	Sequence int                `json:"sequence"`
	Deadline int64              `json:"deadline"`
	Request  readerQueryRequest `json:"request"`
}

type pooledReaderResponse struct {
	Sequence int             `json:"sequence"`
	Result   json.RawMessage `json:"result"`
}

func readReaderFrame(r io.Reader, limit int) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n == 0 || uint64(n) > uint64(limit) {
		return nil, ErrReaderOutputLimit
	}
	body := make([]byte, int(n))
	_, err := io.ReadFull(r, body)
	return body, err
}
func writeReaderFrame(w io.Writer, body []byte) error {
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(body)))
	for _, part := range [][]byte{header[:], body} {
		n, err := w.Write(part)
		if err != nil {
			return err
		}
		if n != len(part) {
			return io.ErrShortWrite
		}
	}
	return nil
}

// RunPooledReaderWorker retains only the engine, not a transaction or result.
// Each frame gets a fresh pinned session and must close it before responding.
// The registration protects the entire process lifetime, including idle periods.
func RunPooledReaderWorker(ctx context.Context, c ReaderWorkerConfig, token string, input io.Reader, output io.Writer) (result error) {
	if referenceReadersEnabled {
		return ErrReferenceWorker
	}
	if err := c.validate(); err != nil {
		return err
	}
	if len(token) != 64 || strings.Trim(token, "0123456789abcdef") != "" {
		return ErrReaderAdmissionClosed
	}
	pg, err := sql.Open("pgx", c.PostgresDSN)
	if err != nil {
		return ErrReaderAdmissionClosed
	}
	defer pg.Close()
	pg.SetMaxOpenConns(1)
	var db *sql.DB
	defer func() {
		if db != nil {
			result = errors.Join(result, db.Close())
		}
	}()
	tenant := ""
	for i := 0; i < readerPoolRequests; i++ {
		frame, err := readReaderFrame(input, readerRequestBytes+256)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		var req pooledReaderRequest
		if err = decodeReaderJSON(frame, &req); err != nil {
			return err
		}
		if req.Sequence != i+1 || req.Request.Version != readerQueryVersion || req.Request.Binding != c.Binding || !validID(req.Request.Tenant) || (tenant != "" && tenant != req.Request.Tenant) {
			return ErrReaderProtocol
		}
		if err = validateReaderQuery(req.Request.Query); err != nil {
			return err
		}
		tenant = req.Request.Tenant
		deadline := time.Unix(0, req.Deadline)
		if !deadline.After(time.Now()) || deadline.After(time.Now().Add(c.Budget.Timeout)) {
			return ErrReaderProtocol
		}
		work, cancel := context.WithDeadline(ctx, deadline)
		body, _ := json.Marshal(req.Request)
		if len(body) > readerRequestBytes {
			cancel()
			return ErrQueryBudget
		}
		admitted := func() error {
			check, stop := context.WithTimeout(work, time.Second)
			defer stop()
			var ok bool
			e := pg.QueryRowContext(check, `SELECT EXISTS (SELECT 1 FROM `+c.Namespace+`.reader_registrations r CROSS JOIN `+c.Namespace+`.reader_gate g CROSS JOIN `+c.Namespace+`.control c
WHERE r.token=$1 AND r.tenant=$2 AND r.deadline>clock_timestamp()
AND g.id=1 AND g.version=1 AND g.binding=$3 AND g.max_readers BETWEEN 1 AND 64
AND c.id=1 AND c.version=3 AND c.binding=$3 AND ($4 OR g.drain_token=''))`, token, tenant, c.Binding, i == 0).Scan(&ok)
			if e != nil || !ok {
				return ErrReaderAdmissionClosed
			}
			return nil
		}
		phase := time.Now()
		if err = admitted(); err != nil {
			cancel()
			return err
		}
		timing := &ReaderTiming{AdmissionMS: time.Since(phase).Milliseconds()}
		if db == nil {
			phase = time.Now()
			db, err = openWorkerLake(context.WithValue(work, readerTimingKey{}, timing), c)
			timing.EngineSetupMS = time.Since(phase).Milliseconds()
			if err != nil {
				cancel()
				return err
			}
		}
		var response bytes.Buffer
		err = serveReaderQuery(context.WithValue(work, readerTimingKey{}, timing), db, c.Budget, nil, bytes.NewReader(body), &response)
		if err == nil {
			err = admitted()
		}
		if err == nil {
			err = work.Err()
		}
		cancel()
		if err != nil {
			return err
		}
		// Last response also requires clean engine close before the final frame.
		if i == readerPoolRequests-1 {
			if err = db.Close(); err != nil {
				return err
			}
			db = nil
		}
		encoded, err := json.Marshal(pooledReaderResponse{Sequence: i + 1, Result: response.Bytes()})
		if err != nil {
			return err
		}
		if len(encoded) > readerResponseBytes {
			return ErrQueryBudget
		}
		if err = writeReaderFrame(output, encoded); err != nil {
			return err
		}
	}
	return nil
}

type readerPoolWorker struct {
	tenant        string
	expires       time.Time
	requests      int
	cancel        context.CancelFunc
	done          chan struct{}
	err           error // Written before done closes.
	input, output *os.File
}

func (w *readerPoolWorker) stop() error {
	w.cancel()
	<-w.done // RunProcess has killed/reaped before releasing the registration.
	if errors.Is(w.err, ErrReaderRelease) || errors.Is(w.err, ErrInvariant) {
		return w.err
	}
	// Cancellation can race a real worker failure. Only signal termination is
	// expected during retirement; never hide an explicit failure exit (including
	// the race detector) merely because cancellation was requested as well.
	var exit *exec.ExitError
	if errors.As(w.err, &exit) && exit.ProcessState.ExitCode() >= 0 {
		return w.err
	}
	if errors.Is(w.err, context.Canceled) || errors.Is(w.err, context.DeadlineExceeded) {
		return nil
	}
	return w.err
}

type readerPoolSlot struct {
	worker *readerPoolWorker
	busy   bool
	idle   *time.Timer
}

// ReaderPool is opt-in bounded reuse of trusted dedicated workers. Unlike the
// one-shot client, responses need clean session close, not process exit. Query
// errors/timeouts retire the worker; idle retirement starts after 1 s. Protection
// remains until confirmed exit, even if the kernel delays termination.
// Call Close before beginning retention drain or shutting down the coordinator.
type ReaderPool struct {
	guard   *ReaderGuard
	process ReaderProcess
	mu      sync.Mutex
	slots   []readerPoolSlot
	closed  bool
	err     error
	queries sync.WaitGroup
}

func NewReaderPool(g *ReaderGuard, spec ReaderProcess, slots int) (*ReaderPool, error) {
	c, err := NewReaderClient(g, spec, slots)
	if err != nil || len(spec.Args) != 0 {
		return nil, ErrInvalid
	}
	c.process.Args = []string{"--pooled"}
	return &ReaderPool{guard: g, process: c.process, slots: make([]readerPoolSlot, slots)}, nil
}

func (p *ReaderPool) start(tenant string) (*readerPoolWorker, error) {
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &readerPoolWorker{tenant: tenant, expires: time.Now().Add(p.guard.cfg.Lifetime), cancel: cancel, done: make(chan struct{}), input: inW, output: outR}
	spec := p.process
	diagnostics := &queryOutput{remaining: readerDiagnosticBytes, cancel: cancel}
	spec.Stdin, spec.Stdout, spec.Stderr = inR, outW, diagnostics
	go func() {
		w.err = p.guard.RunProcess(ctx, tenant, spec)
		if diagnostics.exceeded {
			w.err = errors.Join(w.err, ErrReaderOutputLimit)
		}
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		close(w.done)
	}()
	return w, nil
}

func (p *ReaderPool) Query(ctx context.Context, tenant string, q ReaderQuery) (ReaderQueryResult, error) {
	if !validID(tenant) {
		return ReaderQueryResult{}, ErrInvalid
	}
	if err := validateReaderQuery(q); err != nil {
		return ReaderQueryResult{}, err
	}
	work, cancel := context.WithTimeout(ctx, p.guard.cfg.Lifetime)
	defer cancel()
	if err := work.Err(); err != nil {
		return ReaderQueryResult{}, err
	}
	deadline, _ := work.Deadline()
	body, _ := json.Marshal(readerQueryRequest{readerQueryVersion, tenant, p.guard.s.Binding, q})
	if len(body) > readerRequestBytes {
		return ReaderQueryResult{}, ErrQueryBudget
	}
	p.mu.Lock()
	if p.closed || p.err != nil {
		err := errors.Join(ErrReaderAdmissionClosed, p.err)
		p.mu.Unlock()
		return ReaderQueryResult{}, err
	}
	index := -1
	for i, s := range p.slots {
		if !s.busy && s.worker != nil && s.worker.tenant == tenant {
			index = i
			break
		}
	}
	if index < 0 {
		for i, s := range p.slots {
			if !s.busy {
				index = i
				break
			}
		}
	}
	if index < 0 {
		p.mu.Unlock()
		return ReaderQueryResult{}, ErrCapacity
	}
	slot := &p.slots[index]
	if slot.idle != nil {
		slot.idle.Stop()
	}
	slot.busy = true
	p.queries.Add(1)
	w := slot.worker
	p.mu.Unlock()
	defer p.queries.Done()
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		slot.busy = false
		if slot.worker != nil && !p.closed {
			expected := slot.worker
			slot.idle = time.AfterFunc(readerPoolIdle, func() { p.retireIdle(index, expected) })
		}
	}()
	if w != nil {
		exited := false
		select {
		case <-w.done:
			exited = true
		default:
		}
		if exited || w.tenant != tenant || w.requests >= readerPoolRequests || w.expires.Before(deadline) {
			if err := w.stop(); err != nil {
				p.failSlot(index, err)
				return ReaderQueryResult{}, err
			}
			w = nil
		}
	}
	if w == nil {
		var err error
		w, err = p.start(tenant)
		p.mu.Lock()
		slot.worker = w
		if p.closed && w != nil {
			w.cancel()
		}
		p.mu.Unlock()
		if err != nil {
			return ReaderQueryResult{}, err
		}
	}
	request := pooledReaderRequest{Sequence: w.requests + 1, Deadline: deadline.UnixNano(), Request: readerQueryRequest{readerQueryVersion, tenant, p.guard.s.Binding, q}}
	frame, _ := json.Marshal(request)
	type answer struct {
		body []byte
		err  error
	}
	reply := make(chan answer, 1)
	go func() {
		err := writeReaderFrame(w.input, frame)
		var response []byte
		if err == nil {
			response, err = readReaderFrame(w.output, readerResponseBytes)
		}
		reply <- answer{response, err}
	}()
	var a answer
	select {
	case a = <-reply:
	case <-work.Done():
		cleanup := w.stop()
		<-reply
		p.failSlot(index, cleanup)
		return ReaderQueryResult{}, errors.Join(work.Err(), cleanup)
	}
	var envelope pooledReaderResponse
	err := decodeReaderJSON(a.body, &envelope)
	var result ReaderQueryResult
	if err == nil && envelope.Sequence != w.requests+1 {
		err = ErrReaderProtocol
	}
	if err == nil {
		result, err = validateReaderResult(work, envelope.Result, body, q)
	}
	if a.err != nil {
		err = a.err
	}
	if err != nil {
		cleanup := w.stop()
		p.failSlot(index, cleanup)
		return ReaderQueryResult{}, errors.Join(err, cleanup)
	}
	w.requests++
	return result, nil
}

func (p *ReaderPool) failSlot(index int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.slots[index].worker = nil
	if errors.Is(err, ErrReaderRelease) || errors.Is(err, ErrInvariant) {
		p.err = errors.Join(p.err, err)
	}
}
func (p *ReaderPool) retireIdle(index int, expected *readerPoolWorker) {
	p.mu.Lock()
	s := &p.slots[index]
	if s.busy || s.worker != expected || p.closed {
		p.mu.Unlock()
		return
	}
	s.busy = true
	p.queries.Add(1)
	p.mu.Unlock()
	err := expected.stop()
	p.mu.Lock()
	s.worker = nil
	s.busy = false
	if err != nil {
		p.err = errors.Join(p.err, err)
	}
	p.mu.Unlock()
	p.queries.Done()
}

func (p *ReaderPool) Close() error {
	p.mu.Lock()
	p.closed = true
	for i := range p.slots {
		if p.slots[i].idle != nil {
			p.slots[i].idle.Stop()
		}
		if p.slots[i].worker != nil {
			p.slots[i].worker.cancel()
		}
	}
	p.mu.Unlock()
	p.queries.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.slots {
		if w := p.slots[i].worker; w != nil {
			p.err = errors.Join(p.err, w.stop())
			p.slots[i].worker = nil
		}
	}
	return p.err
}
