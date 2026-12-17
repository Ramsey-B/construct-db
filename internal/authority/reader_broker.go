package authority

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"jsonstorage/internal/records"
)

// ReaderBroker accepts only bounded typed plans from a trusted API coordinator.
// It owns the guarded pool and reader credentials; clients do not. Authentication
// is service-to-service, NOT end-user authorization. Do not expose it publicly.
type ReaderBroker struct {
	pool  *ReaderPool
	token string
	slots chan struct{}
}

func NewReaderBroker(pool *ReaderPool, token string, slots int) (*ReaderBroker, error) {
	if pool == nil || pool.guard == nil || pool.guard.s == nil || len(token) < 32 || len(token) > 256 || strings.ContainsAny(token, " \r\n\t") || slots < 1 || slots > 64 {
		return nil, ErrInvalid
	}
	return &ReaderBroker{pool: pool, token: token, slots: make(chan struct{}, slots)}, nil
}

func (b *ReaderBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Authenticate before reading bodies or allocating query work. Never log tokens.
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+b.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != "/query" || r.URL.RawQuery != "" {
		http.Error(w, "unsupported request", http.StatusBadRequest)
		return
	}
	select {
	case b.slots <- struct{}{}:
	default:
		http.Error(w, "capacity", http.StatusTooManyRequests)
		return
	}
	defer func() { <-b.slots }()
	ctx, cancel := context.WithTimeout(r.Context(), DefaultQueryBudget().Timeout)
	defer cancel()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, readerRequestBytes))
	if err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	var req readerQueryRequest
	if decodeReaderJSON(body, &req) != nil || req.Version != readerQueryVersion || req.Binding != b.pool.guard.s.Binding || !validID(req.Tenant) || validateReaderQuery(req.Query) != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	out, err := b.pool.Query(ctx, req.Tenant, req.Query)
	if err != nil {
		status := http.StatusBadGateway
		switch {
		case errors.Is(err, ErrCapacity):
			status = http.StatusTooManyRequests
		case errors.Is(err, ErrReaderAdmissionClosed):
			status = http.StatusServiceUnavailable
		case errors.Is(err, context.DeadlineExceeded):
			status = http.StatusGatewayTimeout
		}
		http.Error(w, "reader unavailable", status)
		return
	}
	out.RequestHash = records.Hash(body) // Bind the HTTP request bytes, not pool re-encoding.
	encoded, err := json.Marshal(out)
	if err != nil || len(encoded) > readerResponseBytes || ctx.Err() != nil {
		http.Error(w, "reader unavailable", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(encoded)
}

// RemoteReader has no lake handle, child-process configuration, or bucket key.
// Endpoint/token are trusted deployment settings, never model-controlled. HTTP
// is allowed only by explicit local-test configuration; production requires HTTPS.
type RemoteReader struct {
	s               *Store
	endpoint, token string
	client          *http.Client
	slots           chan struct{}
}

func NewRemoteReader(s *Store, endpoint, token string, slots int, allowLocalHTTP bool) (*RemoteReader, error) {
	u, err := url.Parse(endpoint)
	if s == nil || err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") || (u.Scheme != "https" && !(allowLocalHTTP && u.Scheme == "http")) || len(token) < 32 || len(token) > 256 || strings.ContainsAny(token, " \r\n\t") || slots < 1 || slots > 64 {
		return nil, ErrInvalid
	}
	transport := &http.Transport{Proxy: nil, MaxConnsPerHost: slots, MaxIdleConnsPerHost: slots, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: 30 * time.Second, MaxResponseHeaderBytes: 16 << 10, DisableCompression: true}
	client := &http.Client{Transport: transport, Timeout: 35 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &RemoteReader{s: s, endpoint: strings.TrimRight(endpoint, "/") + "/query", token: token, client: client, slots: make(chan struct{}, slots)}, nil
}

func (r *RemoteReader) readerStore() *Store {
	if r == nil {
		return nil
	}
	return r.s
}
func (r *RemoteReader) guardedQuery(ctx context.Context, tenant string, q ReaderQuery) (ReaderQueryResult, error) {
	return r.Query(ctx, tenant, q)
}
func (r *RemoteReader) Close() { r.client.CloseIdleConnections() }

func (r *RemoteReader) Query(ctx context.Context, tenant string, q ReaderQuery) (ReaderQueryResult, error) {
	if err := ctx.Err(); err != nil {
		return ReaderQueryResult{}, err
	}
	if !validID(tenant) || validateReaderQuery(q) != nil {
		return ReaderQueryResult{}, ErrInvalid
	}
	select {
	case r.slots <- struct{}{}:
	default:
		return ReaderQueryResult{}, ErrCapacity
	}
	defer func() { <-r.slots }()
	body, err := json.Marshal(readerQueryRequest{readerQueryVersion, tenant, r.s.Binding, q})
	if err != nil || len(body) > readerRequestBytes {
		return ReaderQueryResult{}, ErrQueryBudget
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, bytes.NewReader(body))
	if err != nil {
		return ReaderQueryResult{}, ErrInvalid
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ReaderQueryResult{}, ctx.Err()
		}
		return ReaderQueryResult{}, ErrReaderProtocol // Do not leak endpoint/transport diagnostics.
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		switch resp.StatusCode {
		case http.StatusTooManyRequests:
			return ReaderQueryResult{}, ErrCapacity
		case http.StatusServiceUnavailable:
			return ReaderQueryResult{}, ErrReaderAdmissionClosed
		case http.StatusGatewayTimeout:
			return ReaderQueryResult{}, context.DeadlineExceeded
		default:
			return ReaderQueryResult{}, ErrReaderProtocol
		}
	}
	encoded, err := io.ReadAll(io.LimitReader(resp.Body, readerResponseBytes+1))
	if err != nil {
		return ReaderQueryResult{}, ErrReaderProtocol
	}
	if len(encoded) > readerResponseBytes {
		return ReaderQueryResult{}, ErrReaderOutputLimit
	}
	return validateReaderResult(ctx, encoded, body, q)
}
