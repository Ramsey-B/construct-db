package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"jsonstorage/internal/planner"
	"jsonstorage/internal/records"
)

const MaxRequestBytes = 8 * 1024 * 1024

type Server struct {
	store *records.Store
	mux   *http.ServeMux
}
type singleRequest struct {
	TenantID string `json:"tenant_id"`
	records.Input
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}
type batchRequest struct {
	TenantID       string          `json:"tenant_id"`
	Records        []records.Input `json:"records"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
}

func New(store *records.Store) *Server {
	return NewWithPlanner(store, nil)
}

// Providers are explicitly injected; the default local app makes no model calls.
func NewWithPlanner(store *records.Store, provider planner.Provider) *Server {
	s := &Server{store: store, mux: http.NewServeMux()}
	s.registerDescriptions()
	planning := planner.New(store, provider)
	s.mux.HandleFunc("POST /v1/queries/plan", func(w http.ResponseWriter, r *http.Request) {
		var in planner.Request
		if !decode(w, r, &in) {
			return
		}
		out, err := planning.Plan(r.Context(), in)
		if err != nil {
			fail(w, err)
			return
		}
		send(w, 200, out)
	})
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { send(w, 200, map[string]string{"status": "ok"}) })
	s.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.store.Ping(r.Context()); err != nil {
			fail(w, err)
			return
		}
		send(w, 200, map[string]string{"status": "ready", "durability": "local-volume"})
	})
	s.mux.HandleFunc("PUT /v1/records", s.write(false, false))
	s.mux.HandleFunc("POST /v1/records/batch", s.write(false, true))
	s.mux.HandleFunc("POST /v1/records/delete", s.write(true, false))
	s.mux.HandleFunc("POST /v1/records/delete-batch", s.write(true, true))
	s.mux.HandleFunc("POST /v1/records/get", s.get)
	s.mux.HandleFunc("POST /v1/catalog/fields/search", func(w http.ResponseWriter, r *http.Request) {
		var in records.CatalogRequest
		if !decode(w, r, &in) {
			return
		}
		out, err := s.store.SearchFields(r.Context(), in)
		if err != nil {
			fail(w, err)
			return
		}
		send(w, 200, out)
	})
	s.mux.HandleFunc("POST /v1/queries/validate", func(w http.ResponseWriter, r *http.Request) {
		var in records.Plan
		if !decode(w, r, &in) {
			return
		}
		out, err := s.store.ValidateQuery(r.Context(), in)
		if err != nil {
			fail(w, err)
			return
		}
		send(w, 200, out)
	})
	s.mux.HandleFunc("POST /v1/queries/execute", func(w http.ResponseWriter, r *http.Request) {
		var in records.Plan
		if !decode(w, r, &in) {
			return
		}
		out, err := s.store.ExecuteQuery(r.Context(), in)
		if err != nil {
			fail(w, err)
			return
		}
		send(w, 200, out)
	})
	s.mux.HandleFunc("GET /v1/storage/status", func(w http.ResponseWriter, r *http.Request) {
		status, err := s.store.Status(r.Context())
		if err != nil {
			fail(w, err)
			return
		}
		send(w, 200, status)
	})
	return s
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	s.mux.ServeHTTP(w, r.WithContext(ctx))
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxRequestBytes))
	if err != nil {
		var max *http.MaxBytesError
		if errors.As(err, &max) {
			fail(w, &records.Error{Code: "too_large", Message: "request exceeds 8 MiB"})
		} else {
			fail(w, &records.Error{Code: "invalid_request", Message: "cannot read request body"})
		}
		return false
	}
	// Validate duplicate keys and depth without converting expected_revision or
	// other typed envelope fields through numeric canonicalization.
	if _, err = records.CanonicalJSON(body); err != nil {
		fail(w, &records.Error{Code: "invalid_json", Message: err.Error()})
		return false
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err = d.Decode(v); err != nil {
		fail(w, &records.Error{Code: "invalid_request", Message: "request does not match the endpoint schema"})
		return false
	}
	return true
}

func (s *Server) write(deleting, batch bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var tenant, key string
		var inputs []records.Input
		if batch {
			var in batchRequest
			if !decode(w, r, &in) {
				return
			}
			tenant, key, inputs = in.TenantID, in.IdempotencyKey, in.Records
		} else {
			var in singleRequest
			if !decode(w, r, &in) {
				return
			}
			tenant, key, inputs = in.TenantID, in.IdempotencyKey, []records.Input{in.Input}
		}
		out, err := s.store.Write(r.Context(), tenant, inputs, deleting, key)
		if err != nil {
			fail(w, err)
			return
		}
		if batch {
			send(w, 200, out)
		} else {
			code := 200
			if out.Results[0].Status == "created" {
				code = 201
			}
			send(w, code, out.Results[0])
		}
	}
}
func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	var in struct {
		TenantID string `json:"tenant_id"`
		RecordID string `json:"record_id"`
	}
	if !decode(w, r, &in) {
		return
	}
	out, err := s.store.Get(r.Context(), in.TenantID, in.RecordID)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 200, out)
}
func send(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, err error) {
	code, msg, status, index := "internal_error", "internal service error", 500, (*int)(nil)
	var e *records.Error
	if errors.As(err, &e) {
		code, msg, index = e.Code, e.Message, e.Index
		switch code {
		case "not_found":
			status = 404
		case "revision_conflict", "idempotency_conflict", "stale_snapshot", "catalog_dependency":
			status = 409
		case "too_large", "result_too_large":
			status = 413
		case "budget_exceeded", "server_busy", "storage_backpressure":
			status = 429
			if code == "storage_backpressure" {
				w.Header().Set("Retry-After", "5")
			}
		case "archive_unavailable", "archive_mismatch", "planner_unavailable", "payload_accounting_invalid", "disk_pressure", "disk_space_unavailable":
			status = 503
			if code == "disk_pressure" || code == "disk_space_unavailable" {
				w.Header().Set("Retry-After", "5")
			}
		default:
			status = 400
		}
	} else if errors.Is(err, context.DeadlineExceeded) {
		code, msg, status = "timeout", "request timed out", 503
	} else if errors.Is(err, context.Canceled) {
		code, msg, status = "request_canceled", "request was canceled", 503
	} else {
		slog.Error("request failed", "error", err)
	}
	send(w, status, struct {
		Version int `json:"version"`
		Error   any `json:"error"`
	}{1, struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Index   *int   `json:"index,omitempty"`
	}{code, msg, index}})
}
