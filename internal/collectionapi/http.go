package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// TenantResolver must authenticate/authorize the caller and return its tenant.
// There is intentionally no body/header-derived default and no built-in listener.
type TenantResolver func(*http.Request) (string, error)
type Server struct {
	records       Records
	catalog       Catalog
	executor      Executor
	tenant        TenantResolver
	mux           *http.ServeMux
	options       Options
	questionCache *questionFieldCache
	preparation   *preparationCounters
}

func New(records Records, catalog Catalog, executor Executor, tenant TenantResolver) (*Server, error) {
	return NewWithOptions(records, catalog, executor, tenant, Options{})
}

func NewWithOptions(records Records, catalog Catalog, executor Executor, tenant TenantResolver, options Options) (*Server, error) {
	if records == nil || catalog == nil || executor == nil || tenant == nil {
		return nil, errors.New("API ports and tenant resolver required")
	}
	var err error
	options.Questions, err = options.Questions.Normalize()
	if err != nil {
		return nil, err
	}
	s := &Server{records: records, catalog: catalog, executor: executor, tenant: tenant, mux: http.NewServeMux(), options: options}
	s.questionCache = newQuestionFieldCache()
	s.preparation = &preparationCounters{values: map[string]PreparationStat{}}
	base := "/v2/collections/{collection}"
	s.mux.HandleFunc("GET "+base+"/tags", s.collectionTags)
	s.mux.HandleFunc("PUT "+base+"/tags", s.collectionTags)
	s.mux.HandleFunc("POST "+base+"/records/{record}/operations", s.issue)
	s.mux.HandleFunc("GET "+base+"/records/{record}/operations/{operation}", s.receipt)
	s.mux.HandleFunc("PUT "+base+"/records/{record}", s.write)
	s.mux.HandleFunc("DELETE "+base+"/records/{record}", s.write)
	s.mux.HandleFunc("GET "+base+"/records/{record}", s.get)
	s.mux.HandleFunc("POST "+base+"/schema", s.schema)
	s.mux.HandleFunc("POST "+base+"/fields/search", s.fields)
	s.mux.HandleFunc("POST "+base+"/fields/{field}/examples", s.examples)
	s.mux.HandleFunc("POST "+base+"/fields/{field}/relationships/search", s.relationships)
	s.mux.HandleFunc("POST "+base+"/relationships/validate", s.validateRelationship)
	s.mux.HandleFunc("POST "+base+"/relationships/refine", s.refineRelationship)
	s.mux.HandleFunc("POST "+base+"/relationships/suggest", s.suggestRelationships)
	s.mux.HandleFunc("POST "+base+"/queries/automatic", s.executeAutomatic)
	s.mux.HandleFunc("POST "+base+"/queries/execute", s.execute)
	s.mux.HandleFunc("POST "+base+"/queries/pages/{action}", s.recordPage)
	s.mux.HandleFunc("POST "+base+"/queries/snapshots/{action}", s.querySnapshot)
	s.mux.HandleFunc("POST /v2/descriptions/search", s.descriptions)
	s.mux.HandleFunc("POST /v2/questions", s.question)
	s.mux.HandleFunc("POST /v2/collections/search", s.collections)
	s.mux.HandleFunc("POST /v2/relationships/search", s.relations)
	for _, method := range []string{"GET", "PUT", "DELETE"} {
		s.mux.HandleFunc(method+" /v2/descriptions/{id}", s.description)
	}
	for _, method := range []string{"GET", "PUT"} {
		s.mux.HandleFunc(method+" /v2/relationships/{id}", s.relation)
	}
	s.mux.HandleFunc("POST /v2/relationships/{id}/{action}", s.relation)
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	s.mux.ServeHTTP(w, r.WithContext(ctx))
}
func (s *Server) scope(w http.ResponseWriter, r *http.Request) (jsonprofile.Collection, bool) {
	tenant, err := s.tenant(r)
	if err != nil {
		send(w, 401, map[string]string{"error": "unauthorized"})
		return jsonprofile.Collection{}, false
	}
	c := jsonprofile.Collection{TenantID: tenant, CollectionID: r.PathValue("collection")}
	if c.Validate() != nil || r.URL.RawQuery != "" {
		fail(w, ErrInvalid)
		return c, false
	}
	return c, true
}
func (s *Server) key(w http.ResponseWriter, r *http.Request) (jsonprofile.RecordKey, bool) {
	c, ok := s.scope(w, r)
	k := jsonprofile.RecordKey{Collection: c, RecordID: r.PathValue("record")}
	if !ok {
		return k, false
	}
	if _, err := k.Encoding(); err != nil {
		fail(w, ErrInvalid)
		return k, false
	}
	return k, true
}
func read(w http.ResponseWriter, r *http.Request, max int64) ([]byte, bool) {
	if r.ContentLength > max {
		send(w, 413, map[string]string{"error": "request_too_large"})
		return nil, false
	}
	body := http.MaxBytesReader(w, r.Body, max)
	var b []byte
	var err error
	if r.ContentLength > 0 {
		// Reserve the declared payload once. The capped read below still
		// checks the actual length, including chunked bodies.
		b = make([]byte, r.ContentLength)
		_, err = io.ReadFull(body, b)
		if err == nil {
			var rest []byte
			rest, err = io.ReadAll(body)
			b = append(b, rest...)
		}
	} else {
		b, err = io.ReadAll(body)
	}
	if err != nil {
		var size *http.MaxBytesError
		if errors.As(err, &size) {
			send(w, 413, map[string]string{"error": "request_too_large"})
		} else {
			fail(w, ErrInvalid)
		}
		return nil, false
	}
	return b, true
}
func empty(w http.ResponseWriter, r *http.Request) bool {
	b, ok := read(w, r, 1)
	if !ok {
		return false
	}
	if len(b) != 0 {
		fail(w, ErrInvalid)
		return false
	}
	return true
}

// Strict envelope decoding is separate from raw-document acceptance. Arbitrary
// stored JSON can contain duplicate keys; inference will flag the ambiguity.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	b, ok := read(w, r, 64<<10)
	if !ok {
		return false
	}
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "request", CollectionID: "request"}, Slice: "request", Snapshot: "request"}, jsonprofile.DefaultLimits())
	if len(b) == 0 || p.Observe(b) != nil || !p.Summary().Complete || !strictKeys(b, reflect.TypeOf(v).Elem()) || json.Unmarshal(b, v) != nil {
		fail(w, ErrInvalid)
		return false
	}
	return true
}

// Reject case-insensitive aliases at every typed object boundary, including
// after-operation and limit envelopes; RawMessage leaves are validated separately.
func strictKeys(b []byte, t reflect.Type) bool {
	for t.Kind() == reflect.Pointer {
		if strings.TrimSpace(string(b)) == "null" {
			return true
		}
		t = t.Elem()
	}
	if t == reflect.TypeOf(json.RawMessage{}) {
		return true
	}
	if t == reflect.TypeOf(time.Time{}) {
		var value string
		if json.Unmarshal(b, &value) != nil {
			return false
		}
		_, err := time.Parse(time.RFC3339Nano, value)
		return err == nil
	}
	switch t.Kind() {
	case reflect.Struct:
		var obj map[string]json.RawMessage
		if json.Unmarshal(b, &obj) != nil || obj == nil {
			return false
		}
		fields := map[string]reflect.Type{}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name := strings.Split(f.Tag.Get("json"), ",")[0]
			if f.PkgPath != "" || name == "-" {
				continue
			}
			fields[name] = f.Type
		}
		for key, value := range obj {
			ft, ok := fields[key]
			if !ok || !strictKeys(value, ft) {
				return false
			}
		}
	case reflect.Slice:
		var values []json.RawMessage
		if json.Unmarshal(b, &values) != nil {
			return false
		}
		for _, value := range values {
			if !strictKeys(value, t.Elem()) {
				return false
			}
		}
	}
	return true
}
func (s *Server) issue(w http.ResponseWriter, r *http.Request) {
	k, ok := s.key(w, r)
	if !ok || !empty(w, r) {
		return
	}
	op, err := s.records.Issue(r.Context(), k)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 201, map[string]string{"operation_id": op})
}
func (s *Server) write(w http.ResponseWriter, r *http.Request) {
	k, ok := s.key(w, r)
	if !ok {
		return
	}
	op := r.Header.Get("Idempotency-Key")
	if op == "" || len(op) > 4096 {
		fail(w, ErrInvalid)
		return
	}
	deleting := r.Method == http.MethodDelete
	var b []byte
	if deleting {
		if !empty(w, r) {
			return
		}
	} else {
		b, ok = read(w, r, jsonprofile.MaxRecordBytes)
		if !ok {
			return
		}
		if !utf8.Valid(b) || !json.Valid(b) {
			fail(w, ErrInvalid)
			return
		}
	}
	out, err := s.records.Write(r.Context(), k, op, b, deleting)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 202, out)
}
func (s *Server) receipt(w http.ResponseWriter, r *http.Request) {
	k, ok := s.key(w, r)
	if !ok || !empty(w, r) {
		return
	}
	op := r.PathValue("operation")
	if len(op) > 4096 {
		fail(w, ErrInvalid)
		return
	}
	out, err := s.records.Receipt(r.Context(), k, op)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 200, out)
}
func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	k, ok := s.key(w, r)
	if !ok || !empty(w, r) {
		return
	}
	op := r.Header.Get("After-Operation")
	if len(op) > 4096 {
		fail(w, ErrInvalid)
		return
	}
	out, err := s.records.Get(r.Context(), k, op)
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Record-Revision", strconv.FormatInt(out.Revision, 10))
	w.WriteHeader(200)
	_, _ = w.Write(out.Raw)
}
func validAfter(c jsonprofile.Collection, after []After) bool {
	if len(after) > 64 {
		return false
	}
	for _, a := range after {
		k := jsonprofile.RecordKey{Collection: c, RecordID: a.RecordID}
		if _, err := k.Encoding(); err != nil || a.OperationID == "" || len(a.OperationID) > 4096 {
			return false
		}
	}
	return true
}
func (s *Server) schema(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in struct {
		After []After `json:"after,omitempty"`
	}
	if !decode(w, r, &in) {
		return
	}
	if !validAfter(c, in.After) {
		fail(w, ErrInvalid)
		return
	}
	out, err := s.catalog.Schema(r.Context(), c, in.After)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 200, out)
}
func (s *Server) fields(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in FieldSearch
	if !decode(w, r, &in) {
		return
	}
	if in.Generation < 1 || in.Limit < 1 || in.Limit > 100 || len(in.Text) > 256 || len(in.AfterPath) > 4096 {
		fail(w, ErrInvalid)
		return
	}
	switch in.Type {
	case "", "string", "number", "boolean", "null", "object", "array":
	default:
		fail(w, ErrInvalid)
		return
	}
	out, err := s.catalog.Fields(r.Context(), c, in)
	if err != nil {
		fail(w, err)
		return
	}
	// Defense in depth: even a different catalog adapter cannot expose values
	// through ordinary schema navigation. Do not mutate repository-owned slices.
	out.Fields = append([]jsonprofile.Field{}, out.Fields...)
	for i := range out.Fields {
		out.Fields[i].Examples = nil
	}
	send(w, 200, out)
}
func (s *Server) execute(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in struct {
		Collections          []CollectionVersion   `json:"collections,omitempty"`
		Relationships        []RelationshipVersion `json:"relationships,omitempty"`
		Generation           int64                 `json:"generation"`
		RightGeneration      int64                 `json:"right_generation,omitempty"`
		RelationshipRevision int64                 `json:"relationship_revision,omitempty"`
		RightAfter           []After               `json:"right_after,omitempty"`
		Plan                 json.RawMessage       `json:"plan"`
		After                []After               `json:"after,omitempty"`
		Limits               queryspec.Limits      `json:"limits"`
	}
	if !decode(w, r, &in) {
		return
	}
	plan, err := queryspec.Decode(in.Plan)
	query := Query{Collections: in.Collections, Relationships: in.Relationships, Generation: in.Generation, RightGeneration: in.RightGeneration, RelationshipRevision: in.RelationshipRevision, RightAfter: in.RightAfter, Plan: plan, After: in.After, Limits: in.Limits}
	if err != nil || !ValidQueryBindings(c, query) || in.Limits.Rows < 1 || in.Limits.Rows > 1000 || in.Limits.Bytes < 1 || in.Limits.Bytes > 8<<20 {
		fail(w, ErrInvalid)
		return
	}
	out, err := s.executor.Execute(r.Context(), c, query)
	if err != nil {
		if s.options.ObserveQueryFailure != nil {
			s.options.ObserveQueryFailure(err)
		}
		fail(w, err)
		return
	}
	out.ExecutedQueries = []Query{query}
	send(w, 200, out)
}
func send(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil || len(b) > 16<<20 {
		status = 500
		b = []byte(`{"error":"response_unavailable"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}
func fail(w http.ResponseWriter, err error) {
	status, code := 503, "unavailable"
	for _, rule := range []struct {
		err    error
		status int
	}{{ErrInvalid, 400}, {ErrMissing, 404}, {ErrConflict, 409}, {ErrNotReady, 409}, {ErrVisibility, 409}, {ErrCapacity, 429}, {ErrExpired, 410}, {ErrCursorExpired, 410}, {ErrUnsupported, 422}, {ErrBudget, 422}} {
		if errors.Is(err, rule.err) {
			status, code = rule.status, rule.err.Error()
			break
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		status, code = 504, "deadline_exceeded"
	}
	send(w, status, map[string]string{"error": code})
}
