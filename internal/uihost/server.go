package uihost

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

type healthDatabase interface {
	PingContext(context.Context) error
}

type Server struct {
	config         Config
	db             healthDatabase
	audit          *AuditStore
	chatStore      *ChatStore
	dashboardStore *DashboardStore
	memoryStore    *MemoryStore
	skillStore     *SkillStore
	grantStore     *GrantStore
	usageStore     *UsageStore
	iconDB         *sql.DB
	uploads        *attachmentStore
	chatModel      *ChatModel
	chatHTTP       *http.Client
	activeTurns    activeTurns
	proxy          *httputil.ReverseProxy
	static         http.Handler
}

func NewServer(config Config, db healthDatabase) (*Server, error) {
	if config.ConstructDBURL == nil || config.StaticDir == "" || db == nil {
		return nil, errors.New("invalid UI host configuration")
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(request *httputil.ProxyRequest) {
			request.SetURL(config.ConstructDBURL)
			request.SetXForwarded()
			request.Out.Header.Del("X-UI-Tenant")
			request.Out.Header.Del("X-UI-User")
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			writeError(w, http.StatusBadGateway, "upstream_unavailable", "ConstructDB is unavailable")
		},
	}
	server := &Server{
		config:   config,
		db:       db,
		chatHTTP: &http.Client{Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		proxy:    proxy,
		static:   http.FileServer(http.Dir(config.StaticDir)),
	}
	if sqlDB, ok := db.(*sql.DB); ok {
		server.uploads = newAttachmentStore(config, sqlDB)
		server.iconDB = sqlDB
		server.chatStore = NewChatStore(sqlDB)
		server.dashboardStore = NewDashboardStore(sqlDB)
		server.memoryStore = NewMemoryStore(sqlDB)
		server.skillStore = NewSkillStore(sqlDB)
		server.grantStore = NewGrantStore(sqlDB)
		server.usageStore = NewUsageStore(sqlDB)
	}
	if auditDB, ok := db.(auditDatabase); ok {
		server.audit = NewAuditStore(auditDB)
	}
	return server, nil
}

func (s *Server) SetChatModel(model *ChatModel) { s.chatModel = model }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w.Header())
	switch {
	case r.URL.Path == "/livez":
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/readyz":
		s.ready(w, r)
	case r.URL.Path == "/ui/session":
		s.session(w, r)
	case strings.HasPrefix(r.URL.Path, "/ui/"):
		identity, ok := s.authorize(w, r)
		if !ok {
			return
		}
		s.handleUI(w, r, identity)
	case r.URL.Path == "/v2" || strings.HasPrefix(r.URL.Path, "/v2/"):
		identity, ok := s.authorize(w, r)
		if !ok {
			return
		}
		if target, audited := meaningMutationTarget(r); audited && s.audit != nil {
			s.proxyMeaningMutation(w, r, identity, target)
			return
		}
		s.proxy.ServeHTTP(w, r)
	default:
		s.serveSPA(w, r)
	}
}

type mutationAuditTarget struct {
	action       string
	artifactType string
	artifactID   string
}

func meaningMutationTarget(r *http.Request) (mutationAuditTarget, bool) {
	escaped := r.URL.EscapedPath()
	if r.Method == http.MethodPut && strings.HasPrefix(escaped, "/v2/collections/") && strings.HasSuffix(escaped, "/tags") {
		id := strings.TrimSuffix(strings.TrimPrefix(escaped, "/v2/collections/"), "/tags")
		return decodedMutationTarget("collection.tags.replace", "collection_tags", id)
	}
	if strings.HasPrefix(escaped, "/v2/descriptions/") {
		id := strings.TrimPrefix(escaped, "/v2/descriptions/")
		switch r.Method {
		case http.MethodPut:
			return decodedMutationTarget("description.write", "description", id)
		case http.MethodDelete:
			return decodedMutationTarget("description.delete", "description", id)
		}
	}
	if strings.HasPrefix(escaped, "/v2/relationships/") {
		rest := strings.TrimPrefix(escaped, "/v2/relationships/")
		if r.Method == http.MethodPut && !strings.Contains(rest, "/") {
			return decodedMutationTarget("relationship.write", "relationship", rest)
		}
		if r.Method == http.MethodPost {
			id, action, found := strings.Cut(rest, "/")
			if found && (action == "approve" || action == "revoke") && !strings.Contains(action, "/") {
				return decodedMutationTarget("relationship."+action, "relationship", id)
			}
		}
	}
	return mutationAuditTarget{}, false
}

func decodedMutationTarget(action, artifactType, escapedID string) (mutationAuditTarget, bool) {
	id, err := url.PathUnescape(escapedID)
	if err != nil || id == "" {
		return mutationAuditTarget{}, false
	}
	return mutationAuditTarget{action: action, artifactType: artifactType, artifactID: id}, true
}

type bufferedResponse struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (w *bufferedResponse) Header() http.Header { return w.header }
func (w *bufferedResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}
func (w *bufferedResponse) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.body.Write(body)
}

func (s *Server) proxyMeaningMutation(w http.ResponseWriter, r *http.Request, identity Identity, target mutationAuditTarget) {
	buffered := &bufferedResponse{header: make(http.Header)}
	s.proxy.ServeHTTP(buffered, r)
	status := buffered.status
	if status == 0 {
		status = http.StatusOK
	}
	s.recordMeaningAudit(r.Context(), identity, target, status)
	for key, values := range buffered.header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write(buffered.body.Bytes())
}

func (s *Server) recordMeaningAudit(parent context.Context, identity Identity, target mutationAuditTarget, status int) {
	if s.audit == nil {
		return
	}
	result := "denied"
	if status >= 200 && status < 300 {
		result = "ok"
	}
	diff, _ := json.Marshal(map[string]int{"http_status": status})
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 2*time.Second)
	err := s.audit.Append(ctx, AuditEvent{
		TenantID: identity.TenantID, UserID: identity.UserID, Action: target.action,
		ArtifactType: target.artifactType, ArtifactID: target.artifactID,
		Diff: diff, Result: result,
	})
	cancel()
	if err != nil {
		log.Printf("UI audit append failed for %s %s: %v", target.artifactType, target.action, err)
	}
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.db.PingContext(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "UI database is unavailable")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) session(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	identity, ok := s.authorize(w, r)
	if !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(identity)
}

func (s *Server) authorize(w http.ResponseWriter, r *http.Request) (Identity, bool) {
	identity, err := s.config.Identity(r)
	if err != nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="constructdb-ui"`)
		writeError(w, http.StatusUnauthorized, "unauthorized", "A valid bearer token is required")
		return Identity{}, false
	}
	return identity, true
}

func (s *Server) serveSPA(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		methodNotAllowed(w, http.MethodGet, http.MethodHead)
		return
	}
	clean := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
	// Revalidate the entry point so a reload picks up the current hashed assets.
	w.Header().Set("Cache-Control", "no-cache")
	if clean != "." && clean != "" {
		candidate := filepath.Join(s.config.StaticDir, filepath.FromSlash(clean))
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			s.static.ServeHTTP(w, r)
			return
		}
	}
	index := filepath.Join(s.config.StaticDir, "index.html")
	if _, err := os.Stat(index); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			writeError(w, http.StatusServiceUnavailable, "spa_unavailable", "UI assets have not been built")
			return
		}
		writeError(w, http.StatusInternalServerError, "spa_error", "UI assets cannot be read")
		return
	}
	http.ServeFile(w, r, index)
}

func setSecurityHeaders(header http.Header) {
	header.Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; font-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'")
	header.Set("Referrer-Policy", "no-referrer")
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("X-Frame-Options", "DENY")
}

func methodNotAllowed(w http.ResponseWriter, allowed ...string) {
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Method not allowed")
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": message})
}
