package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/modelwire"
)

// Run against an isolated/local UI PostgreSQL database. The provider is scripted;
// this verifies persistence and concurrency, not model classification accuracy.
func TestCollectionIconAutomaticDefaultsPostgres(t *testing.T) {
	dsn := os.Getenv("UI_ICON_TEST_DSN")
	if dsn == "" {
		t.Skip("UI_ICON_TEST_DSN is not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	identity := Identity{TenantID: randomID("icon_test_"), UserID: "test-user"}
	peer := Identity{TenantID: identity.TenantID + "_peer", UserID: "test-user"}
	defer func() {
		for _, table := range []string{"collection_icons", "collection_icon_attempts", "audit_events", "usage_events", "usage_daily"} {
			if _, err := db.Exec(`DELETE FROM ui.`+table+` WHERE tenant_id IN ($1,$2)`, identity.TenantID, peer.TenantID); err != nil {
				t.Error(err)
			}
		}
	}()
	var calls atomic.Int32
	var invalid atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	providerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			writeJSON(w, 200, map[string]any{"data": []any{map[string]any{"id": "icon-test"}}})
			return
		}
		call := calls.Add(1)
		if call == 1 {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		icon := "alert"
		if invalid.Load() {
			icon = "invented"
		}
		proposal, _ := json.Marshal(map[string]any{"icons": []string{icon}})
		writeJSON(w, 200, map[string]any{"choices": []any{map[string]any{"index": 0, "finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": string(proposal)}}}, "usage": map[string]any{"prompt_tokens": 11, "completion_tokens": 3}})
	}))
	defer providerServer.Close()
	provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: "llama_cpp", BaseURL: providerServer.URL + "/v1", Model: "icon-test"})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{iconDB: db, chatModel: NewChatModel(provider), usageStore: NewUsageStore(db)}
	done := make(chan struct{})
	go func() { defer close(done); s.initializeCollectionIcons(ctx, identity, []string{"alerts"}) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("model was not called")
	}
	// A second host/request cannot duplicate the in-flight call.
	s.initializeCollectionIcons(ctx, identity, []string{"alerts"})
	if calls.Load() != 1 {
		t.Fatal("duplicate model call")
	}
	_, err = db.ExecContext(ctx, `INSERT INTO ui.collection_icons(tenant_id,collection,icon,revision,updated_by) VALUES($1,'alerts','database',1,$2)`, identity.TenantID, identity.UserID)
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	<-done
	s.initializeCollectionIcons(ctx, identity, []string{"alerts"})
	var icon string
	if err := db.QueryRowContext(ctx, `SELECT icon FROM ui.collection_icons WHERE tenant_id=$1 AND collection='alerts'`, identity.TenantID).Scan(&icon); err != nil || icon != "database" {
		t.Fatalf("manual choice overwritten: %s %v", icon, err)
	}
	if calls.Load() != 1 {
		t.Fatal("saved choice reran inference")
	}
	// The same collection in another tenant gets its own automatic persisted default.
	if err := s.initializeCollectionIcons(ctx, peer, []string{"alerts"}); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT icon FROM ui.collection_icons WHERE tenant_id=$1 AND collection='alerts'`, peer.TenantID).Scan(&icon); err != nil || icon != "alert" {
		t.Fatalf("automatic choice not saved: %s %v", icon, err)
	}
	s.initializeCollectionIcons(ctx, peer, []string{"alerts"})
	if calls.Load() != 2 {
		t.Fatal("persisted default reran inference")
	}
	invalid.Store(true)
	s.initializeCollectionIcons(ctx, identity, []string{"unknown"})
	s.initializeCollectionIcons(ctx, identity, []string{"unknown"})
	if calls.Load() != 3 {
		t.Fatal("invalid output was not rate limited")
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM ui.collection_icons WHERE tenant_id=$1 AND collection='unknown'`, identity.TenantID).Scan(&count); err != nil || count != 0 {
		t.Fatal("invalid icon persisted")
	}
	if err := db.QueryRowContext(ctx, `SELECT sum(prompt_tokens+completion_tokens) FROM ui.usage_events WHERE tenant_id IN ($1,$2)`, identity.TenantID, peer.TenantID).Scan(&count); err != nil || count != 42 {
		t.Fatalf("usage missing: %d %v", count, err)
	}
}
