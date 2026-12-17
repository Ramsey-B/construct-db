package uihost

import (
	"strings"
	"testing"
)

func TestMigrationTenantBoundaries(t *testing.T) {
	sql := MigrationSQL()
	tables := []string{
		"collection_icons", "collection_icon_attempts", "dashboards", "widgets", "chat_threads", "chat_messages", "memories", "skills",
		"chat_skill_attachments", "groups", "group_members", "grants", "preferences",
		"usage_events", "usage_daily", "thread_state", "attachments", "tenant_model_policies",
		"tenant_models", "tenant_provider_secrets", "audit_events", "chat_confirmations",
	}
	for _, table := range tables {
		start := strings.Index(sql, "CREATE TABLE ui."+table+" (")
		if start < 0 {
			t.Errorf("migration is missing ui.%s", table)
			continue
		}
		end := strings.Index(sql[start:], "\n);")
		if end < 0 || !strings.Contains(sql[start:start+end], "tenant_id") {
			t.Errorf("ui.%s does not carry tenant_id", table)
		}
	}
	for _, parent := range []string{"dashboards", "chat_threads", "skills", "groups"} {
		if !strings.Contains(sql, "REFERENCES ui."+parent+"(tenant_id,id)") {
			t.Errorf("parent reference to ui.%s is not tenant-scoped", parent)
		}
	}
	if strings.Contains(sql, "REFERENCES ui.dashboards(id)") || strings.Contains(sql, "REFERENCES ui.chat_threads(id)") {
		t.Fatal("found a cross-tenant-capable parent reference")
	}
}

func TestMigrationUsesViewerEditorGrantVocabulary(t *testing.T) {
	sql := MigrationSQL()
	if !strings.Contains(sql, "role IN ('viewer','editor')") {
		t.Fatal("grant role constraint does not match the UI contract")
	}
	if strings.Contains(sql, "role IN ('read','edit')") {
		t.Fatal("obsolete grant vocabulary found")
	}
}

func TestMigrationPersistsWidgetFreshnessWithoutResultRows(t *testing.T) {
	sql := MigrationSQL()
	if !strings.Contains(sql, "ALTER TABLE ui.widgets ADD COLUMN last_successful_at TIMESTAMPTZ") {
		t.Fatal("widget freshness timestamp migration is missing")
	}
	if strings.Contains(sql, "last_result") || strings.Contains(sql, "result_cache") {
		t.Fatal("dashboard migration introduced a result cache")
	}
}

func TestMigrationAllowsConfirmedMemoryProposals(t *testing.T) {
	sql := MigrationSQL()
	if !strings.Contains(sql, "'memory.accept'") || !strings.Contains(sql, "memories_owner_time") {
		t.Fatal("memory confirmation or per-user listing migration is missing")
	}
}

func TestMigrationIndexesOwnedSkillsAndAttachments(t *testing.T) {
	sql := MigrationSQL()
	if !strings.Contains(sql, "skills_owner_time") || !strings.Contains(sql, "chat_skill_attachments_skill") {
		t.Fatal("skill owner or attachment index is missing")
	}
}

func TestMigrationIndexesSharingAccessPaths(t *testing.T) {
	sql := MigrationSQL()
	for _, index := range []string{"grants_artifact_access", "grants_principal_access", "group_members_user_access"} {
		if !strings.Contains(sql, index) {
			t.Fatalf("sharing access index %s is missing", index)
		}
	}
}

func TestMigrationAddsUsageRollupsAndThreadOverrides(t *testing.T) {
	sql := MigrationSQL()
	for _, evidence := range []string{"model_override", "effort_override", "provider_called", "usage_events_user_time", "event_count", "ON CONFLICT (tenant_id,user_id,day,source)"} {
		if !strings.Contains(sql, evidence) {
			t.Fatalf("U13 migration evidence %q is missing", evidence)
		}
	}
}

func TestAuditWriterRejectsInvalidEventsBeforeDatabaseAccess(t *testing.T) {
	store := NewAuditStore(nil)
	if err := store.Append(t.Context(), AuditEvent{}); err == nil {
		t.Fatal("invalid audit event was accepted")
	}
}
