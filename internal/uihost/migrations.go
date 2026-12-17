package uihost

import (
	"context"
	"database/sql"
	"fmt"
)

type migration struct {
	version int
	sql     string
}

var uiMigrations = []migration{{version: 1, sql: `
CREATE TABLE ui.dashboards (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, owner_user_id TEXT NOT NULL,
 name TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', revision BIGINT NOT NULL DEFAULT 1,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,id)
);
CREATE TABLE ui.widgets (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, dashboard_id TEXT NOT NULL,
 name TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', component JSONB NOT NULL,
 queries JSONB NOT NULL, layout JSONB NOT NULL, revision BIGINT NOT NULL DEFAULT 1,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,id),
 FOREIGN KEY (tenant_id,dashboard_id) REFERENCES ui.dashboards(tenant_id,id) ON DELETE CASCADE
);
CREATE TABLE ui.chat_threads (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, owner_user_id TEXT NOT NULL, title TEXT NOT NULL,
 origin_thread_id TEXT, revision BIGINT NOT NULL DEFAULT 1,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,id),
 FOREIGN KEY (tenant_id,origin_thread_id) REFERENCES ui.chat_threads(tenant_id,id)
);
CREATE TABLE ui.chat_messages (
 tenant_id TEXT NOT NULL, thread_id TEXT NOT NULL,
 id BIGINT GENERATED ALWAYS AS IDENTITY, role TEXT NOT NULL CHECK (role IN ('user','assistant','tool')),
 content JSONB NOT NULL, tool_trace JSONB NOT NULL DEFAULT '[]', ui_context JSONB,
 in_chat_widgets JSONB NOT NULL DEFAULT '[]', created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,thread_id,id),
 FOREIGN KEY (tenant_id,thread_id) REFERENCES ui.chat_threads(tenant_id,id) ON DELETE CASCADE
);
CREATE TABLE ui.memories (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, user_id TEXT NOT NULL, label TEXT NOT NULL DEFAULT '',
 body TEXT NOT NULL, source TEXT NOT NULL CHECK (source IN ('explicit','proposed')),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (tenant_id,id)
);
CREATE TABLE ui.skills (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, owner_user_id TEXT NOT NULL, name TEXT NOT NULL,
 description TEXT NOT NULL DEFAULT '', body TEXT NOT NULL, defaults JSONB NOT NULL DEFAULT '{}',
 revision BIGINT NOT NULL DEFAULT 1, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (tenant_id,id)
);
CREATE TABLE ui.chat_skill_attachments (
 tenant_id TEXT NOT NULL, thread_id TEXT NOT NULL, skill_id TEXT NOT NULL,
 PRIMARY KEY (tenant_id,thread_id,skill_id),
 FOREIGN KEY (tenant_id,thread_id) REFERENCES ui.chat_threads(tenant_id,id) ON DELETE CASCADE,
 FOREIGN KEY (tenant_id,skill_id) REFERENCES ui.skills(tenant_id,id) ON DELETE CASCADE
);
CREATE TABLE ui.groups (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, name TEXT NOT NULL,
 PRIMARY KEY (tenant_id,id), UNIQUE (tenant_id,name)
);
CREATE TABLE ui.group_members (
 tenant_id TEXT NOT NULL, group_id TEXT NOT NULL, user_id TEXT NOT NULL,
 PRIMARY KEY (tenant_id,group_id,user_id),
 FOREIGN KEY (tenant_id,group_id) REFERENCES ui.groups(tenant_id,id) ON DELETE CASCADE
);
CREATE TABLE ui.grants (
 tenant_id TEXT NOT NULL, artifact_type TEXT NOT NULL CHECK (artifact_type IN ('dashboard','chat','skill')),
 artifact_id TEXT NOT NULL, principal_type TEXT NOT NULL CHECK (principal_type IN ('tenant','group','user')),
 principal_id TEXT NOT NULL, role TEXT NOT NULL CHECK (role IN ('viewer','editor')),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,artifact_type,artifact_id,principal_type,principal_id)
);
CREATE TABLE ui.preferences (
 tenant_id TEXT NOT NULL, user_id TEXT NOT NULL, value JSONB NOT NULL DEFAULT '{}',
 revision BIGINT NOT NULL DEFAULT 1, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,user_id)
);
CREATE TABLE ui.usage_events (
 tenant_id TEXT NOT NULL, id BIGINT GENERATED ALWAYS AS IDENTITY, ts TIMESTAMPTZ NOT NULL DEFAULT now(),
 user_id TEXT NOT NULL, thread_id TEXT, source TEXT NOT NULL CHECK (source IN ('ui_agent','planner','compaction','subagent')),
 model TEXT NOT NULL, effort TEXT NOT NULL, prompt_tokens BIGINT NOT NULL CHECK (prompt_tokens >= 0),
 completion_tokens BIGINT NOT NULL CHECK (completion_tokens >= 0), auto_reason TEXT NOT NULL DEFAULT '',
 parent_event_id BIGINT, PRIMARY KEY (tenant_id,id)
);
CREATE TABLE ui.usage_daily (
 tenant_id TEXT NOT NULL, user_id TEXT NOT NULL, day DATE NOT NULL, source TEXT NOT NULL,
 tokens_in BIGINT NOT NULL CHECK (tokens_in >= 0), tokens_out BIGINT NOT NULL CHECK (tokens_out >= 0),
 PRIMARY KEY (tenant_id,user_id,day,source)
);
CREATE TABLE ui.thread_state (
 tenant_id TEXT NOT NULL, thread_id TEXT NOT NULL, state JSONB NOT NULL,
 compacted_through BIGINT NOT NULL DEFAULT 0, revision BIGINT NOT NULL DEFAULT 1,
 PRIMARY KEY (tenant_id,thread_id),
 FOREIGN KEY (tenant_id,thread_id) REFERENCES ui.chat_threads(tenant_id,id) ON DELETE CASCADE
);
CREATE TABLE ui.attachments (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, owner_user_id TEXT NOT NULL, thread_id TEXT NOT NULL,
 sniffed_type TEXT NOT NULL, sha256 TEXT NOT NULL, size BIGINT NOT NULL CHECK (size >= 0),
 bucket_key TEXT NOT NULL, extract_key TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,id),
 FOREIGN KEY (tenant_id,thread_id) REFERENCES ui.chat_threads(tenant_id,id) ON DELETE CASCADE
);
CREATE TABLE ui.tenant_model_policies (
 tenant_id TEXT PRIMARY KEY, allow_remote BOOLEAN NOT NULL DEFAULT false,
 allow_vision BOOLEAN NOT NULL DEFAULT false, allow_web_search BOOLEAN NOT NULL DEFAULT false,
 allow_file_extract_to_model BOOLEAN NOT NULL DEFAULT false, revision BIGINT NOT NULL DEFAULT 1,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE ui.tenant_models (
 tenant_id TEXT NOT NULL, logical_id TEXT NOT NULL, enabled BOOLEAN NOT NULL DEFAULT false,
 is_default BOOLEAN NOT NULL DEFAULT false, is_planner_default BOOLEAN NOT NULL DEFAULT false,
 prefer_bedrock BOOLEAN NOT NULL DEFAULT false, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,logical_id)
);
CREATE UNIQUE INDEX tenant_models_one_default ON ui.tenant_models(tenant_id) WHERE is_default;
CREATE UNIQUE INDEX tenant_models_one_planner_default ON ui.tenant_models(tenant_id) WHERE is_planner_default;
CREATE TABLE ui.tenant_provider_secrets (
 tenant_id TEXT NOT NULL, adapter TEXT NOT NULL, ciphertext BYTEA NOT NULL, nonce BYTEA NOT NULL,
 last_four TEXT NOT NULL, updated_by TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,adapter)
);
CREATE TABLE ui.audit_events (
 tenant_id TEXT NOT NULL, id BIGINT GENERATED ALWAYS AS IDENTITY,
 ts TIMESTAMPTZ NOT NULL DEFAULT now(), user_id TEXT NOT NULL, action TEXT NOT NULL,
 artifact_type TEXT NOT NULL, artifact_id TEXT NOT NULL, diff JSONB NOT NULL DEFAULT '{}',
 result TEXT NOT NULL CHECK (result IN ('ok','denied')),
 PRIMARY KEY (tenant_id,id)
);
CREATE INDEX audit_events_tenant_time ON ui.audit_events(tenant_id,ts DESC,id DESC);
`}, {version: 2, sql: `
CREATE TABLE ui.chat_confirmations (
 tenant_id TEXT NOT NULL, id TEXT NOT NULL, owner_user_id TEXT NOT NULL,
 thread_id TEXT NOT NULL, action TEXT NOT NULL CHECK (action IN
 ('collection.tags.clear','description.delete','relationship.approve','relationship.revoke')),
 artifact_id TEXT NOT NULL, expected_revision BIGINT NOT NULL CHECK (expected_revision >= 0),
 request JSONB NOT NULL, title TEXT NOT NULL, description TEXT NOT NULL,
 confirm_label TEXT NOT NULL, danger BOOLEAN NOT NULL DEFAULT false,
 status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','accepted','rejected')),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), resolved_at TIMESTAMPTZ,
 PRIMARY KEY (tenant_id,id),
 FOREIGN KEY (tenant_id,thread_id) REFERENCES ui.chat_threads(tenant_id,id) ON DELETE CASCADE
);
CREATE INDEX chat_confirmations_thread ON ui.chat_confirmations(tenant_id,thread_id,created_at,id);
`}, {version: 3, sql: `
ALTER TABLE ui.widgets ADD COLUMN last_successful_at TIMESTAMPTZ;
`}, {version: 4, sql: `
ALTER TABLE ui.chat_confirmations DROP CONSTRAINT chat_confirmations_action_check;
ALTER TABLE ui.chat_confirmations ADD CONSTRAINT chat_confirmations_action_check CHECK (action IN
 ('collection.tags.clear','description.delete','relationship.approve','relationship.revoke','memory.accept'));
CREATE INDEX memories_owner_time ON ui.memories(tenant_id,user_id,created_at DESC,id);
`}, {version: 5, sql: `
CREATE INDEX skills_owner_time ON ui.skills(tenant_id,owner_user_id,updated_at DESC,id);
CREATE INDEX chat_skill_attachments_skill ON ui.chat_skill_attachments(tenant_id,skill_id,thread_id);
`}, {version: 6, sql: `
CREATE INDEX grants_artifact_access ON ui.grants(tenant_id,artifact_type,artifact_id,role);
CREATE INDEX grants_principal_access ON ui.grants(tenant_id,principal_type,principal_id,artifact_type,artifact_id);
CREATE INDEX group_members_user_access ON ui.group_members(tenant_id,user_id,group_id);
`}, {version: 7, sql: `
ALTER TABLE ui.chat_threads ADD COLUMN model_override TEXT NOT NULL DEFAULT 'auto';
ALTER TABLE ui.chat_threads ADD COLUMN effort_override TEXT NOT NULL DEFAULT 'auto'
 CHECK (effort_override IN ('auto','fast','default','high'));
ALTER TABLE ui.usage_events ADD COLUMN provider_called BOOLEAN NOT NULL DEFAULT true;
ALTER TABLE ui.usage_daily ADD COLUMN event_count BIGINT NOT NULL DEFAULT 0 CHECK (event_count >= 0);
ALTER TABLE ui.usage_daily ADD COLUMN provider_calls BIGINT NOT NULL DEFAULT 0 CHECK (provider_calls >= 0);
CREATE INDEX usage_events_tenant_time ON ui.usage_events(tenant_id,ts DESC,id DESC);
CREATE INDEX usage_events_user_time ON ui.usage_events(tenant_id,user_id,ts DESC,id DESC);
CREATE INDEX usage_events_thread_time ON ui.usage_events(tenant_id,thread_id,ts DESC,id DESC) WHERE thread_id IS NOT NULL;
INSERT INTO ui.usage_daily(tenant_id,user_id,day,source,tokens_in,tokens_out,event_count,provider_calls)
SELECT tenant_id,user_id,ts::date,source,sum(prompt_tokens),sum(completion_tokens),count(*),count(*) FILTER (WHERE provider_called)
FROM ui.usage_events GROUP BY tenant_id,user_id,ts::date,source
ON CONFLICT (tenant_id,user_id,day,source) DO UPDATE SET
 tokens_in=EXCLUDED.tokens_in,tokens_out=EXCLUDED.tokens_out,event_count=EXCLUDED.event_count,provider_calls=EXCLUDED.provider_calls;
`}, {version: 8, sql: `
CREATE TABLE ui.collection_icons (
 tenant_id TEXT NOT NULL, collection TEXT NOT NULL, icon TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK (revision > 0), updated_by TEXT NOT NULL,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,collection)
);
`}, {version: 9, sql: `
CREATE TABLE ui.collection_icon_attempts (
 tenant_id TEXT NOT NULL, collection TEXT NOT NULL,
 attempted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (tenant_id,collection)
);
`}, {version: 10, sql: `
ALTER TABLE ui.attachments ADD COLUMN filename TEXT NOT NULL DEFAULT 'attachment';
CREATE INDEX attachments_thread ON ui.attachments(tenant_id,thread_id,created_at);
`}, {version: 11, sql: `
CREATE TABLE ui.attachment_cleanup (
 tenant_id TEXT NOT NULL, bucket_key TEXT NOT NULL,
 PRIMARY KEY(tenant_id,bucket_key)
);
CREATE FUNCTION ui.queue_attachment_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO ui.attachment_cleanup VALUES(OLD.tenant_id,OLD.bucket_key) ON CONFLICT DO NOTHING;
 IF OLD.extract_key IS NOT NULL AND OLD.extract_key <> '' THEN
  INSERT INTO ui.attachment_cleanup VALUES(OLD.tenant_id,OLD.extract_key) ON CONFLICT DO NOTHING;
 END IF;
 RETURN OLD;
END $$;
CREATE TRIGGER cleanup_attachment AFTER DELETE ON ui.attachments
 FOR EACH ROW EXECUTE FUNCTION ui.queue_attachment_cleanup();
`}, {version: 12, sql: `
ALTER TABLE ui.chat_confirmations DROP CONSTRAINT chat_confirmations_action_check;
ALTER TABLE ui.chat_confirmations ADD CONSTRAINT chat_confirmations_action_check CHECK (action IN
 ('collection.tags.clear','description.delete','relationship.approve','relationship.revoke','memory.accept','description.create','relationship.create_draft'));
`}}

func Migrate(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin UI migration: %w", err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(731947201);
CREATE SCHEMA IF NOT EXISTS ui;
CREATE TABLE IF NOT EXISTS ui.schema_migrations (
 version INTEGER PRIMARY KEY,
 applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);`); err != nil {
		return fmt.Errorf("initialize UI migrations: %w", err)
	}
	for _, m := range uiMigrations {
		var applied bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ui.schema_migrations WHERE version=$1)`, m.version).Scan(&applied); err != nil {
			return fmt.Errorf("read UI migration %d: %w", m.version, err)
		}
		if applied {
			continue
		}
		if _, err = tx.ExecContext(ctx, m.sql); err != nil {
			return fmt.Errorf("apply UI migration %d: %w", m.version, err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO ui.schema_migrations(version) VALUES($1)`, m.version); err != nil {
			return fmt.Errorf("record UI migration %d: %w", m.version, err)
		}
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit UI migrations: %w", err)
	}
	return nil
}

func MigrationSQL() string {
	var out string
	for _, m := range uiMigrations {
		out += m.sql
	}
	return out
}
