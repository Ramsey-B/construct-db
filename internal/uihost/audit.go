package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

type AuditEvent struct {
	TenantID     string
	UserID       string
	Action       string
	ArtifactType string
	ArtifactID   string
	Diff         json.RawMessage
	Result       string
}

type auditDatabase interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type AuditStore struct{ db auditDatabase }

func NewAuditStore(db auditDatabase) *AuditStore { return &AuditStore{db: db} }

func (s *AuditStore) Append(ctx context.Context, event AuditEvent) error {
	if s == nil || s.db == nil || !validIdentity(event.TenantID) || !validIdentity(event.UserID) ||
		event.Action == "" || event.ArtifactType == "" || event.ArtifactID == "" ||
		(event.Result != "ok" && event.Result != "denied") {
		return errors.New("invalid audit event")
	}
	diff := event.Diff
	if len(diff) == 0 {
		diff = json.RawMessage(`{}`)
	}
	if !json.Valid(diff) {
		return errors.New("invalid redacted audit diff")
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO ui.audit_events
 (tenant_id,user_id,action,artifact_type,artifact_id,diff,result)
 VALUES($1,$2,$3,$4,$5,$6,$7)`, event.TenantID, event.UserID, event.Action,
		event.ArtifactType, event.ArtifactID, string(diff), event.Result)
	return err
}
