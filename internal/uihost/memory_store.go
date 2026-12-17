package uihost

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	maxMemoryLabelBytes  = 120
	maxMemoryBodyBytes   = 1024
	maxPromptMemories    = 16
	maxPromptMemoryBytes = 4096
)

var ErrMemoryNotFound = errors.New("memory not found")

type Memory struct {
	ID        string    `json:"id"`
	Label     string    `json:"label"`
	Body      string    `json:"body"`
	Source    string    `json:"source"`
	CreatedAt time.Time `json:"created_at"`
}

type MemoryStore struct{ db *sql.DB }

func NewMemoryStore(db *sql.DB) *MemoryStore { return &MemoryStore{db: db} }

func normalizeMemory(label, body, source string) (string, string, error) {
	label, body = strings.TrimSpace(label), strings.TrimSpace(body)
	if label == "" {
		label = body
		if len(label) > 72 {
			label = strings.TrimSpace(label[:72])
		}
	}
	if body == "" || len(body) > maxMemoryBodyBytes || len(label) > maxMemoryLabelBytes || (source != "explicit" && source != "proposed") {
		return "", "", errors.New("invalid memory")
	}
	return label, body, nil
}

func (s *MemoryStore) Create(ctx context.Context, identity Identity, id, label, body, source string) (Memory, error) {
	label, body, err := normalizeMemory(label, body, source)
	if err != nil || id == "" || len(id) > 128 {
		return Memory{}, errors.New("invalid memory")
	}
	var memory Memory
	err = s.db.QueryRowContext(ctx, `INSERT INTO ui.memories(tenant_id,id,user_id,label,body,source)
VALUES($1,$2,$3,$4,$5,$6) RETURNING id,label,body,source,created_at`, identity.TenantID, id, identity.UserID, label, body, source).
		Scan(&memory.ID, &memory.Label, &memory.Body, &memory.Source, &memory.CreatedAt)
	if err != nil {
		return Memory{}, fmt.Errorf("create memory: %w", err)
	}
	return memory, nil
}

func (s *MemoryStore) List(ctx context.Context, identity Identity) ([]Memory, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,label,body,source,created_at FROM ui.memories
WHERE tenant_id=$1 AND user_id=$2 ORDER BY created_at DESC,id LIMIT 100`, identity.TenantID, identity.UserID)
	if err != nil {
		return nil, fmt.Errorf("list memories: %w", err)
	}
	defer rows.Close()
	out := make([]Memory, 0)
	for rows.Next() {
		var memory Memory
		if err = rows.Scan(&memory.ID, &memory.Label, &memory.Body, &memory.Source, &memory.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan memory: %w", err)
		}
		out = append(out, memory)
	}
	return out, rows.Err()
}

func boundedPromptMemories(memories []Memory) []Memory {
	out := make([]Memory, 0, min(len(memories), maxPromptMemories))
	used := 0
	for _, memory := range memories {
		cost := len(memory.ID) + len(memory.Label) + len(memory.Body) + len(memory.Source)
		if len(out) >= maxPromptMemories || used+cost > maxPromptMemoryBytes {
			break
		}
		used += cost
		out = append(out, memory)
	}
	return out
}

func (s *MemoryStore) ListForPrompt(ctx context.Context, identity Identity) ([]Memory, error) {
	memories, err := s.List(ctx, identity)
	if err != nil {
		return nil, err
	}
	return boundedPromptMemories(memories), nil
}

func (s *MemoryStore) Delete(ctx context.Context, identity Identity, id string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM ui.memories WHERE tenant_id=$1 AND user_id=$2 AND id=$3`, identity.TenantID, identity.UserID, id)
	if err != nil {
		return fmt.Errorf("delete memory: %w", err)
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return ErrMemoryNotFound
	}
	return nil
}

func (s *MemoryStore) AcceptProposal(ctx context.Context, identity Identity, threadID string, confirmation ChatConfirmation, label, body string) (Memory, ChatConfirmation, error) {
	label, body, err := normalizeMemory(label, body, "proposed")
	if err != nil || confirmation.Action != "memory.accept" || confirmation.ArtifactID == "" {
		return Memory{}, ChatConfirmation{}, errors.New("invalid memory proposal")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Memory{}, ChatConfirmation{}, fmt.Errorf("begin memory acceptance: %w", err)
	}
	defer tx.Rollback()
	var memory Memory
	err = tx.QueryRowContext(ctx, `INSERT INTO ui.memories(tenant_id,id,user_id,label,body,source)
VALUES($1,$2,$3,$4,$5,'proposed') RETURNING id,label,body,source,created_at`, identity.TenantID, confirmation.ArtifactID, identity.UserID, label, body).
		Scan(&memory.ID, &memory.Label, &memory.Body, &memory.Source, &memory.CreatedAt)
	if err != nil {
		return Memory{}, ChatConfirmation{}, fmt.Errorf("create proposed memory: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE ui.chat_confirmations SET status='accepted',resolved_at=now()
WHERE tenant_id=$1 AND owner_user_id=$2 AND thread_id=$3 AND id=$4 AND action='memory.accept' AND status='pending'`, identity.TenantID, identity.UserID, threadID, confirmation.ID)
	if err != nil {
		return Memory{}, ChatConfirmation{}, fmt.Errorf("resolve memory confirmation: %w", err)
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return Memory{}, ChatConfirmation{}, ErrChatConflict
	}
	if err = tx.Commit(); err != nil {
		return Memory{}, ChatConfirmation{}, fmt.Errorf("commit memory acceptance: %w", err)
	}
	confirmation.Status = "accepted"
	return memory, confirmation, nil
}
