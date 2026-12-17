package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var (
	ErrChatNotFound = errors.New("chat artifact not found")
	ErrChatConflict = errors.New("chat revision conflict")
)

type ChatActivity struct {
	Status        string    `json:"status"`
	Since         time.Time `json:"since"`
	TurnID        string    `json:"turn_id,omitempty"`
	NeedsApproval bool      `json:"needs_approval,omitempty"`
}

type ChatThread struct {
	Activity       *ChatActivity `json:"activity,omitempty"`
	ID             string        `json:"id"`
	Title          string        `json:"title"`
	OwnerUserID    string        `json:"owner_user_id"`
	AccessRole     string        `json:"access_role"`
	CanEdit        bool          `json:"can_edit"`
	OriginThreadID *string       `json:"origin_thread_id"`
	ModelOverride  string        `json:"model_override"`
	EffortOverride string        `json:"effort_override"`
	Revision       int64         `json:"revision"`
	CreatedAt      time.Time     `json:"created_at"`
	UpdatedAt      time.Time     `json:"updated_at"`
}

type ChatMessage struct {
	ID        int64           `json:"id"`
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
	Context   json.RawMessage `json:"context,omitempty"`
	Widgets   json.RawMessage `json:"in_chat_widgets,omitempty"`
	ToolTrace json.RawMessage `json:"-"`
	CreatedAt time.Time       `json:"created_at"`
}

type ChatUsage struct {
	Source           string
	Entries          []ChatUsage
	Model            string
	Effort           string
	PromptTokens     int64
	CompletionTokens int64
	AutoReason       string
	ProviderCalled   bool
}

type ChatConfirmation struct {
	ID               string          `json:"confirmation_id"`
	Action           string          `json:"action"`
	ArtifactID       string          `json:"artifact_id"`
	ExpectedRevision int64           `json:"expected_revision"`
	Request          json.RawMessage `json:"-"`
	Title            string          `json:"title"`
	Description      string          `json:"description"`
	ConfirmLabel     string          `json:"confirm_label"`
	Danger           bool            `json:"danger"`
	Status           string          `json:"status"`
}

type ChatStore struct{ db *sql.DB }

func NewChatStore(db *sql.DB) *ChatStore { return &ChatStore{db: db} }

func (s *ChatStore) ListThreads(ctx context.Context, identity Identity) ([]ChatThread, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT t.id,t.title,t.owner_user_id,t.origin_thread_id,t.model_override,t.effort_override,t.revision,t.created_at,t.updated_at,
(SELECT MAX(m.created_at) FROM ui.chat_messages m WHERE m.tenant_id=t.tenant_id AND m.thread_id=t.id AND m.role='assistant'),
(SELECT MIN(c.created_at) FROM ui.chat_confirmations c WHERE c.tenant_id=t.tenant_id AND c.thread_id=t.id AND c.status='pending')
FROM ui.chat_threads t WHERE t.tenant_id=$1 AND (t.owner_user_id=$2 OR EXISTS (
 SELECT 1 FROM ui.grants g WHERE g.tenant_id=t.tenant_id AND g.artifact_type='chat' AND g.artifact_id=t.id AND (
  (g.principal_type='tenant' AND g.principal_id=$1) OR
  (g.principal_type='user' AND g.principal_id=$2) OR
  (g.principal_type='group' AND EXISTS (SELECT 1 FROM ui.group_members m WHERE m.tenant_id=g.tenant_id AND m.group_id=g.principal_id AND m.user_id=$2))
 ))) ORDER BY t.updated_at DESC,t.id`, identity.TenantID, identity.UserID)
	if err != nil {
		return nil, fmt.Errorf("list chat threads: %w", err)
	}
	defer rows.Close()
	threads := make([]ChatThread, 0)
	for rows.Next() {
		var thread ChatThread
		var repliedAt, approvalAt sql.NullTime
		if err = rows.Scan(&thread.ID, &thread.Title, &thread.OwnerUserID, &thread.OriginThreadID, &thread.ModelOverride, &thread.EffortOverride, &thread.Revision, &thread.CreatedAt, &thread.UpdatedAt, &repliedAt, &approvalAt); err != nil {
			return nil, fmt.Errorf("scan chat thread: %w", err)
		}
		access, accessErr := artifactAccess(ctx, s.db, identity, "chat", thread.ID)
		if accessErr != nil {
			return nil, accessErr
		}
		thread.AccessRole, thread.CanEdit = access.Role, access.Role == "owner"
		thread.Activity = &ChatActivity{Status: "idle", Since: thread.UpdatedAt}
		if repliedAt.Valid {
			thread.Activity = &ChatActivity{Status: "waiting", Since: repliedAt.Time}
		}
		if approvalAt.Valid {
			thread.Activity = &ChatActivity{Status: "waiting", Since: approvalAt.Time, NeedsApproval: true}
		}
		threads = append(threads, thread)
	}
	return threads, rows.Err()
}

func (s *ChatStore) CreateThread(ctx context.Context, identity Identity, id, title string) (ChatThread, error) {
	var thread ChatThread
	err := s.db.QueryRowContext(ctx, `INSERT INTO ui.chat_threads(tenant_id,id,owner_user_id,title)
VALUES($1,$2,$3,$4) RETURNING id,title,origin_thread_id,model_override,effort_override,revision,created_at,updated_at`, identity.TenantID, id, identity.UserID, title).
		Scan(&thread.ID, &thread.Title, &thread.OriginThreadID, &thread.ModelOverride, &thread.EffortOverride, &thread.Revision, &thread.CreatedAt, &thread.UpdatedAt)
	if err != nil {
		return ChatThread{}, fmt.Errorf("create chat thread: %w", err)
	}
	thread.OwnerUserID, thread.AccessRole, thread.CanEdit = identity.UserID, "owner", true
	return thread, nil
}

func (s *ChatStore) GetThread(ctx context.Context, identity Identity, id string) (ChatThread, []ChatMessage, error) {
	thread, err := s.getThread(ctx, identity, id)
	if err != nil {
		return ChatThread{}, nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,role,content::text,COALESCE(ui_context::text,'null'),tool_trace::text,in_chat_widgets::text,created_at
FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2 ORDER BY id`, identity.TenantID, id)
	if err != nil {
		return ChatThread{}, nil, fmt.Errorf("list chat messages: %w", err)
	}
	defer rows.Close()
	messages := make([]ChatMessage, 0)
	for rows.Next() {
		var message ChatMessage
		var content, screenContext, toolTrace, widgets []byte
		if err = rows.Scan(&message.ID, &message.Role, &content, &screenContext, &toolTrace, &widgets, &message.CreatedAt); err != nil {
			return ChatThread{}, nil, fmt.Errorf("scan chat message: %w", err)
		}
		message.Content = append(json.RawMessage(nil), content...)
		if string(screenContext) != "null" {
			message.Context = append(json.RawMessage(nil), screenContext...)
		}
		message.ToolTrace = append(json.RawMessage(nil), toolTrace...)
		message.Widgets = append(json.RawMessage(nil), widgets...)
		messages = append(messages, message)
	}
	return thread, messages, rows.Err()
}

func (s *ChatStore) RenameThread(ctx context.Context, identity Identity, id, title string, expected int64) (ChatThread, error) {
	var thread ChatThread
	err := s.db.QueryRowContext(ctx, `UPDATE ui.chat_threads SET title=$4,revision=revision+1,updated_at=now()
WHERE tenant_id=$1 AND id=$2 AND owner_user_id=$3 AND revision=$5
RETURNING id,title,origin_thread_id,model_override,effort_override,revision,created_at,updated_at`, identity.TenantID, id, identity.UserID, title, expected).
		Scan(&thread.ID, &thread.Title, &thread.OriginThreadID, &thread.ModelOverride, &thread.EffortOverride, &thread.Revision, &thread.CreatedAt, &thread.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ChatThread{}, s.missingOwnerOrConflict(ctx, identity, id)
	}
	if err != nil {
		return ChatThread{}, fmt.Errorf("rename chat thread: %w", err)
	}
	thread.OwnerUserID, thread.AccessRole, thread.CanEdit = identity.UserID, "owner", true
	return thread, nil
}

func (s *ChatStore) UpdateThreadOverrides(ctx context.Context, identity Identity, id, model, effort string, expected int64) (ChatThread, error) {
	var thread ChatThread
	err := s.db.QueryRowContext(ctx, `UPDATE ui.chat_threads SET model_override=$4,effort_override=$5,revision=revision+1,updated_at=now()
WHERE tenant_id=$1 AND id=$2 AND owner_user_id=$3 AND revision=$6
RETURNING id,title,origin_thread_id,model_override,effort_override,revision,created_at,updated_at`,
		identity.TenantID, id, identity.UserID, model, effort, expected).
		Scan(&thread.ID, &thread.Title, &thread.OriginThreadID, &thread.ModelOverride, &thread.EffortOverride, &thread.Revision, &thread.CreatedAt, &thread.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ChatThread{}, s.missingOwnerOrConflict(ctx, identity, id)
	}
	if err != nil {
		return ChatThread{}, fmt.Errorf("update chat overrides: %w", err)
	}
	thread.OwnerUserID, thread.AccessRole, thread.CanEdit = identity.UserID, "owner", true
	return thread, nil
}

func (s *ChatStore) DeleteThread(ctx context.Context, identity Identity, id string, expected int64) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM ui.chat_threads
WHERE tenant_id=$1 AND id=$2 AND owner_user_id=$3 AND revision=$4`, identity.TenantID, id, identity.UserID, expected)
	if err != nil {
		return fmt.Errorf("delete chat thread: %w", err)
	}
	count, _ := result.RowsAffected()
	if count == 0 {
		return s.missingOwnerOrConflict(ctx, identity, id)
	}
	return nil
}

func (s *ChatStore) SaveTurn(ctx context.Context, identity Identity, threadID, userContent string, screenContext json.RawMessage, assistantContent, toolTrace, widgets json.RawMessage, usage ChatUsage) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin chat turn: %w", err)
	}
	defer tx.Rollback()
	var owner string
	if err = tx.QueryRowContext(ctx, `SELECT owner_user_id FROM ui.chat_threads WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, threadID).Scan(&owner); errors.Is(err, sql.ErrNoRows) || owner != identity.UserID {
		return ErrChatNotFound
	} else if err != nil {
		return fmt.Errorf("lock chat thread: %w", err)
	}
	userJSON, _ := json.Marshal(userContent)
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.chat_messages(tenant_id,thread_id,role,content,ui_context)
VALUES($1,$2,'user',$3,$4)`, identity.TenantID, threadID, string(userJSON), nullableJSON(screenContext)); err != nil {
		return fmt.Errorf("insert user chat message: %w", err)
	}
	if len(widgets) == 0 || !json.Valid(widgets) {
		widgets = json.RawMessage(`[]`)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.chat_messages(tenant_id,thread_id,role,content,tool_trace,in_chat_widgets)
VALUES($1,$2,'assistant',$3,$4,$5)`, identity.TenantID, threadID, string(assistantContent), string(toolTrace), string(widgets)); err != nil {
		return fmt.Errorf("insert assistant chat message: %w", err)
	}
	for _, entry := range usage.Entries {
		if err = recordUsageTx(ctx, tx, identity, threadID, entry.Source, entry); err != nil {
			return fmt.Errorf("insert agent usage: %w", err)
		}
	}
	if usage.Model != "" {
		if err = recordUsageTx(ctx, tx, identity, threadID, "ui_agent", usage); err != nil {
			return fmt.Errorf("insert chat usage: %w", err)
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE ui.chat_threads SET revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND id=$2`, identity.TenantID, threadID); err != nil {
		return fmt.Errorf("touch chat thread: %w", err)
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit chat turn: %w", err)
	}
	s.compactAfterTurn(ctx, identity, threadID)
	return nil
}

func (s *ChatStore) ThreadUsage(ctx context.Context, identity Identity, threadID string) (ChatUsage, error) {
	var usage ChatUsage
	if _, err := artifactAccess(ctx, s.db, identity, "chat", threadID); err != nil {
		return usage, err
	}
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(sum(prompt_tokens),0),COALESCE(sum(completion_tokens),0)
FROM ui.usage_events WHERE tenant_id=$1 AND thread_id=$2`, identity.TenantID, threadID).
		Scan(&usage.PromptTokens, &usage.CompletionTokens)
	return usage, err
}

func (s *ChatStore) CreateConfirmation(ctx context.Context, identity Identity, threadID string, confirmation ChatConfirmation) error {
	if confirmation.ID == "" || confirmation.Status != "pending" || !json.Valid(confirmation.Request) {
		return errors.New("invalid chat confirmation")
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO ui.chat_confirmations
(tenant_id,id,owner_user_id,thread_id,action,artifact_id,expected_revision,request,title,description,confirm_label,danger,status)
SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,'pending'
WHERE EXISTS (SELECT 1 FROM ui.chat_threads WHERE tenant_id=$1 AND id=$4 AND owner_user_id=$3)`,
		identity.TenantID, confirmation.ID, identity.UserID, threadID, confirmation.Action,
		confirmation.ArtifactID, confirmation.ExpectedRevision, string(confirmation.Request),
		confirmation.Title, confirmation.Description, confirmation.ConfirmLabel, confirmation.Danger)
	if err != nil {
		return fmt.Errorf("create chat confirmation: %w", err)
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return ErrChatNotFound
	}
	return nil
}

func (s *ChatStore) ListConfirmations(ctx context.Context, identity Identity, threadID string) ([]ChatConfirmation, error) {
	if _, err := s.getThread(ctx, identity, threadID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,action,artifact_id,expected_revision,request::text,title,description,confirm_label,danger,status
FROM ui.chat_confirmations WHERE tenant_id=$1 AND owner_user_id=$2 AND thread_id=$3 ORDER BY created_at,id`,
		identity.TenantID, identity.UserID, threadID)
	if err != nil {
		return nil, fmt.Errorf("list chat confirmations: %w", err)
	}
	defer rows.Close()
	out := make([]ChatConfirmation, 0)
	for rows.Next() {
		var item ChatConfirmation
		var request []byte
		if err = rows.Scan(&item.ID, &item.Action, &item.ArtifactID, &item.ExpectedRevision, &request,
			&item.Title, &item.Description, &item.ConfirmLabel, &item.Danger, &item.Status); err != nil {
			return nil, fmt.Errorf("scan chat confirmation: %w", err)
		}
		item.Request = append(json.RawMessage(nil), request...)
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *ChatStore) GetConfirmation(ctx context.Context, identity Identity, threadID, confirmationID string) (ChatConfirmation, error) {
	var item ChatConfirmation
	var request []byte
	err := s.db.QueryRowContext(ctx, `SELECT id,action,artifact_id,expected_revision,request::text,title,description,confirm_label,danger,status
FROM ui.chat_confirmations WHERE tenant_id=$1 AND owner_user_id=$2 AND thread_id=$3 AND id=$4`,
		identity.TenantID, identity.UserID, threadID, confirmationID).
		Scan(&item.ID, &item.Action, &item.ArtifactID, &item.ExpectedRevision, &request,
			&item.Title, &item.Description, &item.ConfirmLabel, &item.Danger, &item.Status)
	if errors.Is(err, sql.ErrNoRows) {
		return ChatConfirmation{}, ErrChatNotFound
	}
	if err != nil {
		return ChatConfirmation{}, fmt.Errorf("get chat confirmation: %w", err)
	}
	item.Request = append(json.RawMessage(nil), request...)
	return item, nil
}

func (s *ChatStore) ResolveConfirmation(ctx context.Context, identity Identity, threadID, confirmationID, status string) (ChatConfirmation, error) {
	if status != "accepted" && status != "rejected" {
		return ChatConfirmation{}, errors.New("invalid confirmation status")
	}
	var item ChatConfirmation
	var request []byte
	err := s.db.QueryRowContext(ctx, `UPDATE ui.chat_confirmations SET status=$5,resolved_at=now()
WHERE tenant_id=$1 AND owner_user_id=$2 AND thread_id=$3 AND id=$4 AND status='pending'
RETURNING id,action,artifact_id,expected_revision,request::text,title,description,confirm_label,danger,status`,
		identity.TenantID, identity.UserID, threadID, confirmationID, status).
		Scan(&item.ID, &item.Action, &item.ArtifactID, &item.ExpectedRevision, &request,
			&item.Title, &item.Description, &item.ConfirmLabel, &item.Danger, &item.Status)
	if errors.Is(err, sql.ErrNoRows) {
		existing, getErr := s.GetConfirmation(ctx, identity, threadID, confirmationID)
		if getErr != nil {
			return ChatConfirmation{}, getErr
		}
		return existing, ErrChatConflict
	}
	if err != nil {
		return ChatConfirmation{}, fmt.Errorf("resolve chat confirmation: %w", err)
	}
	item.Request = append(json.RawMessage(nil), request...)
	return item, nil
}

func (s *ChatStore) getThread(ctx context.Context, identity Identity, id string) (ChatThread, error) {
	var thread ChatThread
	err := s.db.QueryRowContext(ctx, `SELECT id,title,owner_user_id,origin_thread_id,model_override,effort_override,revision,created_at,updated_at
FROM ui.chat_threads WHERE tenant_id=$1 AND id=$2`, identity.TenantID, id).
		Scan(&thread.ID, &thread.Title, &thread.OwnerUserID, &thread.OriginThreadID, &thread.ModelOverride, &thread.EffortOverride, &thread.Revision, &thread.CreatedAt, &thread.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ChatThread{}, ErrChatNotFound
	}
	if err != nil {
		return ChatThread{}, err
	}
	access, accessErr := artifactAccess(ctx, s.db, identity, "chat", id)
	if errors.Is(accessErr, ErrArtifactNotFound) {
		return ChatThread{}, ErrChatNotFound
	}
	if accessErr != nil {
		return ChatThread{}, accessErr
	}
	thread.AccessRole, thread.CanEdit = access.Role, access.Role == "owner"
	return thread, nil
}

func (s *ChatStore) missingOwnerOrConflict(ctx context.Context, identity Identity, id string) error {
	thread, err := s.getThread(ctx, identity, id)
	if errors.Is(err, ErrChatNotFound) {
		return ErrChatNotFound
	} else if err != nil {
		return err
	}
	if thread.AccessRole != "owner" {
		return ErrShareDenied
	}
	return ErrChatConflict
}

func (s *ChatStore) ForkThread(ctx context.Context, identity Identity, sourceID, id, title string) (ChatThread, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ChatThread{}, fmt.Errorf("begin chat fork: %w", err)
	}
	defer tx.Rollback()
	access, err := artifactAccess(ctx, tx, identity, "chat", sourceID)
	if errors.Is(err, ErrArtifactNotFound) {
		return ChatThread{}, ErrChatNotFound
	}
	if err != nil {
		return ChatThread{}, err
	}
	var sourceTitle, sourceModel, sourceEffort string
	if err = tx.QueryRowContext(ctx, `SELECT title,model_override,effort_override FROM ui.chat_threads WHERE tenant_id=$1 AND id=$2 FOR SHARE`, identity.TenantID, sourceID).Scan(&sourceTitle, &sourceModel, &sourceEffort); err != nil {
		return ChatThread{}, err
	}
	_ = access
	if title == "" {
		title = sourceTitle + " (continued)"
	}
	if !validTitle(title) {
		return ChatThread{}, errors.New("invalid fork title")
	}
	var thread ChatThread
	err = tx.QueryRowContext(ctx, `INSERT INTO ui.chat_threads(tenant_id,id,owner_user_id,title,origin_thread_id,model_override,effort_override)
VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id,title,origin_thread_id,model_override,effort_override,revision,created_at,updated_at`,
		identity.TenantID, id, identity.UserID, title, sourceID, sourceModel, sourceEffort).
		Scan(&thread.ID, &thread.Title, &thread.OriginThreadID, &thread.ModelOverride, &thread.EffortOverride, &thread.Revision, &thread.CreatedAt, &thread.UpdatedAt)
	if err != nil {
		return ChatThread{}, fmt.Errorf("create chat fork: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.chat_messages(tenant_id,thread_id,role,content,tool_trace,ui_context,in_chat_widgets,created_at)
SELECT tenant_id,$3,role,content,tool_trace,ui_context,in_chat_widgets,created_at
FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2 ORDER BY id`, identity.TenantID, sourceID, id); err != nil {
		return ChatThread{}, fmt.Errorf("copy chat fork messages: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.thread_state(tenant_id,thread_id,state,compacted_through)
SELECT st.tenant_id,$3,st.state,COALESCE((SELECT max(id) FROM (SELECT id FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$3 ORDER BY id LIMIT (SELECT count(*) FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2 AND id<=st.compacted_through)) copied),0)
FROM ui.thread_state st WHERE st.tenant_id=$1 AND st.thread_id=$2`, identity.TenantID, sourceID, id); err != nil {
		return ChatThread{}, fmt.Errorf("copy chat fork state: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT skill_id FROM ui.chat_skill_attachments WHERE tenant_id=$1 AND thread_id=$2 ORDER BY skill_id`, identity.TenantID, sourceID)
	if err != nil {
		return ChatThread{}, err
	}
	var skillIDs []string
	for rows.Next() {
		var skillID string
		if err = rows.Scan(&skillID); err != nil {
			rows.Close()
			return ChatThread{}, err
		}
		skillIDs = append(skillIDs, skillID)
	}
	rows.Close()
	for _, skillID := range skillIDs {
		if _, accessErr := artifactAccess(ctx, tx, identity, "skill", skillID); accessErr == nil {
			if _, err = tx.ExecContext(ctx, `INSERT INTO ui.chat_skill_attachments(tenant_id,thread_id,skill_id) VALUES($1,$2,$3)`, identity.TenantID, id, skillID); err != nil {
				return ChatThread{}, err
			}
		} else if !errors.Is(accessErr, ErrArtifactNotFound) {
			return ChatThread{}, accessErr
		}
	}
	if err = tx.Commit(); err != nil {
		return ChatThread{}, err
	}
	thread.OwnerUserID, thread.AccessRole, thread.CanEdit = identity.UserID, "owner", true
	return thread, nil
}

func nullableJSON(value json.RawMessage) any {
	if len(value) == 0 || string(value) == "null" {
		return nil
	}
	return string(value)
}
