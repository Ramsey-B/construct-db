package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	maxSkillBodyBytes        = 32 * 1024
	maxAttachedSkills        = 8
	maxAttachedSkillBytes    = 32 * 1024
	maxSkillDescriptionRunes = 1024
)

var (
	ErrSkillNotFound = errors.New("skill not found")
	ErrSkillConflict = errors.New("skill revision conflict")
	ErrSkillLimit    = errors.New("skill attachment limit reached")
)

type SkillDefaults struct {
	ToolAllowlist     []string `json:"tool_allowlist,omitempty"`
	DefaultWidgetKind string   `json:"default_widget_kind,omitempty"`
	DefaultEdgeFilter string   `json:"default_edge_filter,omitempty"`
}

type Skill struct {
	ID          string        `json:"id"`
	OwnerUserID string        `json:"owner_user_id"`
	AccessRole  string        `json:"access_role"`
	CanEdit     bool          `json:"can_edit"`
	Name        string        `json:"name"`
	Description string        `json:"description"`
	Body        string        `json:"body"`
	Defaults    SkillDefaults `json:"defaults"`
	Revision    int64         `json:"revision"`
	CreatedAt   time.Time     `json:"created_at"`
	UpdatedAt   time.Time     `json:"updated_at"`
}

type SkillSummary struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Revision    int64  `json:"revision"`
}

type SkillStore struct{ db *sql.DB }

func NewSkillStore(db *sql.DB) *SkillStore { return &SkillStore{db: db} }

func normalizeSkill(name, description, body string, defaults SkillDefaults) (string, string, string, SkillDefaults, error) {
	name, description, body = strings.TrimSpace(name), strings.TrimSpace(description), strings.TrimSpace(body)
	if !validTitle(name) || len([]rune(description)) > maxSkillDescriptionRunes || body == "" || len(body) > maxSkillBodyBytes || strings.ContainsRune(body, '\x00') {
		return "", "", "", SkillDefaults{}, errors.New("invalid skill")
	}
	if defaults.DefaultWidgetKind != "" && !widgetKinds[defaults.DefaultWidgetKind] {
		return "", "", "", SkillDefaults{}, errors.New("invalid skill widget default")
	}
	switch defaults.DefaultEdgeFilter {
	case "", "all", "confirmed", "unconfirmed":
	default:
		return "", "", "", SkillDefaults{}, errors.New("invalid skill edge default")
	}
	seen := make(map[string]bool, len(defaults.ToolAllowlist))
	tools := make([]string, 0, len(defaults.ToolAllowlist))
	for _, tool := range defaults.ToolAllowlist {
		tool = strings.TrimSpace(tool)
		if tool == "" || !skillToolNames[tool] {
			return "", "", "", SkillDefaults{}, errors.New("invalid skill tool allowlist")
		}
		if !seen[tool] {
			seen[tool] = true
			tools = append(tools, tool)
		}
	}
	sort.Strings(tools)
	defaults.ToolAllowlist = tools
	return name, description, body, defaults, nil
}

var skillToolNames = map[string]bool{
	"inspect_catalog": true, "delegate_tasks": true,
	"reply": true, "describe_context": true, "list_fields": true, "select_collection": true,
	"ask_constructdb": true, "render_widget": true, "create_dashboard": true, "pin_widget": true,
	"update_dashboard_widget": true, "layout_dashboard_widget": true, "put_tags": true, "upsert_description": true,
	"delete_description": true, "upsert_relationship": true, "approve_relationship": true,
	"revoke_relationship": true, "remember_memory": true, "propose_memory": true,
	"forget_memory": true, "create_skill": true, "attach_skill": true, "detach_skill": true,
}

func scanSkill(scanner interface{ Scan(...any) error }) (Skill, error) {
	var item Skill
	var defaults []byte
	if err := scanner.Scan(&item.ID, &item.OwnerUserID, &item.Name, &item.Description, &item.Body, &defaults, &item.Revision, &item.CreatedAt, &item.UpdatedAt); err != nil {
		return Skill{}, err
	}
	if err := json.Unmarshal(defaults, &item.Defaults); err != nil {
		return Skill{}, errors.New("stored skill defaults are invalid")
	}
	return item, nil
}

func (s *SkillStore) List(ctx context.Context, identity Identity) ([]Skill, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT s.id,s.owner_user_id,s.name,s.description,s.body,s.defaults::text,s.revision,s.created_at,s.updated_at
FROM ui.skills s WHERE s.tenant_id=$1 AND (s.owner_user_id=$2 OR EXISTS (
 SELECT 1 FROM ui.grants g WHERE g.tenant_id=s.tenant_id AND g.artifact_type='skill' AND g.artifact_id=s.id AND (
  (g.principal_type='tenant' AND g.principal_id=$1) OR (g.principal_type='user' AND g.principal_id=$2) OR
  (g.principal_type='group' AND EXISTS (SELECT 1 FROM ui.group_members m WHERE m.tenant_id=g.tenant_id AND m.group_id=g.principal_id AND m.user_id=$2))
 ))) ORDER BY s.updated_at DESC,s.id LIMIT 100`, identity.TenantID, identity.UserID)
	if err != nil {
		return nil, fmt.Errorf("list skills: %w", err)
	}
	defer rows.Close()
	out := make([]Skill, 0)
	for rows.Next() {
		item, scanErr := scanSkill(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan skill: %w", scanErr)
		}
		access, accessErr := artifactAccess(ctx, s.db, identity, "skill", item.ID)
		if accessErr != nil {
			return nil, accessErr
		}
		item.AccessRole, item.CanEdit = access.Role, access.CanEdit
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *SkillStore) Create(ctx context.Context, identity Identity, id, name, description, body string, defaults SkillDefaults) (Skill, error) {
	name, description, body, defaults, err := normalizeSkill(name, description, body, defaults)
	if err != nil || id == "" || len(id) > 128 {
		return Skill{}, errors.New("invalid skill")
	}
	raw, _ := json.Marshal(defaults)
	item, err := scanSkill(s.db.QueryRowContext(ctx, `INSERT INTO ui.skills(tenant_id,id,owner_user_id,name,description,body,defaults)
VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id,owner_user_id,name,description,body,defaults::text,revision,created_at,updated_at`,
		identity.TenantID, id, identity.UserID, name, description, body, string(raw)))
	if err != nil {
		return Skill{}, fmt.Errorf("create skill: %w", err)
	}
	item.AccessRole, item.CanEdit = "owner", true
	return item, nil
}

func (s *SkillStore) Get(ctx context.Context, identity Identity, id string) (Skill, error) {
	access, accessErr := artifactAccess(ctx, s.db, identity, "skill", id)
	if errors.Is(accessErr, ErrArtifactNotFound) {
		return Skill{}, ErrSkillNotFound
	}
	if accessErr != nil {
		return Skill{}, accessErr
	}
	item, err := scanSkill(s.db.QueryRowContext(ctx, `SELECT id,owner_user_id,name,description,body,defaults::text,revision,created_at,updated_at
FROM ui.skills WHERE tenant_id=$1 AND id=$2`, identity.TenantID, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Skill{}, ErrSkillNotFound
	}
	if err != nil {
		return Skill{}, fmt.Errorf("get skill: %w", err)
	}
	item.AccessRole, item.CanEdit = access.Role, access.CanEdit
	return item, nil
}

func (s *SkillStore) Update(ctx context.Context, identity Identity, id string, expected int64, name, description, body string, defaults SkillDefaults) (Skill, error) {
	name, description, body, defaults, err := normalizeSkill(name, description, body, defaults)
	if err != nil || expected < 1 {
		return Skill{}, errors.New("invalid skill")
	}
	if _, err = requireArtifactEdit(ctx, s.db, identity, "skill", id); errors.Is(err, ErrArtifactNotFound) {
		return Skill{}, ErrSkillNotFound
	} else if err != nil {
		return Skill{}, err
	}
	raw, _ := json.Marshal(defaults)
	item, err := scanSkill(s.db.QueryRowContext(ctx, `UPDATE ui.skills SET name=$3,description=$4,body=$5,defaults=$6,revision=revision+1,updated_at=now()
WHERE tenant_id=$1 AND id=$2 AND revision=$7
RETURNING id,owner_user_id,name,description,body,defaults::text,revision,created_at,updated_at`,
		identity.TenantID, id, name, description, body, string(raw), expected))
	if errors.Is(err, sql.ErrNoRows) {
		return Skill{}, s.missingOrConflict(ctx, identity, id)
	}
	if err != nil {
		return Skill{}, fmt.Errorf("update skill: %w", err)
	}
	access, _ := artifactAccess(ctx, s.db, identity, "skill", id)
	item.AccessRole, item.CanEdit = access.Role, access.CanEdit
	return item, nil
}

func (s *SkillStore) Delete(ctx context.Context, identity Identity, id string, expected int64) error {
	if _, err := requireArtifactEdit(ctx, s.db, identity, "skill", id); errors.Is(err, ErrArtifactNotFound) {
		return ErrSkillNotFound
	} else if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `DELETE FROM ui.skills WHERE tenant_id=$1 AND id=$2 AND revision=$3`, identity.TenantID, id, expected)
	if err != nil {
		return fmt.Errorf("delete skill: %w", err)
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return s.missingOrConflict(ctx, identity, id)
	}
	return nil
}

func (s *SkillStore) ListAttached(ctx context.Context, identity Identity, threadID string) ([]Skill, error) {
	if _, err := artifactAccess(ctx, s.db, identity, "chat", threadID); errors.Is(err, ErrArtifactNotFound) {
		return nil, ErrChatNotFound
	} else if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT s.id,s.owner_user_id,s.name,s.description,s.body,s.defaults::text,s.revision,s.created_at,s.updated_at
FROM ui.chat_skill_attachments a
JOIN ui.skills s ON s.tenant_id=a.tenant_id AND s.id=a.skill_id
WHERE a.tenant_id=$1 AND a.thread_id=$2
ORDER BY s.name,s.id`, identity.TenantID, threadID)
	if err != nil {
		return nil, fmt.Errorf("list attached skills: %w", err)
	}
	defer rows.Close()
	out := make([]Skill, 0)
	for rows.Next() {
		item, scanErr := scanSkill(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan attached skill: %w", scanErr)
		}
		access, accessErr := artifactAccess(ctx, s.db, identity, "skill", item.ID)
		if errors.Is(accessErr, ErrArtifactNotFound) {
			continue
		}
		if accessErr != nil {
			return nil, accessErr
		}
		item.AccessRole, item.CanEdit = access.Role, access.CanEdit
		out = append(out, item)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func boundedPromptSkills(skills []Skill) []Skill {
	out := make([]Skill, 0, min(len(skills), maxAttachedSkills))
	used := 0
	for _, skill := range skills {
		cost := len(skill.ID) + len(skill.Name) + len(skill.Description) + len(skill.Body)
		if len(out) >= maxAttachedSkills || used+cost > maxAttachedSkillBytes {
			break
		}
		used += cost
		out = append(out, skill)
	}
	return out
}

func (s *SkillStore) ListForPrompt(ctx context.Context, identity Identity, threadID string) ([]Skill, error) {
	items, err := s.ListAttached(ctx, identity, threadID)
	if err != nil {
		return nil, err
	}
	return boundedPromptSkills(items), nil
}

func (s *SkillStore) ListSummaries(ctx context.Context, identity Identity) ([]SkillSummary, error) {
	items, err := s.List(ctx, identity)
	if err != nil {
		return nil, err
	}
	out := make([]SkillSummary, 0, len(items))
	for _, item := range items {
		out = append(out, SkillSummary{ID: item.ID, Name: item.Name, Description: item.Description, Revision: item.Revision})
	}
	return out, nil
}

func (s *SkillStore) Attach(ctx context.Context, identity Identity, threadID, skillID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin skill attachment: %w", err)
	}
	defer tx.Rollback()
	var owner string
	if err = tx.QueryRowContext(ctx, `SELECT owner_user_id FROM ui.chat_threads WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, threadID).Scan(&owner); errors.Is(err, sql.ErrNoRows) || owner != identity.UserID {
		return ErrSkillNotFound
	} else if err != nil {
		return fmt.Errorf("lock skill thread: %w", err)
	}
	if _, err = artifactAccess(ctx, tx, identity, "skill", skillID); errors.Is(err, ErrArtifactNotFound) {
		return ErrSkillNotFound
	} else if err != nil {
		return err
	}
	var attached bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ui.chat_skill_attachments WHERE tenant_id=$1 AND thread_id=$2 AND skill_id=$3)`, identity.TenantID, threadID, skillID).Scan(&attached); err != nil {
		return err
	}
	if attached {
		return tx.Commit()
	}
	var count int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM ui.chat_skill_attachments WHERE tenant_id=$1 AND thread_id=$2`, identity.TenantID, threadID).Scan(&count); err != nil {
		return err
	}
	if count >= maxAttachedSkills {
		return ErrSkillLimit
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.chat_skill_attachments(tenant_id,thread_id,skill_id) VALUES($1,$2,$3)`, identity.TenantID, threadID, skillID); err != nil {
		return fmt.Errorf("attach skill: %w", err)
	}
	return tx.Commit()
}

func (s *SkillStore) Detach(ctx context.Context, identity Identity, threadID, skillID string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM ui.chat_skill_attachments a USING ui.chat_threads t
WHERE a.tenant_id=$1 AND a.thread_id=$2 AND a.skill_id=$3
 AND t.tenant_id=a.tenant_id AND t.id=a.thread_id AND t.owner_user_id=$4`, identity.TenantID, threadID, skillID, identity.UserID)
	if err != nil {
		return fmt.Errorf("detach skill: %w", err)
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return ErrSkillNotFound
	}
	return nil
}

func (s *SkillStore) AttachedThreadIDs(ctx context.Context, identity Identity, skillID string) ([]string, error) {
	if _, err := s.Get(ctx, identity, skillID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.thread_id FROM ui.chat_skill_attachments a
JOIN ui.chat_threads t ON t.tenant_id=a.tenant_id AND t.id=a.thread_id
WHERE a.tenant_id=$1 AND a.skill_id=$2 AND t.owner_user_id=$3 ORDER BY a.thread_id`, identity.TenantID, skillID, identity.UserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0)
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *SkillStore) missingOrConflict(ctx context.Context, identity Identity, id string) error {
	if _, err := s.Get(ctx, identity, id); errors.Is(err, ErrSkillNotFound) {
		return ErrSkillNotFound
	} else if err != nil {
		return err
	}
	return ErrSkillConflict
}
