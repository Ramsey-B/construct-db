package uihost

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
)

var (
	ErrArtifactNotFound = errors.New("shared artifact not found")
	ErrShareDenied      = errors.New("artifact access denied")
)

type ArtifactAccess struct {
	OwnerUserID string `json:"owner_user_id"`
	Role        string `json:"access_role"`
	CanEdit     bool   `json:"can_edit"`
}

type Grant struct {
	PrincipalType string `json:"principal_type"`
	PrincipalID   string `json:"principal_id"`
	Role          string `json:"role"`
	Inherited     bool   `json:"inherited"`
}

type Sharing struct {
	ArtifactType string         `json:"artifact_type"`
	ArtifactID   string         `json:"artifact_id"`
	OwnerUserID  string         `json:"owner_user_id"`
	Access       ArtifactAccess `json:"access"`
	Grants       []Grant        `json:"grants"`
}

type artifactQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func artifactTable(artifactType string) (string, bool) {
	switch artifactType {
	case "dashboard":
		return "ui.dashboards", true
	case "chat":
		return "ui.chat_threads", true
	case "skill":
		return "ui.skills", true
	default:
		return "", false
	}
}

func artifactAccess(ctx context.Context, queryer artifactQueryer, identity Identity, artifactType, artifactID string) (ArtifactAccess, error) {
	table, ok := artifactTable(artifactType)
	if !ok || artifactID == "" {
		return ArtifactAccess{}, ErrArtifactNotFound
	}
	var owner string
	if err := queryer.QueryRowContext(ctx, "SELECT owner_user_id FROM "+table+" WHERE tenant_id=$1 AND id=$2", identity.TenantID, artifactID).Scan(&owner); errors.Is(err, sql.ErrNoRows) {
		return ArtifactAccess{}, ErrArtifactNotFound
	} else if err != nil {
		return ArtifactAccess{}, err
	}
	if owner == identity.UserID {
		return ArtifactAccess{OwnerUserID: owner, Role: "owner", CanEdit: true}, nil
	}
	var editor, viewer bool
	err := queryer.QueryRowContext(ctx, `SELECT
COALESCE(bool_or(g.role='editor'),false),COALESCE(bool_or(g.role='viewer'),false)
FROM ui.grants g
WHERE g.tenant_id=$1 AND g.artifact_type=$2 AND g.artifact_id=$3 AND (
 (g.principal_type='tenant' AND g.principal_id=$1) OR
 (g.principal_type='user' AND g.principal_id=$4) OR
 (g.principal_type='group' AND EXISTS (
   SELECT 1 FROM ui.group_members m WHERE m.tenant_id=g.tenant_id AND m.group_id=g.principal_id AND m.user_id=$4
 )))`, identity.TenantID, artifactType, artifactID, identity.UserID).Scan(&editor, &viewer)
	if err != nil {
		return ArtifactAccess{}, err
	}
	if editor {
		return ArtifactAccess{OwnerUserID: owner, Role: "editor", CanEdit: true}, nil
	}
	if viewer {
		return ArtifactAccess{OwnerUserID: owner, Role: "viewer", CanEdit: false}, nil
	}
	return ArtifactAccess{}, ErrArtifactNotFound
}

func requireArtifactEdit(ctx context.Context, queryer artifactQueryer, identity Identity, artifactType, artifactID string) (ArtifactAccess, error) {
	access, err := artifactAccess(ctx, queryer, identity, artifactType, artifactID)
	if err != nil {
		return ArtifactAccess{}, err
	}
	if !access.CanEdit {
		return ArtifactAccess{}, ErrShareDenied
	}
	return access, nil
}

func validGrant(identity Identity, owner string, grant Grant) bool {
	if grant.Role != "viewer" && grant.Role != "editor" {
		return false
	}
	switch grant.PrincipalType {
	case "tenant":
		return grant.PrincipalID == identity.TenantID
	case "user":
		return validIdentity(grant.PrincipalID) && grant.PrincipalID != owner
	case "group":
		return validIdentity(grant.PrincipalID)
	default:
		return false
	}
}

type GrantStore struct{ db *sql.DB }

func NewGrantStore(db *sql.DB) *GrantStore { return &GrantStore{db: db} }

func (s *GrantStore) Get(ctx context.Context, identity Identity, artifactType, artifactID string) (Sharing, error) {
	access, err := artifactAccess(ctx, s.db, identity, artifactType, artifactID)
	if err != nil {
		return Sharing{}, err
	}
	query := `SELECT principal_type,principal_id,role,false
FROM ui.grants WHERE tenant_id=$1 AND artifact_type=$2 AND artifact_id=$3
ORDER BY principal_type,principal_id`
	args := []any{identity.TenantID, artifactType, artifactID}
	if access.Role != "owner" {
		query = `SELECT g.principal_type,g.principal_id,g.role,(g.principal_type='group')
FROM ui.grants g
WHERE g.tenant_id=$1 AND g.artifact_type=$2 AND g.artifact_id=$3 AND (
 (g.principal_type='tenant' AND g.principal_id=$1) OR
 (g.principal_type='user' AND g.principal_id=$4) OR
 (g.principal_type='group' AND EXISTS (
   SELECT 1 FROM ui.group_members m WHERE m.tenant_id=g.tenant_id AND m.group_id=g.principal_id AND m.user_id=$4
 ))) ORDER BY g.principal_type,g.principal_id`
		args = append(args, identity.UserID)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return Sharing{}, err
	}
	defer rows.Close()
	grants := make([]Grant, 0)
	for rows.Next() {
		var grant Grant
		if err = rows.Scan(&grant.PrincipalType, &grant.PrincipalID, &grant.Role, &grant.Inherited); err != nil {
			return Sharing{}, err
		}
		grants = append(grants, grant)
	}
	return Sharing{ArtifactType: artifactType, ArtifactID: artifactID, OwnerUserID: access.OwnerUserID, Access: access, Grants: grants}, rows.Err()
}

func (s *GrantStore) Replace(ctx context.Context, identity Identity, artifactType, artifactID string, grants []Grant) (Sharing, error) {
	if len(grants) > 100 {
		return Sharing{}, errors.New("too many grants")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Sharing{}, err
	}
	defer tx.Rollback()
	access, err := artifactAccess(ctx, tx, identity, artifactType, artifactID)
	if err != nil {
		return Sharing{}, err
	}
	if access.Role != "owner" {
		return Sharing{}, ErrShareDenied
	}
	seen := make(map[string]bool, len(grants))
	for i := range grants {
		grants[i].Inherited = false
		if !validGrant(identity, access.OwnerUserID, grants[i]) {
			return Sharing{}, errors.New("invalid grant")
		}
		key := grants[i].PrincipalType + "\x00" + grants[i].PrincipalID
		if seen[key] {
			return Sharing{}, errors.New("duplicate grant")
		}
		seen[key] = true
		if grants[i].PrincipalType == "group" {
			var exists bool
			if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ui.groups WHERE tenant_id=$1 AND id=$2)`, identity.TenantID, grants[i].PrincipalID).Scan(&exists); err != nil || !exists {
				if err == nil {
					err = errors.New("group not found")
				}
				return Sharing{}, err
			}
		}
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM ui.grants WHERE tenant_id=$1 AND artifact_type=$2 AND artifact_id=$3`, identity.TenantID, artifactType, artifactID); err != nil {
		return Sharing{}, err
	}
	for _, grant := range grants {
		if _, err = tx.ExecContext(ctx, `INSERT INTO ui.grants(tenant_id,artifact_type,artifact_id,principal_type,principal_id,role)
VALUES($1,$2,$3,$4,$5,$6)`, identity.TenantID, artifactType, artifactID, grant.PrincipalType, grant.PrincipalID, grant.Role); err != nil {
			return Sharing{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return Sharing{}, err
	}
	sort.Slice(grants, func(i, j int) bool {
		if grants[i].PrincipalType != grants[j].PrincipalType {
			return grants[i].PrincipalType < grants[j].PrincipalType
		}
		return grants[i].PrincipalID < grants[j].PrincipalID
	})
	return Sharing{ArtifactType: artifactType, ArtifactID: artifactID, OwnerUserID: access.OwnerUserID, Access: access, Grants: grants}, nil
}

func sharingError(err error) (int, string, string) {
	switch {
	case errors.Is(err, ErrArtifactNotFound):
		return 404, "not_found", "Shared artifact not found"
	case errors.Is(err, ErrShareDenied):
		return 403, "share_denied", "Only the artifact owner can manage sharing"
	default:
		return 500, "sharing_failed", fmt.Sprintf("Sharing operation failed: %v", err)
	}
}
