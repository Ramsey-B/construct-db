package uihost

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

var collectionIconIDs = map[string]bool{
	"database": true, "device": true, "users": true, "user": true,
	"software": true, "server": true, "cloud": true, "shield": true,
	"alert": true, "key": true, "package": true, "document": true,
	"network": true, "globe": true, "chart": true, "flask": true,
}

type collectionIcon struct {
	Collection string `json:"collection"`
	Icon       string `json:"icon"`
	Revision   int64  `json:"revision"`
}

func (s *Server) collectionIcons(w http.ResponseWriter, r *http.Request, identity Identity) {
	w.Header().Set("Cache-Control", "no-store")
	if s.iconDB == nil {
		writeError(w, 503, "icon_store_unavailable", "Icon storage is unavailable")
		return
	}
	if r.URL.Path == "/ui/collection-icons/search" && r.Method == http.MethodPost {
		var input struct {
			Collections []string `json:"collections"`
		}
		if !decodeStrict(w, r, 32768, &input) {
			return
		}
		if input.Collections == nil || len(input.Collections) > 100 {
			writeError(w, 400, "invalid_collections", "At most 100 collections are allowed")
			return
		}
		for _, name := range input.Collections {
			if !validIconCollection(name) {
				writeError(w, 400, "invalid_collection", "Invalid collection name")
				return
			}
		}
		// Automatic choices are presentation defaults, never replacements for a
		// saved choice. Failure leaves the neutral icon and does not block browsing.
		s.initializeCollectionIcons(r.Context(), identity, input.Collections)
		names, _ := json.Marshal(input.Collections)
		rows, err := s.iconDB.QueryContext(r.Context(), `SELECT collection,icon,revision FROM ui.collection_icons WHERE tenant_id=$1 AND collection IN (SELECT jsonb_array_elements_text($2::jsonb))`, identity.TenantID, string(names))
		if err != nil {
			writeError(w, 500, "icon_store_failed", "Icons could not be loaded")
			return
		}
		defer rows.Close()
		icons := []collectionIcon{}
		for rows.Next() {
			var item collectionIcon
			if err = rows.Scan(&item.Collection, &item.Icon, &item.Revision); err != nil {
				writeError(w, 500, "icon_store_failed", "Icons could not be loaded")
				return
			}
			icons = append(icons, item)
		}
		if rows.Err() != nil {
			writeError(w, 500, "icon_store_failed", "Icons could not be loaded")
			return
		}
		writeJSON(w, 200, map[string]any{"icons": icons})
		return
	}
	if r.Method != http.MethodPut {
		methodNotAllowed(w, http.MethodPut)
		return
	}
	name, err := url.PathUnescape(strings.TrimPrefix(r.URL.EscapedPath(), "/ui/collection-icons/"))
	if err != nil || !validIconCollection(name) {
		writeError(w, 400, "invalid_collection", "Invalid collection name")
		return
	}
	var input struct {
		Icon             string `json:"icon"`
		ExpectedRevision *int64 `json:"expected_revision"`
	}
	if !decodeStrict(w, r, 2048, &input) {
		return
	}
	if !collectionIconIDs[input.Icon] || input.ExpectedRevision == nil || *input.ExpectedRevision < 0 {
		writeError(w, 400, "invalid_icon", "Choose an available icon and a nonnegative revision")
		return
	}
	tx, err := s.iconDB.BeginTx(r.Context(), nil)
	if err != nil {
		writeError(w, 500, "icon_store_failed", "Icon could not be saved")
		return
	}
	defer tx.Rollback()
	var item collectionIcon
	err = tx.QueryRowContext(r.Context(), `INSERT INTO ui.collection_icons(tenant_id,collection,icon,revision,updated_by)
 SELECT $1,$2,$3,1,$4 WHERE $5::bigint=0
 ON CONFLICT (tenant_id,collection) DO NOTHING RETURNING collection,icon,revision`, identity.TenantID, name, input.Icon, identity.UserID, input.ExpectedRevision).Scan(&item.Collection, &item.Icon, &item.Revision)
	if errors.Is(err, sql.ErrNoRows) && *input.ExpectedRevision > 0 {
		err = tx.QueryRowContext(r.Context(), `UPDATE ui.collection_icons SET icon=$3,revision=revision+1,updated_by=$4,updated_at=now() WHERE tenant_id=$1 AND collection=$2 AND revision=$5 RETURNING collection,icon,revision`, identity.TenantID, name, input.Icon, identity.UserID, input.ExpectedRevision).Scan(&item.Collection, &item.Icon, &item.Revision)
	}
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, 409, "revision_conflict", "This icon changed elsewhere. Reload the current choice and try again.")
		return
	}
	if err == nil {
		_, err = tx.ExecContext(r.Context(), `INSERT INTO ui.audit_events(tenant_id,user_id,action,artifact_type,artifact_id,diff,result) VALUES($1,$2,'collection.icon.update','collection_icon',$3,jsonb_build_object('icon',$4::text),'ok')`, identity.TenantID, identity.UserID, name, input.Icon)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		writeError(w, 500, "icon_store_failed", "Icon could not be saved")
		return
	}
	writeJSON(w, 200, item)
}

func validIconCollection(name string) bool {
	return len(name) > 0 && len(name) <= 256 && !strings.ContainsAny(name, "/\x00\r\n")
}
