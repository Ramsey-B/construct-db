package schemapg

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/schemacatalog"
)

// SemanticDocuments pages currently published, value-free structural summaries
// before explicitly scoped descriptions. Tenant-wide prose is intentionally
// excluded because it cannot nominate one collection without replicating a vector
// across the whole catalog.
func (r *Repository) SemanticDocuments(ctx context.Context, tenant string, after metanav.DocumentCursor, limit int) (metanav.DocumentPage, error) {
	return r.semanticDocuments(ctx, r.db, tenant, after, limit)
}

type semanticDocumentQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type semanticDocumentSnapshot struct {
	repository *Repository
	tx         *sql.Tx
	tenant     string
}

func (r *Repository) BeginSemanticSnapshot(ctx context.Context, tenant string) (metanav.DocumentSnapshot, error) {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil {
		return nil, schemacatalog.ErrSearch
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return &semanticDocumentSnapshot{repository: r, tx: tx, tenant: tenant}, nil
}

func (s *semanticDocumentSnapshot) SemanticDocuments(ctx context.Context, tenant string, after metanav.DocumentCursor, limit int) (metanav.DocumentPage, error) {
	if s.tx == nil || tenant != s.tenant {
		return metanav.DocumentPage{}, schemacatalog.ErrSearch
	}
	return s.repository.semanticDocuments(ctx, s.tx, tenant, after, limit)
}

func (s *semanticDocumentSnapshot) Close() error {
	if s.tx == nil {
		return nil
	}
	err := s.tx.Commit()
	s.tx = nil
	return err
}

func (r *Repository) semanticDocuments(ctx context.Context, query semanticDocumentQuerier, tenant string, after metanav.DocumentCursor, limit int) (metanav.DocumentPage, error) {
	var out metanav.DocumentPage
	if limit < 1 || limit > 100 ||
		(jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil ||
		!validSemanticDocumentCursor(after) {
		return out, schemacatalog.ErrSearch
	}
	phase := after.Phase
	if phase == "" {
		phase = "structural"
	}
	if phase == "structural" {
		structural, complete, err := r.semanticStructuralDocuments(ctx, query, tenant, after.DocumentID, limit)
		if err != nil {
			return out, err
		}
		out.Documents = append(out.Documents, structural.Documents...)
		if !complete {
			return structural, nil
		}
		remaining := limit - len(out.Documents)
		if remaining == 0 {
			out.Next = metanav.DocumentCursor{Phase: "description"}
			return out, nil
		}
		descriptions, err := r.semanticDescriptionDocuments(ctx, query, tenant, metanav.DocumentCursor{Phase: "description"}, remaining)
		if err != nil {
			return metanav.DocumentPage{}, err
		}
		out.Documents = append(out.Documents, descriptions.Documents...)
		out.Next = descriptions.Next
		return out, nil
	}
	return r.semanticDescriptionDocuments(ctx, query, tenant, after, limit)
}

func validSemanticDocumentCursor(after metanav.DocumentCursor) bool {
	switch after.Phase {
	case "":
		return after.DocumentID == "" && after.DescriptionID == "" && after.Collection == ""
	case "structural":
		if after.DescriptionID != "" || after.Collection != "" {
			return false
		}
		if after.DocumentID == "" {
			return true
		}
		decoded, err := hex.DecodeString(after.DocumentID)
		return err == nil && len(decoded) == 32
	case "description":
		return after.DocumentID == "" &&
			(after.DescriptionID == "" || schemacatalog.ValidMeaningID(after.DescriptionID)) &&
			(after.Collection == "" || (jsonprofile.Collection{TenantID: "cursor", CollectionID: after.Collection}).Validate() == nil) &&
			(after.DescriptionID == "") == (after.Collection == "")
	default:
		return false
	}
}

func (r *Repository) semanticStructuralDocuments(ctx context.Context, query semanticDocumentQuerier, tenant, after string, limit int) (metanav.DocumentPage, bool, error) {
	out := metanav.DocumentPage{}
	rows, err := query.QueryContext(ctx, `SELECT d.document_id,d.document
FROM json_schema.current c
JOIN json_schema.navigation_documents d ON d.generation_id=c.catalog_id
WHERE c.namespace=$1 AND c.tenant=$2 AND d.kind='structural' AND d.semantic
 AND d.document_id>$3
ORDER BY d.document_id LIMIT $4`, r.namespace, tenant, after, limit+1)
	if err != nil {
		return out, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var raw []byte
		if err = rows.Scan(&id, &raw); err != nil {
			return metanav.DocumentPage{}, false, err
		}
		if len(out.Documents) == limit {
			out.Next = metanav.DocumentCursor{Phase: "structural", DocumentID: out.Documents[len(out.Documents)-1].ID}
			return out, false, nil
		}
		var document metanav.Document
		if json.Unmarshal(raw, &document) != nil || document.ID != id ||
			document.Kind != metanav.StructuralDocument || !document.Semantic ||
			document.Tenant != tenant || document.Collection == "" || document.Digest == "" {
			return metanav.DocumentPage{}, false, schemacatalog.ErrNotReady
		}
		out.Documents = append(out.Documents, document)
	}
	if err = rows.Err(); err != nil {
		return metanav.DocumentPage{}, false, err
	}
	return out, true, nil
}

func (r *Repository) semanticDescriptionDocuments(ctx context.Context, query semanticDocumentQuerier, tenant string, after metanav.DocumentCursor, limit int) (metanav.DocumentPage, error) {
	var out metanav.DocumentPage
	rows, err := query.QueryContext(ctx, `SELECT m.id,c.collection,m.document,m.field,f.field
FROM json_schema.meaning m
JOIN LATERAL unnest(m.collections) scoped(collection) ON true
JOIN json_schema.current c ON c.namespace=m.namespace AND c.tenant=m.tenant
 AND c.collection=scoped.collection
LEFT JOIN json_schema.fields f ON f.catalog_id=c.catalog_id AND f.field_id=m.field
WHERE m.scope=$1 AND m.namespace=$2 AND m.tenant=$3 AND m.kind='description'
 AND NOT m.deleted AND (m.id,c.collection)>($4,$5) AND (m.field='' OR f.field IS NOT NULL)
ORDER BY m.id COLLATE "C",c.collection COLLATE "C" LIMIT $6`,
		r.discoveryScope(tenant), r.namespace, tenant, after.DescriptionID, after.Collection, limit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	var lastDescription, lastCollection string
	for rows.Next() {
		var descriptionID, collection, fieldID string
		var rawDescription []byte
		var rawField sql.NullString
		if err = rows.Scan(&descriptionID, &collection, &rawDescription, &fieldID, &rawField); err != nil {
			return out, err
		}
		if len(out.Documents) == limit {
			out.Next = metanav.DocumentCursor{Phase: "description", DescriptionID: lastDescription, Collection: lastCollection}
			break
		}
		var description schemacatalog.Description
		if json.Unmarshal(rawDescription, &description) != nil || description.ID != descriptionID ||
			description.Deleted || description.Revision < 1 || description.Validate(tenant) != nil ||
			len(description.Scope.Collections) == 0 {
			return out, schemacatalog.ErrNotReady
		}
		var fields []jsonprofile.Field
		if fieldID != "" {
			if !rawField.Valid {
				return out, schemacatalog.ErrNotReady
			}
			var field jsonprofile.Field
			if json.Unmarshal([]byte(rawField.String), &field) != nil || field.ID != fieldID {
				return out, schemacatalog.ErrNotReady
			}
			fields = []jsonprofile.Field{field}
		}
		semanticText := description.Text
		if len(description.Aliases) > 0 {
			semanticText += " " + strings.Join(description.Aliases, " ")
		}
		documents, _, buildErr := metanav.Build(tenant, collection, fields, []metanav.Description{{
			ID: description.ID, FieldID: fieldID, Text: semanticText, Revision: description.Revision,
		}})
		if buildErr != nil {
			return out, schemacatalog.ErrNotReady
		}
		found := false
		for _, document := range documents {
			if document.Semantic {
				out.Documents = append(out.Documents, document)
				found = true
			}
		}
		if !found {
			return out, schemacatalog.ErrNotReady
		}
		lastDescription, lastCollection = descriptionID, collection
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if err = rows.Close(); err != nil {
		return out, err
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	return out, nil
}

var _ metanav.SnapshotDocumentSource = (*Repository)(nil)
