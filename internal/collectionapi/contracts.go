// Package collectionapi exposes the opt-in collection workflow over replaceable
// semantic ports. It does not import a database driver or storage adapter.
package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

var (
	ErrInvalid       = errors.New("invalid_request")
	ErrMissing       = errors.New("not_found")
	ErrConflict      = errors.New("conflict")
	ErrNotReady      = errors.New("schema_not_ready")
	ErrVisibility    = errors.New("write_not_visible")
	ErrCapacity      = errors.New("capacity_exhausted")
	ErrExpired       = errors.New("operation_expired")
	ErrCursorExpired = errors.New("cursor_expired")
	ErrUnsupported   = errors.New("unsupported_query")
	ErrBudget        = errors.New("query_budget")
)

type After struct {
	RecordID    string `json:"record_id"`
	OperationID string `json:"operation_id"`
}
type Receipt struct {
	OperationID string    `json:"operation_id"`
	Revision    int64     `json:"revision"`
	Published   bool      `json:"published"`
	ExpiresAt   time.Time `json:"expires_at"`
}
type RawRecord struct {
	Raw      []byte
	Revision int64
}
type Records interface {
	Issue(context.Context, jsonprofile.RecordKey) (string, error)
	Write(context.Context, jsonprofile.RecordKey, string, []byte, bool) (Receipt, error)
	Receipt(context.Context, jsonprofile.RecordKey, string) (Receipt, error)
	Get(context.Context, jsonprofile.RecordKey, string) (RawRecord, error)
}
type Schema struct {
	State           string   `json:"state"` // missing, stale, incomplete, ready; relative to captured published cut
	Generation      int64    `json:"generation"`
	Source          string   `json:"source"`
	CatalogSource   string   `json:"catalog_source,omitempty"`
	RecordsSeen     int64    `json:"records_seen"`
	RecordsProfiled int64    `json:"records_profiled"`
	Complete        bool     `json:"coverage_complete"`
	Reasons         []string `json:"incomplete_reasons,omitempty"`
}
type FieldSearch struct {
	Generation int64  `json:"generation"`
	AfterPath  string `json:"after_path,omitempty"`
	Limit      int    `json:"limit"`
	Text       string `json:"text,omitempty"`
	Type       string `json:"type,omitempty"`
}
type FieldPage struct {
	Generation       int64               `json:"generation"`
	Source           string              `json:"source"`
	CoverageComplete bool                `json:"coverage_complete"`
	Fields           []jsonprofile.Field `json:"fields"`
	NextPath         string              `json:"next_path,omitempty"`
}

// FieldTermLookup optionally unions literal path matches in one generation-bound
// ordered page. Any continuation is incomplete evidence, not silent truncation.
// Used only for bounded server preparation, not model-issued lookup authority.
type FieldTermLookup interface {
	FieldsAnyText(context.Context, jsonprofile.Collection, int64, []string, int) (FieldPage, error)
}

// FieldIDLookup hydrates trusted IDs returned by metadata navigation. It is
// generation-bound and must fail if any requested current field is absent.
// It never exposes examples or value domains.
type FieldIDLookup interface {
	FieldsByID(context.Context, jsonprofile.Collection, int64, []string) (FieldPage, error)
}

// CurrentFieldIDLookup atomically captures the current published generation and
// returns the requested fields from that same generation. It avoids manufacturing
// a schema conflict when publication advances between a separate header read and
// generation-pinned lookup. The returned generation/source remain mandatory
// evidence; absence of any requested field must fail.
type CurrentFieldIDLookup interface {
	CurrentFieldsByID(context.Context, jsonprofile.Collection, []string) (FieldPage, error)
}

// CurrentSchemaFieldLookup atomically captures one current published schema
// header and its first bounded field page. It prevents a neutral publication
// between separate header/page reads from manufacturing a planning conflict.
// Continuations remain generation-pinned through ordinary Fields.
type CurrentSchemaFieldLookup interface {
	CurrentSchemaFields(context.Context, jsonprofile.Collection, int) (Schema, FieldPage, error)
}

// FieldTreeLookup is an optional generation-bound structural navigation port.
// It returns no values, examples, source addresses, or execution authority.
type FieldTreeLookup interface {
	FieldChildren(context.Context, jsonprofile.Collection, schemacatalog.ChildSearch) (schemacatalog.ChildPage, error)
}
type Catalog interface {
	Schema(context.Context, jsonprofile.Collection, []After) (Schema, error)
	Fields(context.Context, jsonprofile.Collection, FieldSearch) (FieldPage, error)
}

// PublishedCatalog reads the latest published metadata without waiting for data
// ingestion or inference. Source identifies the metadata's source, not a promise
// that it describes the newest data. Executors validate referenced contracts on
// their captured data; write receipts remain execution visibility constraints.
type PublishedCatalog interface {
	PublishedSchema(context.Context, jsonprofile.Collection) (Schema, error)
}

// FieldLookup is an optional, exact metadata lookup capability. It must return
// only the requested field at the requested generation, without implicit examples
// or a continuation. ErrMissing means the referenced field is absent, not no data.
type FieldLookup interface {
	FieldByID(context.Context, jsonprofile.Collection, int64, string) (FieldPage, error)
}
type Query struct {
	Collections          []CollectionVersion   `json:"collections,omitempty"`
	Relationships        []RelationshipVersion `json:"relationships,omitempty"`
	RightGeneration      int64                 `json:"right_generation,omitempty"`
	RelationshipRevision int64                 `json:"relationship_revision,omitempty"`
	RightAfter           []After               `json:"right_after,omitempty"`
	Generation           int64                 `json:"generation"`
	Plan                 queryspec.Plan        `json:"plan"`
	After                []After               `json:"after,omitempty"`
	Limits               queryspec.Limits      `json:"limits"`
}
type CollectionVersion struct {
	Collection string  `json:"collection"`
	Generation int64   `json:"generation"`
	After      []After `json:"after,omitempty"`
	Source     string  `json:"source,omitempty"`
}
type RelationshipVersion struct {
	ID       string `json:"id"`
	Revision int64  `json:"revision"`
}
type QueryRecord struct {
	ID  string `json:"id"`
	Raw string `json:"raw"`
}
type Result struct {
	Snapshot *QuerySnapshot `json:"snapshot,omitempty"`
	// Internal handoff for a paged question or initial retained query. Questions
	// expose Page separately; snapshots/start emits the page shape directly,
	// never a fabricated count or whole-result completeness value.
	Page *RecordPage `json:"-"`
	// Populated by the direct-query HTTP boundary, not by storage adapters.
	// Question responses carry this at their top level instead.
	ExecutedQueries      []Query               `json:"executed_queries,omitempty"`
	Collections          []CollectionVersion   `json:"collections,omitempty"`
	Relationships        []RelationshipVersion `json:"relationships,omitempty"`
	RightGeneration      int64                 `json:"right_generation,omitempty"`
	RightSource          string                `json:"right_source,omitempty"`
	RelationshipRevision int64                 `json:"relationship_revision,omitempty"`
	Generation           int64                 `json:"generation"`
	Source               string                `json:"source"`
	Complete             bool                  `json:"complete"`
	Count                int64                 `json:"count"`
	Records              []QueryRecord         `json:"records,omitempty"`
	Sum                  *string               `json:"sum,omitempty"`
	Groups               json.RawMessage       `json:"groups,omitempty"`
}
type Executor interface {
	Execute(context.Context, jsonprofile.Collection, Query) (Result, error)
}
