// Package ingest is the adapter-neutral edge of ingestion. Adapters emit one
// message stream. Apply writes that stream through the collection admission
// contract and stores a checkpoint only after the messages it covers are accepted.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
)

// ErrBackpressure means admission cannot take another record yet. The checkpoint
// stays where it was. The adapter is expected to block with this error.
var ErrBackpressure = errors.New("admission capacity exhausted")

// ErrRecordTooLarge means one source item exceeds the core record limit and no
// quarantine store was given. It is not written and the checkpoint does not
// advance past it.
var ErrRecordTooLarge = errors.New("record exceeds core record limit")

// ErrDefectRate means this run quarantined more than the allowed share of its
// records. The last checkpoint stays where it was.
var ErrDefectRate = errors.New("too many source records were quarantined")

// Capabilities is what an integration may rely on. Undeclared behavior is not
// required by the conformance suite.
type Capabilities struct {
	Incremental     bool            `json:"incremental"`
	FullListing     bool            `json:"full_listing"`
	EmitsRemoved    bool            `json:"emits_removed"`
	SourceTotal     bool            `json:"source_total"`
	Partitions      bool            `json:"partitions"`
	StopResume      bool            `json:"stop_resume"`
	ExpiringCursors bool            `json:"expiring_cursors"`
	ConfigSchema    json.RawMessage `json:"config_schema,omitempty"`
}

// Message is one item in a read stream. Exactly one payload field is set.
type Message struct {
	Record            *Record            `json:"record,omitempty"`
	Removed           *Removed           `json:"removed,omitempty"`
	Checkpoint        *Checkpoint        `json:"checkpoint,omitempty"`
	PartitionComplete *PartitionComplete `json:"partition_complete,omitempty"`
	Error             *Error             `json:"error,omitempty"`
	Log               *Log               `json:"log,omitempty"`
}

// Record is one source item, unchanged.
type Record struct {
	Stream    string          `json:"stream"`
	Partition string          `json:"partition"`
	Data      json.RawMessage `json:"data"`
}

// Removed is a source-reported deletion.
type Removed struct {
	Stream    string          `json:"stream"`
	Partition string          `json:"partition"`
	ID        string          `json:"id,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
}

// Checkpoint covers every record and removal before it on this partition.
// Discard drops the in-progress count, as an expired cursor must. Restart
// marks a cursor the next run reads from the beginning.
type Checkpoint struct {
	Partition string `json:"partition"`
	State     string `json:"state"`
	Discard   bool   `json:"discard,omitempty"`
	Restart   bool   `json:"restart,omitempty"`
}

// PartitionComplete ends a partition. FullListing permits reconciliation.
type PartitionComplete struct {
	Partition   string `json:"partition"`
	FullListing bool   `json:"full_listing"`
	SourceTotal *int64 `json:"source_total,omitempty"`
}

// Error is the adapter's observation. Classification stays outside the adapter.
type Error struct {
	Partition string `json:"partition,omitempty"`
	ClassHint string `json:"class_hint,omitempty"`
	Status    int    `json:"status,omitempty"`
	Code      string `json:"code,omitempty"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable,omitempty"`
}

// Log is a redacted diagnostic.
type Log struct {
	Level   string `json:"level"`
	Message string `json:"message"`
}

// Handle is the proxy's injection point. Adapters receive it and do not log it.
type Handle struct {
	Authorization string `json:"-"`
}

// ReadRequest is one partition read.
type ReadRequest struct {
	Config    json.RawMessage
	Handle    Handle
	Stream    string
	Partition string
	State     string
	Full      bool
	MaxPages  int
}

// Adapter is the retrieval contract. Config bytes never contain a secret.
type Adapter interface {
	Capabilities() Capabilities
	Validate(config json.RawMessage) error
	Check(ctx context.Context, config json.RawMessage, handle Handle) error
	Discover(ctx context.Context, config json.RawMessage, handle Handle) (json.RawMessage, error)
	Read(ctx context.Context, req ReadRequest, emit func(Message) error) error
}
