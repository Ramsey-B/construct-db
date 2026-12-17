package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"reflect"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

// This first adapter uses 16 stable logical routing partitions. They are not
// claims about Iceberg's physical partition layout or I/O pruning.
const PartitionAlgorithm = "record-id-sha256-prefix-v1"

// One immutable-file page is large enough to amortize object open, Parquet
// footer and durable-checkpoint costs while remaining a fixed per-worker bound.
// The byte cap, not the record cap, governs wide JSON documents.
const InferencePageRecords = 4096
const InferencePageBytes = 64 << 20
const InferencePagesPerTurn = 4

var ErrPending = errors.New("schema inference checkpointed; more work remains")

type Partition struct {
	Prefix  string
	Version string // SHA256 of every ordered live record identity/version token
	Records int64
}
type InferenceRecord struct {
	ID, Version string
	Raw         []byte
	// OpenRaw opens the immutable version named by the page. It must verify
	// payload integrity before EOF. A streamed record has its own page and no
	// buffered Raw value.
	OpenRaw func(context.Context) (io.ReadCloser, error) `json:"-"`
}
type RecordPage struct {
	Records []InferenceRecord
	// Cursor is an optional source-owned continuation token. Immutable-file
	// sources use it to page without imposing a global record-ID sort. Legacy and
	// partition sources may leave it empty and advance by the final record ID.
	Cursor string
	Done   bool
}

// PartitionSnapshot proves all 16 disjoint live populations at its pinned cut.
// Inventory is metadata-only; false means its coverage budget was exhausted.
// Page is strictly record-ID ordered and excludes tombstones. Version tokens must
// change whenever raw bytes change. Implementations verify payload integrity.
type PartitionSnapshot interface {
	Snapshot
	Inventory(context.Context, int64) ([]Partition, bool, error)
	Page(context.Context, Partition, string, int) (RecordPage, error)
}

// Private checkpoint, never exposed to a model. Evidence and cursor advance in
// one CAS. At most one checkpoint per routing partition is retained; new source
// versions/limits replace old contributions rather than subtracting sketches.
type Checkpoint struct {
	Revision  int64
	Source    jsonprofile.Source
	Partition string
	Cursor    string
	Digest    []byte
	Evidence  []byte
	Done      bool
}
type Checkpoints interface {
	LoadCheckpoint(context.Context, jsonprofile.Collection, string) (Checkpoint, error)
	SaveCheckpoint(context.Context, int64, Checkpoint) (Checkpoint, error)
}

func RecordPartition(id string) string {
	h := sha256.Sum256([]byte(id))
	return hex.EncodeToString(h[:1])[:1]
}
func WriteRecordToken(h hash.Hash, id, version string) {
	// JSON tuples are unambiguous and preserve arbitrary ID bytes/characters.
	b, _ := json.Marshal([]string{id, version})
	h.Write(b)
	h.Write([]byte{'\n'})
}

func (s *Service) incremental(ctx context.Context, snap PartitionSnapshot, repo Checkpoints, previous Generation) (Generation, error) {
	parts, complete, err := s.inventory(ctx, snap)
	if err != nil {
		return Generation{}, err
	}
	if !complete {
		return Generation{}, jsonprofile.ErrIncomplete
	} // caller uses bounded full-profile refusal path
	if len(parts) != 16 {
		return Generation{}, ErrNotReady
	}
	children := make([]*jsonprofile.Evidence, 16)
	used := 0
	for i, part := range parts {
		prefix := string("0123456789abcdef"[i])
		if part.Prefix != prefix || part.Records < 0 || len(part.Version) != 64 {
			return Generation{}, ErrNotReady
		}
		source := jsonprofile.Source{Collection: snap.Identity().Collection, Slice: PartitionAlgorithm + ":" + jsonprofile.EvidenceVersion + ":" + prefix, Snapshot: part.Version}
		state, err := repo.LoadCheckpoint(ctx, source.Collection, prefix)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return Generation{}, err
		}
		expected := state.Revision
		var evidence *jsonprofile.Evidence
		digest := sha256.New()
		if state.Source == source {
			evidence, err = jsonprofile.DecodeEvidence(state.Evidence)
			if err != nil {
				return Generation{}, err
			}
			if evidence.Partition() != prefix || !evidence.IsLeaf() || evidence.Summary().Source != source {
				return Generation{}, ErrNotReady
			}
			if !reflect.DeepEqual(evidence.Summary().Limits, s.limits) {
				evidence = nil
			} else {
				if err = digest.(encoding.BinaryUnmarshaler).UnmarshalBinary(state.Digest); err != nil {
					return Generation{}, ErrNotReady
				}
			}
		}
		if evidence == nil {
			state = Checkpoint{Source: source, Partition: prefix}
			p, err := jsonprofile.New(source, s.limits)
			if err != nil {
				return Generation{}, err
			}
			evidence, err = p.Evidence(prefix)
			if err != nil {
				return Generation{}, err
			}
			digest = sha256.New()
		}
		if !state.Done {
			if used == InferencePagesPerTurn {
				return Generation{}, ErrPending
			}
			if !inferencePageReady(ctx) {
				return Generation{}, inferencePageYield()
			}
			limit := InferencePageRecords
			if s.limits.Records < int64(limit) {
				limit = int(s.limits.Records)
			}
			page, err := snap.Page(ctx, part, state.Cursor, limit)
			if err != nil {
				return Generation{}, err
			}
			if len(page.Records) > limit || (len(page.Records) == 0 && !page.Done) {
				return Generation{}, ErrNotReady
			}
			pageBytes := 0
			for _, record := range page.Records {
				if len(record.Raw) > InferencePageBytes-pageBytes || !record.validProfileInput(len(page.Records)) {
					return Generation{}, ErrNotReady
				}
				pageBytes += len(record.Raw)
				if _, err = (jsonprofile.RecordKey{Collection: source.Collection, RecordID: record.ID}).Encoding(); err != nil {
					return Generation{}, ErrNotReady
				}
				if record.ID <= state.Cursor || RecordPartition(record.ID) != prefix || record.Version == "" || len(record.Version) > 256 || !utf8.ValidString(record.Version) {
					return Generation{}, ErrNotReady
				}
				WriteRecordToken(digest, record.ID, record.Version)
				state.Cursor = record.ID
			}
			pageEvidence, err := profilePage(ctx, source, s.limits, nil, prefix, true, page.Records)
			if err != nil {
				return Generation{}, err
			}
			evidence, err = jsonprofile.AppendLeafPage(evidence, pageEvidence)
			if err != nil {
				return Generation{}, err
			}
			if evidence.Summary().RecordsSeen > part.Records {
				return Generation{}, ErrNotReady
			}
			state.Done = page.Done
			state.Digest, err = digest.(encoding.BinaryMarshaler).MarshalBinary()
			if err != nil {
				return Generation{}, err
			}
			state.Evidence, err = evidence.EncodePrivate()
			if err != nil {
				return Generation{}, err
			}
			if state.Done && (evidence.Summary().RecordsSeen != part.Records || hex.EncodeToString(digest.Sum(nil)) != part.Version) {
				return Generation{}, ErrNotReady
			}
			if _, err = repo.SaveCheckpoint(ctx, expected, state); err != nil {
				return Generation{}, err
			}
			used++
			if !state.Done {
				return Generation{}, ErrPending
			}
		}
		if evidence.Summary().RecordsSeen != part.Records || hex.EncodeToString(digest.Sum(nil)) != part.Version {
			return Generation{}, ErrNotReady
		}
		children[i] = evidence
	}
	root, err := jsonprofile.Aggregate(snap.Identity(), "", children)
	if err != nil {
		return Generation{}, err
	}
	return s.publish(ctx, previous.Revision, root.SummaryWithExamples(), root.DiscoverySignatures())
}
