// Package fieldvalue defines the engine-independent contract for the derived
// typed field-occurrence and value-posting index. Bulk implementations belong in
// object storage; these types do not select DuckDB, Iceberg or a control store.
package fieldvalue

import (
	"context"
	"encoding/hex"
	"errors"

	"jsonstorage/internal/jsonprofile"
)

const (
	ExtractionVersion    = "field-occurrence-v1"
	NormalizationVersion = "typed-equality-v1"
	NoiseVersion         = jsonprofile.PlaceholderNoiseVersion
	MaxMutationsPerBatch = 128
	MaxNominationBatch   = 8

	TypeString      = "string"
	TypeInteger     = "integer"
	TypeWideInteger = "integer_wide"
	TypeDecimal     = "decimal"
	TypeBoolean     = "boolean"
	TypeNull        = "null"
)

var (
	ErrInvalid            = errors.New("invalid field-value contract")
	ErrIncompleteCoverage = errors.New("field-value coverage is incomplete")
	ErrStaleMutation      = errors.New("field-value mutation revision is stale")
	ErrFieldNotFound      = errors.New("field is not present in the bound catalog")
)

// Scope is the smallest independently covered and published index population.
// Namespace remains explicit because a tenant can host multiple isolated catalogs.
type Scope struct {
	Tenant     string `json:"tenant"`
	Namespace  string `json:"namespace"`
	Collection string `json:"collection"`
}

func (s Scope) Valid() bool {
	return s.Tenant != "" && s.Namespace != "" && s.Collection != ""
}

// SourceCut identifies the authoritative collection state to which coverage or a
// measurement applies. Strings avoid leaking an engine-specific snapshot type.
type SourceCut struct {
	TableUUID        string `json:"table_uuid"`
	Snapshot         string `json:"snapshot"`
	SchemaSnapshotID int64  `json:"schema_snapshot_id,omitempty"`
}

func (s SourceCut) Valid() bool {
	return s.TableUUID != "" && s.Snapshot != "" && s.SchemaSnapshotID >= 0
}

// MemberPosition preserves correlation through every nested array. ArrayFieldID
// names the array container in the schema catalog; Ordinal is its zero-based member.
type MemberPosition struct {
	ArrayFieldID string `json:"array_field_id"`
	Ordinal      uint32 `json:"ordinal"`
}

// Occurrence is one typed scalar or explicit JSON-null occurrence. JSON paths are
// intentionally absent: FieldID resolves them through the compact schema catalog.
type Occurrence struct {
	Scope
	FieldID        string           `json:"field_id"`
	RecordID       string           `json:"record_id"`
	RecordRevision int64            `json:"record_revision"`
	ContentProof   string           `json:"content_proof"`
	Origin         SourceCut        `json:"origin"`
	Type           string           `json:"type"`
	ValueDigest    string           `json:"value_digest"`
	DigestKeyID    string           `json:"digest_key_id"`
	Canonical      *string          `json:"canonical_value,omitempty"`
	KnownNoise     bool             `json:"known_noise"`
	MemberLineage  []MemberPosition `json:"member_lineage,omitempty"`
	Count          int64            `json:"occurrence_count"`
	Extraction     string           `json:"extraction_version"`
	Normalization  string           `json:"normalization_version"`
}

func (o Occurrence) Valid() bool {
	if !o.Scope.Valid() || o.FieldID == "" || o.RecordID == "" || o.RecordRevision < 1 || o.ContentProof == "" || !o.Origin.Valid() ||
		o.DigestKeyID == "" || o.Count < 1 || o.Extraction != ExtractionVersion || o.Normalization != NormalizationVersion || !validType(o.Type) ||
		o.KnownNoise && o.Type != TypeString {
		return false
	}
	b, err := hex.DecodeString(o.ValueDigest)
	if err != nil || len(b) != 32 || len(o.MemberLineage) > 64 {
		return false
	}
	for _, p := range o.MemberLineage {
		if p.ArrayFieldID == "" {
			return false
		}
	}
	return true
}

func validType(kind string) bool {
	switch kind {
	case TypeString, TypeInteger, TypeWideInteger, TypeDecimal, TypeBoolean, TypeNull:
		return true
	default:
		return false
	}
}

type Coverage struct {
	Scope
	Source            SourceCut `json:"source"`
	Status            string    `json:"status"` // complete or incomplete
	ExpectedRecords   int64     `json:"expected_records"`
	IndexedRecords    int64     `json:"indexed_records"`
	Extraction        string    `json:"extraction_version"`
	Normalization     string    `json:"normalization_version"`
	DigestKeyID       string    `json:"digest_key_id"`
	IncompleteReasons []string  `json:"incomplete_reasons,omitempty"`
}

func (c Coverage) Complete() bool {
	return c.Valid() && c.Status == "complete"
}

func (c Coverage) Valid() bool {
	if !c.Scope.Valid() || !c.Source.Valid() || c.ExpectedRecords < 0 || c.IndexedRecords < 0 || c.DigestKeyID == "" ||
		c.Extraction != ExtractionVersion || c.Normalization != NormalizationVersion {
		return false
	}
	switch c.Status {
	case "complete":
		return c.ExpectedRecords == c.IndexedRecords && len(c.IncompleteReasons) == 0
	case "incomplete":
		return len(c.IncompleteReasons) > 0
	default:
		return false
	}
}

type FieldRef struct {
	Scope
	FieldID string `json:"field_id"`
	Type    string `json:"type"`
}

func (f FieldRef) Valid() bool { return f.Scope.Valid() && f.FieldID != "" && validType(f.Type) }

// FieldStatistics distinguishes occurrence, parent and parent/value membership
// populations. Missing records are TotalRecords-KeyedRecords; explicit null is a
// separate TypeNull field population.
type FieldStatistics struct {
	Field           FieldRef `json:"field"`
	Method          string   `json:"method"` // exact_value_v1 or exact_digest_v1
	TotalRecords    int64    `json:"total_records"`
	KeyedRecords    int64    `json:"keyed_records"`
	Occurrences     int64    `json:"occurrences"`
	Memberships     int64    `json:"memberships"`
	DistinctValues  int64    `json:"distinct_values"`
	MaxMultiplicity int64    `json:"max_multiplicity"`
	Source          Coverage `json:"source"`
}

type ProbeRequest struct {
	Reference FieldRef `json:"reference"`
	Target    FieldRef `json:"target"`
	MaxValues int      `json:"max_values"`
}

type ProbeResult struct {
	Method            string   `json:"method"`
	Status            string   `json:"status"` // exact or domain_limit_exceeded
	ObservedDistinct  int64    `json:"observed_distinct"`
	ReferenceDistinct *int64   `json:"reference_distinct,omitempty"`
	MatchedDistinct   *int64   `json:"matched_distinct,omitempty"`
	ReferenceSource   Coverage `json:"reference_source"`
	TargetSource      Coverage `json:"target_source"`
}

type PairRequest struct {
	Left  FieldRef `json:"left"`
	Right FieldRef `json:"right"`
	// PostingComplete is an internal physical-planning proof, not caller
	// authority. Integer postings contain every eligible value. String postings
	// omit the fixed placeholder vocabulary, so the schema layer may set these
	// flags only when a complete private domain proves that no omitted value is
	// present. Readers must fall back to occurrences when either proof is absent.
	LeftPostingComplete  bool `json:"-"`
	RightPostingComplete bool `json:"-"`
}

// CompoundRequest measures one ordered scalar tuple on each side. Components
// are positionally paired and may use different supported scalar types. The
// implementation must group complete tuples before joining them; it must not
// concatenate values or materialize the cross-collection row product.
type CompoundRequest struct {
	Left  []FieldRef `json:"left"`
	Right []FieldRef `json:"right"`
}

type Population struct {
	TotalRecords       int64 `json:"total_records"`
	KeyedRecords       int64 `json:"keyed_records"`
	Occurrences        int64 `json:"occurrences"`
	Memberships        int64 `json:"memberships"`
	DistinctValues     int64 `json:"distinct_values"`
	DuplicateValues    int64 `json:"duplicate_values"`
	MatchedRecords     int64 `json:"matched_records"`
	MatchedMemberships int64 `json:"matched_memberships"`
	MaxMultiplicity    int64 `json:"max_multiplicity"`
}

type PairMeasurement struct {
	Method                string            `json:"method"`
	Left                  Population        `json:"left"`
	Right                 Population        `json:"right"`
	MatchedDistinctValues int64             `json:"matched_distinct_values"`
	JoinPairs             string            `json:"join_pairs"`
	MaxKeyJoinPairs       string            `json:"max_key_join_pairs"`
	MaxMatchesPerLeft     int64             `json:"max_matches_per_left"`
	MaxMatchesPerRight    int64             `json:"max_matches_per_right"`
	KnownNoise            *NoiseMeasurement `json:"known_noise,omitempty"`
	LeftSource            Coverage          `json:"left_source"`
	RightSource           Coverage          `json:"right_source"`
}

// NoiseMeasurement counts a fixed, versioned placeholder vocabulary without
// retaining or returning raw values. Implementations may compare tenant-keyed
// equality digests as long as both coverages bind the same digest key.
type NoiseMeasurement struct {
	Version          string `json:"version"`
	DistinctValues   int64  `json:"distinct_values"`
	LeftMemberships  int64  `json:"left_memberships"`
	RightMemberships int64  `json:"right_memberships"`
	JoinPairs        string `json:"join_pairs"`
}

// Reader is the backend-neutral read boundary implemented first by the oracle and
// later by the selected Parquet layout. It returns no raw record payload or SQL.
type Reader interface {
	Coverage(context.Context, Scope) (Coverage, error)
	Statistics(context.Context, FieldRef) (FieldStatistics, error)
	Probe(context.Context, ProbeRequest) (ProbeResult, error)
	Measure(context.Context, PairRequest) (PairMeasurement, error)
}

// CompoundMeasurer is optional so an occurrence-only or older backend can
// continue serving direct pairs. Implementations return the same population
// evidence as Measure, but distinct values are ordered typed tuples.
type CompoundMeasurer interface {
	MeasureCompound(context.Context, CompoundRequest) (PairMeasurement, error)
}

// NominationRequest bounds candidate discovery from one field. MaxValues is the
// deterministic tenant-keyed digest sample size; MaxFieldsPerValue prevents
// common values from expanding quadratically, and MaxCandidates bounds the
// returned ranked set. Nomination is a hint for exact measurement, never join
// authority.
type NominationRequest struct {
	ExpectedSchema    jsonprofile.Source `json:"expected_schema,omitempty"` // Optional constraint, never authority.
	Reference         FieldRef           `json:"reference"`
	MaxValues         int                `json:"max_values"`
	MaxFieldsPerValue int                `json:"max_fields_per_value"`
	MaxCandidates     int                `json:"max_candidates"`
}

type NominationCandidate struct {
	Field                FieldRef `json:"field"`
	SharedDistinctValues int64    `json:"shared_distinct_values"`
	Source               Coverage `json:"source"`
}

type NominationResult struct {
	Method               string                `json:"method"`
	Status               string                `json:"status"` // exact or sampled
	ObservedDistinct     int64                 `json:"observed_distinct"`
	ExaminedDistinct     int64                 `json:"examined_distinct"`
	TruncatedValueGroups int64                 `json:"truncated_value_groups"`
	CandidatesTruncated  bool                  `json:"candidates_truncated"`
	PostingCuts          int                   `json:"posting_cuts"`
	Candidates           []NominationCandidate `json:"candidates"`
	ReferenceSource      Coverage              `json:"reference_source"`
}

// Nominator is deliberately separate from Reader so an occurrence-only backend
// remains usable. Implementations compare tenant-keyed typed digests and return
// field identities only; no raw or canonical value crosses this boundary.
type Nominator interface {
	Nominate(context.Context, NominationRequest) (NominationResult, error)
}

// BatchNominationRequest shares one bounded source scope and one set of limits
// across several fields. Results preserve References order. The batch form lets
// physical implementations pin each posting cut once and apply global fanout
// control before ranking; it does not grant relationship authority.
type BatchNominationRequest struct {
	ExpectedSchema    jsonprofile.Source `json:"expected_schema,omitempty"`
	References        []FieldRef         `json:"references"`
	MaxValues         int                `json:"max_values"`
	MaxFieldsPerValue int                `json:"max_fields_per_value"`
	MaxCandidates     int                `json:"max_candidates"`
}

type BatchNominationResult struct {
	Method            string             `json:"method"`
	Results           []NominationResult `json:"results"`
	OccurrenceCuts    int                `json:"occurrence_cuts"`
	OccurrenceQueries int                `json:"occurrence_queries"`
	PostingCuts       int                `json:"posting_cuts"`
	PostingQueries    int                `json:"posting_queries"`
	PostingTableScans int                `json:"posting_table_scans"`
}

type BatchNominator interface {
	NominateBatch(context.Context, BatchNominationRequest) (BatchNominationResult, error)
}

// RecordMutation is one current-record replacement or deletion presented to a
// physical occurrence writer. Occurrences have already been extracted against a
// schema catalog; writers persist them but do not reinterpret JSON.
type RecordMutation struct {
	RecordID     string       `json:"record_id"`
	Revision     int64        `json:"record_revision"`
	ContentProof string       `json:"content_proof"`
	Deleted      bool         `json:"deleted"`
	Occurrences  []Occurrence `json:"occurrences,omitempty"`
}

// WriteBatch is atomic and contains one collection/source cut. A replacement
// may legitimately contain no indexed scalar (for example an eligibility policy
// can exclude every field); deletion is therefore distinguished explicitly.
type WriteBatch struct {
	Scope   Scope            `json:"scope"`
	Source  SourceCut        `json:"source"`
	Records []RecordMutation `json:"records"`
}

func (b WriteBatch) Valid() bool {
	if !b.Scope.Valid() || !b.Source.Valid() || len(b.Records) < 1 || len(b.Records) > MaxMutationsPerBatch {
		return false
	}
	seen := make(map[string]bool, len(b.Records))
	for _, record := range b.Records {
		if record.RecordID == "" || record.Revision < 1 || record.ContentProof == "" || seen[record.RecordID] || record.Deleted && len(record.Occurrences) != 0 {
			return false
		}
		seen[record.RecordID] = true
		for _, occurrence := range record.Occurrences {
			if !occurrence.Valid() || occurrence.Scope != b.Scope || occurrence.Origin != b.Source ||
				occurrence.RecordID != record.RecordID || occurrence.RecordRevision != record.Revision || occurrence.ContentProof != record.ContentProof {
				return false
			}
		}
	}
	return true
}

// Writer is the backend-neutral mutation boundary. Apply replaces all indexed
// occurrences for each supplied record in one physical table transaction. It
// does not publish a Coverage descriptor; lifecycle orchestration exposes the
// new derived snapshot only after source and queue fences pass.
type Writer interface {
	Apply(context.Context, WriteBatch) error
}

// RebuildWriter adds the collection-scoped reset needed before a full backfill.
// ResetScope creates a new derived snapshot; existing published coverage keeps
// reading its previously pinned snapshot until the rebuild is complete.
type RebuildWriter interface {
	Writer
	ResetScope(context.Context, Scope) error
}
