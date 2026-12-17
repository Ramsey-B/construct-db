// Package jsonprofile builds bounded structural evidence from live JSON records.
// It is independent of storage engines and never rewrites caller documents.
package jsonprofile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const Version = "json-profile-v4"

const CardinalityVersion = "json-profile-v3"

// NumericVersion lacks inspected-value/cardinality provenance. Stored record
// structure remains readable; collection catalogs and private evidence rebuild.
const NumericVersion = "json-profile-v2"

// LegacyVersion has the same structural/duplicate-key guarantees, but no numeric
// spelling evidence. Existing raw rows remain readable; catalogs must rebuild.
const LegacyVersion = "json-profile-v1"

var ErrIncomplete = errors.New("profile evidence incomplete")

// Collection identity is caller-owned and separate from physical table layout.
type Collection struct {
	TenantID     string `json:"tenant_id"`
	CollectionID string `json:"collection_id"`
}

type RecordKey struct {
	Collection
	RecordID string `json:"record_id"`
}

func validID(s string) bool {
	return s != "" && len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func (c Collection) Validate() error {
	if !validID(c.TenantID) || !validID(c.CollectionID) {
		return errors.New("collection identity")
	}
	return nil
}

// Encoding is reversible and component-delimited, not ambiguous concatenation
// or a hash substituted for full record equality. No caller ID is parsed.
func (k RecordKey) Encoding() (string, error) {
	if err := k.Collection.Validate(); err != nil {
		return "", err
	}
	if !validID(k.RecordID) {
		return "", errors.New("record identity")
	}
	b, err := json.Marshal([]string{k.TenantID, k.CollectionID, k.RecordID})
	return string(b), err
}

type Source struct {
	Collection
	// Opaque identities supplied by the owner of a pinned, complete live slice.
	Slice    string `json:"slice"`
	Snapshot string `json:"snapshot"`
}

type Limits struct {
	Fields, PathBytes, Depth, RecordBytes, Tokens, ScalarBytes, SketchEntries int
	MetadataBytes                                                             int
	// Records bounds Observe calls in one profiler. Resumable workers merge
	// bounded pages with checked population counters; it is not their dataset cap.
	Records int64
}

// MaxRecordBytes bounds one buffered JSON document across collection storage
// and profiling. Metadata, inference pages and mutation batches have their
// own budgets.
const MaxRecordBytes = 32 << 20

func DefaultLimits() Limits {
	return Limits{Fields: 256, PathBytes: 2048, Depth: 32, RecordBytes: MaxRecordBytes, Tokens: 100000, ScalarBytes: 1024, SketchEntries: 128, MetadataBytes: 1 << 20, Records: 1000000}
}

func (l Limits) validate() error {
	if l.Fields < 1 || l.Fields > 2048 || l.PathBytes < 1 || l.PathBytes > 4096 || l.Depth < 1 || l.Depth > 64 || l.RecordBytes < 1 || l.RecordBytes > MaxRecordBytes || l.Tokens < 1 || l.Tokens > 1000000 || l.ScalarBytes < 1 || l.ScalarBytes > 4096 || l.SketchEntries < 16 || l.SketchEntries > 4096 || l.Records < 1 || l.Records > 10000000 || l.Fields*l.SketchEntries > 262144 || l.MetadataBytes < 1024 || l.MetadataBytes > 4<<20 {
		return errors.New("profile limits outside hard budget")
	}
	return nil
}

type Field struct {
	ID                    string           `json:"field_id"`
	Path                  string           `json:"path"`
	ArrayAncestors        []string         `json:"array_ancestors,omitempty"`
	Documents             int64            `json:"documents"`
	Occurrences           int64            `json:"occurrences"`
	Types                 map[string]int64 `json:"types"`
	Formats               map[string]int64 `json:"formats,omitempty"`
	NumberKinds           map[string]int64 `json:"number_kinds,omitempty"`
	DistinctEstimate      float64          `json:"distinct_estimate"`
	DistinctApproximate   bool             `json:"distinct_approximate"`
	ValueCoverageComplete bool             `json:"value_coverage_complete"`
	Cardinality           Cardinality      `json:"cardinality"`
	// Populated ONLY by SummaryWithExamples for trusted catalog storage.
	Examples *ValueExamples `json:"examples,omitempty"`
	Domain   *ValueDomain   `json:"value_domain,omitempty"`
}

type Summary struct {
	Version string `json:"version"`
	// Range is explicit partial-field coverage, never a whole collection schema.
	// Range summaries use a different version so existing consumers fail closed.
	Range           *FieldRange `json:"field_range,omitempty"`
	Source          Source      `json:"source"`
	Limits          Limits      `json:"limits"`
	RecordsSeen     int64       `json:"records_seen"`
	RecordsProfiled int64       `json:"records_profiled"`
	Complete        bool        `json:"coverage_complete"`
	Reasons         []string    `json:"incomplete_reasons,omitempty"`
	Fields          []Field     `json:"fields"`
}

type fieldState struct {
	field    Field
	sketch   sketch
	strings  *StringRange // nil is unknown, including legacy checkpoints
	examples exampleState
	domain   domainState
}

// A Profiler is single-worker state for one immutable live slice. Observe is
// not an upsert: callers must supply each live record once. Changed/deleted
// records require a new slice profile, never subtraction from this sketch.
type Profiler struct {
	source         Source
	limits         Limits
	fields         map[string]*fieldState
	seen, profiled int64
	reasons        map[string]bool
	metadataBytes  int
	fieldRange     *FieldRange
}

func New(source Source, limits Limits) (*Profiler, error) {
	if err := source.Collection.Validate(); err != nil {
		return nil, err
	}
	if !validID(source.Slice) || !validID(source.Snapshot) {
		return nil, errors.New("profile source binding")
	}
	if err := limits.validate(); err != nil {
		return nil, err
	}
	return &Profiler{source: source, limits: limits, fields: map[string]*fieldState{}, reasons: map[string]bool{}}, nil
}

// StableFieldID is the shared identity contract for schema fields and derived
// field-value rows. Callers must supply jsonprofile's canonical bracket path.
// The identity depends on tenant and collection, so equal paths in unrelated
// collections do not collide without value evidence.
func StableFieldID(c Collection, path string) string {
	b, _ := json.Marshal([]string{c.TenantID, c.CollectionID, path})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func fieldID(c Collection, path string) string { return StableFieldID(c, path) }

// Observe parses incrementally without allocating a full JSON object tree.
// Per-record state is committed only on successful, unambiguous parsing. Budget
// failure affects evidence, not raw-storage acceptance; the caller decides when
// to stop the job. Oversized scalar values still retain structure/type evidence.
func (p *Profiler) Observe(raw []byte) error {
	if err := p.startRecord(); err != nil {
		return err
	}
	if len(raw) > p.limits.RecordBytes {
		return p.incomplete("record_bytes_budget")
	}
	if !utf8.Valid(raw) {
		return p.incomplete("invalid_utf8")
	}
	if !validSurrogates(raw) {
		return p.incomplete("invalid_unicode_escape")
	}
	// Wide inline records and external readers share the bounded-token walker.
	// The standard decoder remains the fast path for ordinary small records.
	if len(raw) > 8<<20 {
		return p.observeDocument(newJSONStream(context.Background(), bytes.NewReader(raw), p.limits))
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return p.observeDocument(d)
}

// ObserveReader profiles one streamed JSON value. RecordBytes governs the
// buffered entry point. The streamed path bounds lexical state, field evidence,
// nesting and per-record work independently of document byte length.
// A refused profile may stop reading early. Only a successful call certifies
// the stream through EOF.
func (p *Profiler) ObserveReader(ctx context.Context, raw io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.startRecord(); err != nil {
		return err
	}
	input := &profilingInput{Reader: raw}
	err := p.observeDocument(newJSONStream(ctx, input, p.limits))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if input.err != nil {
		return input.err
	}
	return err
}

// Transport and integrity failures are not incomplete schema evidence. In
// particular a reader may report a bad immutable-object digest instead of EOF.
type profilingInput struct {
	io.Reader
	err error
}

func (r *profilingInput) Read(b []byte) (int, error) {
	n, err := r.Reader.Read(b)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

func (p *Profiler) startRecord() error {
	if p.seen >= p.limits.Records {
		p.reasons["record_count_budget"] = true
		return ErrIncomplete
	}
	p.seen++
	return nil
}

func (p *Profiler) incomplete(reason string) error {
	p.reasons[reason] = true
	return fmt.Errorf("%w: %s", ErrIncomplete, reason)
}

func (p *Profiler) observeDocument(d DocumentTokens) error {
	w := walker{decoder: d, limits: p.limits, fields: map[string]*fieldState{}, fieldRange: p.fieldRange}
	if err := w.value("$", nil, 0); err != nil {
		var issue *profileIssue
		if errors.As(err, &issue) {
			if p.fieldRange != nil && (issue.reason == "record_field_budget" || issue.reason == "record_metadata_budget") {
				p.incomplete(issue.reason)
				return rangeOverflow(*p.fieldRange, w.pendingPath, w.fields)
			}
			return p.incomplete(issue.reason)
		}
		return p.incomplete("invalid_json")
	}
	if _, err := d.Token(); err != io.EOF {
		return p.incomplete("invalid_json")
	}
	newFields := 0
	newMetadata := 0
	for path, field := range w.fields {
		if p.fields[path] == nil {
			newFields++
			newMetadata += fieldFootprint(path, field.field.ArrayAncestors)
		}
	}
	if len(p.fields)+newFields > p.limits.Fields {
		if p.fieldRange != nil {
			p.incomplete("collection_field_budget")
			return rangeOverflow(*p.fieldRange, "", p.fields, w.fields)
		}
		return p.incomplete("collection_field_budget")
	}
	if p.metadataBytes+newMetadata > p.limits.MetadataBytes {
		if p.fieldRange != nil {
			p.incomplete("collection_metadata_budget")
			return rangeOverflow(*p.fieldRange, "", p.fields, w.fields)
		}
		return p.incomplete("collection_metadata_budget")
	}
	for path, in := range w.fields {
		out := p.fields[path]
		if out == nil {
			out = &fieldState{field: Field{ID: fieldID(p.source.Collection, path), Path: path, ArrayAncestors: append([]string(nil), in.field.ArrayAncestors...), Types: map[string]int64{}, Formats: map[string]int64{}, ValueCoverageComplete: true}, sketch: newSketch(p.limits.SketchEntries), strings: &StringRange{}}
			p.fields[path] = out
		}
		out.field.Documents++
		out.field.Occurrences += in.field.Occurrences
		out.field.Cardinality.InspectedOccurrences += in.field.Cardinality.InspectedOccurrences
		for kind, n := range in.field.Types {
			out.field.Types[kind] += n
		}
		for format, n := range in.field.Formats {
			out.field.Formats[format] += n
		}
		if out.field.NumberKinds == nil {
			out.field.NumberKinds = map[string]int64{}
		}
		for kind, n := range in.field.NumberKinds {
			out.field.NumberKinds[kind] += n
		}
		out.field.ValueCoverageComplete = out.field.ValueCoverageComplete && in.field.ValueCoverageComplete
		out.sketch.merge(&in.sketch)
		mergeStringRange(&out.strings, in.strings)
		out.examples.merge(in.examples) // bounded per-record counts cannot overflow
		out.domain.merge(in.domain)
	}
	p.profiled++
	p.metadataBytes += newMetadata
	return nil
}

// Summary contains no scalar examples or private hashes. Coverage means the
// supplied stream, not proof that an upstream collection is fully ingested.
func (p *Profiler) header() Summary {
	out := Summary{Version: Version, Source: p.source, Limits: p.limits, RecordsSeen: p.seen, RecordsProfiled: p.profiled, Complete: len(p.reasons) == 0}
	if p.fieldRange != nil {
		r := *p.fieldRange
		out.Version, out.Range = RangeVersion, &r
	}
	for reason := range p.reasons {
		out.Reasons = append(out.Reasons, reason)
	}
	sort.Strings(out.Reasons)
	return out
}

func (p *Profiler) Summary() Summary {
	out := p.header()
	out.Fields = make([]Field, 0, len(p.fields))
	for _, state := range p.fields {
		f := state.field
		f.Types = copyCounts(f.Types)
		f.Formats = copyCounts(f.Formats)
		f.NumberKinds = copyCounts(f.NumberKinds)
		f.ArrayAncestors = append([]string(nil), f.ArrayAncestors...)
		f.DistinctEstimate = state.sketch.estimate()
		// Hash collisions and sketch sampling mean this is discovery evidence,
		// not an exact COUNT(DISTINCT), even for an unsaturated cache.
		f.DistinctApproximate = true
		f.Cardinality = cardinalityEvidence(state)
		out.Fields = append(out.Fields, f)
	}
	sort.Slice(out.Fields, func(i, j int) bool { return out.Fields[i].Path < out.Fields[j].Path })
	return out
}

func copyCounts(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

type StateSize struct {
	Fields         int `json:"fields"`
	RetainedHashes int `json:"retained_hashes"`
	MetadataCharge int `json:"metadata_charge_bytes"`
}

func (p *Profiler) StateSize() StateSize {
	out := StateSize{Fields: len(p.fields), MetadataCharge: p.metadataBytes}
	for _, f := range p.fields {
		out.RetainedHashes += len(f.sketch.values)
	}
	return out
}

type profileIssue struct{ reason string }

func (e *profileIssue) Error() string { return e.reason }
func issue(reason string) error       { return &profileIssue{reason} }

type walker struct {
	decoder       DocumentTokens
	limits        Limits
	tokens        int
	fields        map[string]*fieldState
	metadataBytes int
	fieldRange    *FieldRange
	pendingPath   string
}

// Conservative encoded field-card charge, including repeated array ancestry.
// A field-count limit alone would permit quadratic path/ancestry byte growth.
func fieldFootprint(path string, ancestors []string) int {
	n := len(path)
	for _, a := range ancestors {
		n += len(a)
	}
	// Includes the bounded private example set and its population descriptor.
	return 2048 + 6*n
}

func (w *walker) token() (json.Token, error) {
	w.tokens++
	if w.tokens > w.limits.Tokens {
		return nil, issue("token_budget")
	}
	return w.decoder.Token()
}

func (w *walker) value(path string, ancestors []string, depth int) error {
	if depth > w.limits.Depth {
		return issue("depth_budget")
	}
	if len(path) > w.limits.PathBytes {
		return issue("path_budget")
	}
	token, err := w.token()
	if err != nil {
		return err
	}
	kind := "null"
	switch v := token.(type) {
	case json.Delim:
		if v == '{' {
			kind = "object"
		} else if v == '[' {
			kind = "array"
		} else {
			return errors.New("unexpected delimiter")
		}
	case string:
		kind = "string"
	case json.Number:
		kind = "number"
	case UninspectedScalar:
		kind = "string"
		if v == UninspectedNumber {
			kind = "number"
		}
	case bool:
		kind = "boolean"
	case nil:
	default:
		return errors.New("unexpected token")
	}
	f := w.fields[path]
	selected := w.fieldRange == nil || w.fieldRange.Contains(path)
	if f == nil && selected {
		w.pendingPath = path
		if len(w.fields) >= w.limits.Fields {
			return issue("record_field_budget")
		}
		charge := fieldFootprint(path, ancestors)
		if w.metadataBytes+charge > w.limits.MetadataBytes {
			return issue("record_metadata_budget")
		}
		w.metadataBytes += charge
		f = &fieldState{field: Field{Path: path, ArrayAncestors: append([]string(nil), ancestors...), Types: map[string]int64{}, Formats: map[string]int64{}, ValueCoverageComplete: true}, sketch: newSketch(w.limits.SketchEntries), strings: &StringRange{}}
		w.fields[path] = f
	}
	if f != nil {
		f.field.Occurrences++
		f.field.Types[kind]++
		f.examples.add(token)
		f.domain.add(token)
	}
	switch v := token.(type) {
	case json.Delim:
		if v == '{' {
			keys := map[string]bool{}
			for w.decoder.More() {
				t, err := w.token()
				if err != nil {
					return err
				}
				key, ok := t.(string)
				if !ok {
					if t == UninspectedString {
						return issue("path_budget")
					}
					return errors.New("object key")
				}
				if keys[key] {
					return issue("duplicate_object_keys")
				}
				keys[key] = true
				encoded, _ := json.Marshal(key)
				if err = w.value(path+"["+string(encoded)+"]", ancestors, depth+1); err != nil {
					return err
				}
			}
		} else {
			next := append(append([]string(nil), ancestors...), path)
			for w.decoder.More() {
				if err = w.value(path+"[]", next, depth+1); err != nil {
					return err
				}
			}
		}
		end, err := w.token()
		if err != nil {
			return err
		}
		if (v == '{' && end != json.Delim('}')) || (v == '[' && end != json.Delim(']')) {
			return errors.New("mismatched delimiter")
		}
	case string:
		if f == nil {
			break
		}
		if len(v) > StringRangeBytes {
			f.strings = nil
		} else {
			mergeStringRange(&f.strings, &StringRange{Strings: 1, Lower: v, Upper: v})
		}
		if len(v) > w.limits.ScalarBytes {
			f.field.ValueCoverageComplete = false
			break
		}
		f.sketch.add(hashScalar("string", v))
		f.field.Cardinality.InspectedOccurrences++
		if format := stringFormat(v); format != "" {
			f.field.Formats[format]++
		}
	case json.Number:
		if f == nil {
			break
		}
		if f.field.NumberKinds == nil {
			f.field.NumberKinds = map[string]int64{}
		}
		f.field.NumberKinds[numberKind(string(v), w.limits.ScalarBytes)]++
		if len(v) > w.limits.ScalarBytes {
			f.field.ValueCoverageComplete = false
			break
		}
		f.sketch.add(hashScalar("number", canonicalNumber(string(v))))
		f.field.Cardinality.InspectedOccurrences++
	case UninspectedScalar:
		if f == nil {
			break
		}
		f.field.ValueCoverageComplete = false
		f.domain.unknown, f.domain.values = true, nil
		if v == UninspectedString {
			f.strings = nil
		} else {
			if f.field.NumberKinds == nil {
				f.field.NumberKinds = map[string]int64{}
			}
			f.field.NumberKinds["uninspected"]++
		}
	case bool:
		if f == nil {
			break
		}
		f.sketch.add(hashScalar("boolean", strconv.FormatBool(v)))
		f.field.Cardinality.InspectedOccurrences++
	}
	return nil
}

// JSON number grammar was checked by Decoder. Normalize decimal identity with
// a compact mantissa/exponent; never expand 1e100000000 into a giant integer.
func canonicalNumber(s string) string {
	negative := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	exponent := new(big.Int)
	if at := strings.IndexAny(s, "eE"); at >= 0 {
		exponent.SetString(strings.TrimPrefix(s[at+1:], "+"), 10)
		s = s[:at]
	}
	if at := strings.IndexByte(s, '.'); at >= 0 {
		exponent.Sub(exponent, big.NewInt(int64(len(s)-at-1)))
		s = s[:at] + s[at+1:]
	}
	s = strings.TrimLeft(s, "0")
	if s == "" {
		return "0"
	}
	trimmed := strings.TrimRight(s, "0")
	exponent.Add(exponent, big.NewInt(int64(len(s)-len(trimmed))))
	if negative {
		trimmed = "-" + trimmed
	}
	return trimmed + "e" + exponent.String()
}

func stringFormat(s string) string {
	if len(s) == 36 && s[8] == '-' && s[13] == '-' && s[18] == '-' && s[23] == '-' {
		hexDigits := strings.ReplaceAll(s, "-", "")
		if len(hexDigits) == 32 {
			if _, err := hex.DecodeString(hexDigits); err == nil {
				return "uuid-shaped"
			}
		}
	}
	if len(s) == 10 {
		if _, err := time.Parse("2006-01-02", s); err == nil {
			return "iso-date"
		}
	}
	if len(s) >= 20 {
		if _, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return "rfc3339-date-time"
		}
	}
	return ""
}

// encoding/json replaces unpaired UTF-16 surrogates with U+FFFD. Refuse that
// lossy interpretation for profiling while leaving raw ingestion independent.
func validSurrogates(raw []byte) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if i >= len(raw) {
			return true
		}
		if raw[i] != 'u' {
			continue
		}
		if i+4 >= len(raw) {
			return true
		}
		n, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if err != nil {
			return true
		}
		i += 4
		if n >= 0xdc00 && n <= 0xdfff {
			return false
		}
		if n >= 0xd800 && n <= 0xdbff {
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}
