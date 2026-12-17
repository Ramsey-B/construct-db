package jsonprofile

// Private, bounded merge state. Hashes are evidence, not anonymized data: only
// Summary may be sent to a model. The storage owner supplies complete live leaf
// streams and atomically selects current children; this package cannot certify
// those storage facts or authorize a query against a newer snapshot.
import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

const EvidenceVersion = "json-profile-kmv-v4"
const MaxEvidenceBytes = 8 << 20
const AggregateFanout = 16

var ErrEvidence = errors.New("invalid or incompatible profile evidence")

// Evidence is immutable outside this package. Partition is a lowercase hex
// routing prefix, not a record ID or collection name. A parent replaces its
// previous state by merging exactly its 16 immediate children, never subtraction.
// Field-range evidence uses the same record-partition tree, but all children must
// describe the identical field range. Disjoint field ranges are staged separately;
// they must not be combined by summing their record populations.
type Evidence struct {
	p         *Profiler
	partition string
	children  []string // ordered content fingerprints, never an unbounded leaf list
}

func validPartition(s string) bool {
	return len(s) <= 64 && strings.Trim(s, "0123456789abcdef") == ""
}

func (p *Profiler) Evidence(partition string) (*Evidence, error) {
	if !validPartition(partition) {
		return nil, ErrEvidence
	}
	// Encode/decode gives the caller an independent, validated immutable copy.
	e := &Evidence{p: p, partition: partition}
	b, err := e.EncodePrivate()
	if err != nil {
		return nil, err
	}
	return DecodeEvidence(b)
}

func (e *Evidence) Summary() Summary     { return e.p.Summary() }
func (e *Evidence) Partition() string    { return e.partition }
func (e *Evidence) StateSize() StateSize { return e.p.StateSize() }

// IsLeaf distinguishes an appendable source stream from a routing-tree union.
func (e *Evidence) IsLeaf() bool { return e != nil && e.p != nil && len(e.children) == 0 }

// ResumeLeaf returns an independent mutable checkpoint of a leaf profiler.
// The storage owner must resume the same immutable source after its last
// committed cursor, supplying each remaining live record exactly once.
// Aggregated children are not an appendable leaf stream.
func (e *Evidence) ResumeLeaf() (*Profiler, error) {
	if !e.IsLeaf() {
		return nil, ErrEvidence
	}
	b, err := e.EncodePrivate()
	if err != nil {
		return nil, err
	}
	copy, err := DecodeEvidence(b)
	if err != nil {
		return nil, err
	}
	return copy.p, nil
}

// Deliberately refuse implicit JSON serialization. Use EncodePrivate for trusted
// persistence or Summary for public/model-facing output.
func (e *Evidence) MarshalJSON() ([]byte, error) {
	return nil, errors.New("private profile evidence: serialize Summary instead")
}

type evidenceField struct {
	Field    Field          `json:"field"`
	Hashes   []string       `json:"hashes"` // fixed-width hex preserves all 64 bits
	Sampled  bool           `json:"sampled"`
	Strings  *StringRange   `json:"string_range,omitempty"`
	Examples *ValueExamples `json:"examples"`
	Domain   *ValueDomain   `json:"value_domain,omitempty"`
}
type evidenceWire struct {
	Version   string          `json:"version"`
	Partition string          `json:"partition"`
	Summary   Summary         `json:"summary"`
	Fields    []evidenceField `json:"merge_fields"`
	Children  []string        `json:"children,omitempty"`
}
type evidenceEnvelope struct {
	Payload json.RawMessage `json:"payload"`
	SHA256  string          `json:"sha256"`
}

func (e *Evidence) EncodePrivate() ([]byte, error) {
	if e == nil || e.p == nil {
		return nil, ErrEvidence
	}
	w := evidenceWire{Version: EvidenceVersion, Partition: e.partition, Summary: e.Summary(), Children: e.children}
	for _, f := range w.Summary.Fields {
		s := e.p.fields[f.Path].sketch
		entry := evidenceField{Field: f, Sampled: s.sampled, Hashes: []string{}, Strings: e.p.fields[f.Path].strings}
		entry.Examples = e.p.fields[f.Path].examples.summary(f)
		entry.Domain = e.p.fields[f.Path].domain.summary(f)
		for _, h := range s.values {
			entry.Hashes = append(entry.Hashes, fmt.Sprintf("%016x", h))
		}
		sort.Strings(entry.Hashes)
		w.Fields = append(w.Fields, entry)
	}
	b, err := json.Marshal(w)
	if err != nil {
		return nil, err
	}
	h := sha256.Sum256(b)
	out, err := json.Marshal(evidenceEnvelope{Payload: b, SHA256: hex.EncodeToString(h[:])})
	if err == nil && len(out) > MaxEvidenceBytes {
		return nil, fmt.Errorf("%w: encoded byte budget", ErrEvidence)
	}
	return out, err
}

// DecodeEvidence accepts only this version's canonical encoding. It rejects
// oversized input before decoding, duplicate/unknown keys, corruption, malformed
// counts/sketches, changed algorithms and incompatible path/array metadata.
// The checksum detects corruption, not malicious authorized database writers.
func DecodeEvidence(data []byte) (*Evidence, error) {
	if len(data) == 0 || len(data) > MaxEvidenceBytes {
		return nil, ErrEvidence
	}
	var env evidenceEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, ErrEvidence
	}
	h := sha256.Sum256(env.Payload)
	if env.SHA256 != hex.EncodeToString(h[:]) {
		return nil, ErrEvidence
	}
	canonical, _ := json.Marshal(env)
	if !bytes.Equal(data, canonical) {
		return nil, ErrEvidence
	}
	var w evidenceWire
	if err := json.Unmarshal(env.Payload, &w); err != nil {
		return nil, ErrEvidence
	}
	canonical, _ = json.Marshal(w)
	if !bytes.Equal(env.Payload, canonical) || w.Version != EvidenceVersion || !validPartition(w.Partition) {
		return nil, ErrEvidence
	}
	s := w.Summary
	var p *Profiler
	var err error
	if s.Range != nil && s.Version == RangeVersion {
		p, err = NewRange(s.Source, s.Limits, *s.Range)
	} else if s.Range == nil && s.Version == Version {
		p, err = New(s.Source, s.Limits)
	} else {
		return nil, ErrEvidence
	}
	if err != nil || s.RecordsSeen < 0 || s.RecordsProfiled < 0 || s.RecordsProfiled > s.RecordsSeen || s.Complete != (len(s.Reasons) == 0) || (s.Complete && s.RecordsSeen != s.RecordsProfiled) {
		return nil, ErrEvidence
	}
	if len(w.Children) != 0 && (len(w.Children) != AggregateFanout || len(w.Partition) == 64) {
		return nil, ErrEvidence
	}
	for _, child := range w.Children {
		if !validFingerprint(child) {
			return nil, ErrEvidence
		}
	}
	if len(s.Reasons) > 32 || len(w.Fields) > s.Limits.Fields || len(w.Fields) != len(s.Fields) {
		return nil, ErrEvidence
	}
	for i, reason := range s.Reasons {
		if len(reason) == 0 || len(reason) > 64 || (i > 0 && reason <= s.Reasons[i-1]) {
			return nil, ErrEvidence
		}
		p.reasons[reason] = true
	}
	p.seen, p.profiled = s.RecordsSeen, s.RecordsProfiled
	for i, entry := range w.Fields {
		f := entry.Field
		if p.fieldRange != nil && !p.fieldRange.Contains(f.Path) {
			return nil, ErrEvidence
		}
		if !reflect.DeepEqual(f, s.Fields[i]) || (i > 0 && f.Path <= s.Fields[i-1].Path) || f.ID != fieldID(s.Source.Collection, f.Path) || f.Documents < 1 || f.Documents > s.RecordsProfiled || f.Occurrences < f.Documents || !f.DistinctApproximate {
			return nil, ErrEvidence
		}
		ancestors, depth, err := pathAncestors(f.Path)
		if err != nil || len(f.Path) > s.Limits.PathBytes || depth > s.Limits.Depth || !equalStrings(ancestors, f.ArrayAncestors) {
			return nil, ErrEvidence
		}
		if len(f.Types) < 1 || len(f.Types) > 7 || len(f.Formats) > 3 {
			return nil, ErrEvidence
		}
		var total, scalar int64
		for kind, count := range f.Types {
			switch kind {
			case "string", "number", "boolean", "null", "object", "array":
			default:
				return nil, ErrEvidence
			}
			if count <= 0 || count > math.MaxInt64-total {
				return nil, ErrEvidence
			}
			total += count
			if kind == "string" || kind == "number" || kind == "boolean" {
				scalar += count
			}
		}
		if total != f.Occurrences {
			return nil, ErrEvidence
		}
		var numbers int64
		for kind, count := range f.NumberKinds {
			switch kind {
			case "int64", "integer_out_of_range", "decimal", "exponent", "uninspected":
			default:
				return nil, ErrEvidence
			}
			if count <= 0 || count > f.Types["number"]-numbers {
				return nil, ErrEvidence
			}
			numbers += count
		}
		if numbers != f.Types["number"] {
			return nil, ErrEvidence
		}
		var formats int64
		for kind, count := range f.Formats {
			switch kind {
			case "uuid-shaped", "iso-date", "rfc3339-date-time":
			default:
				return nil, ErrEvidence
			}
			if count <= 0 || count > f.Types["string"]-formats {
				return nil, ErrEvidence
			}
			formats += count
		}
		inspected := f.Cardinality.InspectedOccurrences
		if inspected < 0 || inspected > scalar || f.ValueCoverageComplete != (inspected == scalar) || len(entry.Hashes) > s.Limits.SketchEntries || int64(len(entry.Hashes)) > inspected || (inspected > 0 && len(entry.Hashes) == 0) || (entry.Sampled && (len(entry.Hashes) != s.Limits.SketchEntries || inspected <= int64(len(entry.Hashes)))) {
			return nil, ErrEvidence
		}
		if entry.Strings != nil && (!entry.Strings.Valid() || entry.Strings.Strings != f.Types["string"]) {
			return nil, ErrEvidence
		}
		state := &fieldState{field: f, sketch: newSketch(s.Limits.SketchEntries), strings: entry.Strings}
		if f.Examples != nil || f.Domain != nil {
			return nil, ErrEvidence
		}
		state.examples, err = decodeExamples(entry.Examples, f)
		if err != nil {
			return nil, err
		}
		state.domain, err = decodeDomain(entry.Domain, f)
		if err != nil {
			return nil, err
		}
		for j, hash := range entry.Hashes {
			v, err := strconv.ParseUint(hash, 16, 64)
			if err != nil || len(hash) != 16 || hash != fmt.Sprintf("%016x", v) || (j > 0 && hash <= entry.Hashes[j-1]) {
				return nil, ErrEvidence
			}
			state.sketch.add(v)
		}
		state.sketch.sampled = entry.Sampled
		if f.DistinctEstimate != state.sketch.estimate() || f.Cardinality != cardinalityEvidence(state) {
			return nil, ErrEvidence
		}
		p.fields[f.Path] = state
		p.metadataBytes += fieldFootprint(f.Path, f.ArrayAncestors)
	}
	if p.metadataBytes > s.Limits.MetadataBytes {
		return nil, ErrEvidence
	}
	if s.RecordsProfiled > 0 && (p.fieldRange == nil || p.fieldRange.Contains("$")) {
		root := p.fields["$"]
		if root == nil || root.field.Documents != s.RecordsProfiled || root.field.Occurrences != s.RecordsProfiled {
			return nil, ErrEvidence
		}
	}
	return &Evidence{p: p, partition: w.Partition, children: append([]string(nil), w.Children...)}, nil
}

func validFingerprint(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == s
}
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Parse our structural JSON path without interpreting dots, wildcard-like keys,
// quotes or brackets inside caller property names as query language.
func pathAncestors(path string) ([]string, int, error) {
	if len(path) == 0 || path[0] != '$' {
		return nil, 0, ErrEvidence
	}
	var ancestors []string
	depth := 0
	for i := 1; i < len(path); depth++ {
		if strings.HasPrefix(path[i:], "[]") {
			ancestors = append(ancestors, path[:i])
			i += 2
			continue
		}
		if !strings.HasPrefix(path[i:], "[\"") {
			return nil, 0, ErrEvidence
		}
		start := i + 1
		j := start + 1
		for ; j < len(path); j++ {
			if path[j] == '\\' {
				j++
				continue
			}
			if path[j] == '"' {
				break
			}
		}
		if j+1 >= len(path) || path[j+1] != ']' {
			return nil, 0, ErrEvidence
		}
		var key string
		if json.Unmarshal([]byte(path[start:j+1]), &key) != nil {
			return nil, 0, ErrEvidence
		}
		encoded, _ := json.Marshal(key)
		if string(encoded) != path[start:j+1] {
			return nil, 0, ErrEvidence
		}
		i = j + 2
	}
	return ancestors, depth, nil
}

// Aggregate rebuilds one parent using exactly 16 disjoint immediate routing
// prefixes, including explicit empty children. Missing/pending children are not
// empty: callers must retain a pending/refused parent instead. All children must
// use identical profiling limits. Counts have checked int64 arithmetic; distinct
// estimates are recomputed from the union of sketches, never added together.
// Source identifies this catalog node/version, not a relabeled table snapshot.
func Aggregate(source Source, partition string, children []*Evidence) (*Evidence, error) {
	if len(children) != AggregateFanout || !validPartition(partition) || len(partition) == 64 {
		return nil, ErrEvidence
	}
	ordered := make([]*Evidence, AggregateFanout)
	for _, child := range children {
		if child == nil || child.p == nil || child.p.source.Collection != source.Collection || len(child.partition) != len(partition)+1 || !strings.HasPrefix(child.partition, partition) {
			return nil, ErrEvidence
		}
		i := strings.IndexByte("0123456789abcdef", child.partition[len(partition)])
		if i < 0 || ordered[i] != nil {
			return nil, ErrEvidence
		}
		ordered[i] = child
	}
	p, err := newMatchingProfiler(source, ordered[0].p)
	if err != nil {
		return nil, err
	}
	out := &Evidence{p: p, partition: partition}
	for _, child := range ordered {
		in := child.p
		if in.limits != p.limits {
			return nil, ErrEvidence
		}
		data, err := child.EncodePrivate()
		if err != nil {
			return nil, err
		}
		h := sha256.Sum256(data)
		out.children = append(out.children, hex.EncodeToString(h[:]))
		if err := mergeProfileState(p, in); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// AppendLeafPage merges one bounded page into an immutable leaf accumulator.
// The storage owner MUST prove the page follows its committed cursor without
// overlap, comes from the same pinned source, and eventually reaches EOF. This
// function certifies neither ordering nor upstream coverage. Records limits
// apply to the supplied page, not the accumulated stream; all field, sketch and
// metadata limits still apply to the union. No input is modified on refusal.
// Range evidence must keep identical bounds; a width overflow supplies a split
// hint instead of allowing a truncated union or increasing a work budget.
func AppendLeafPage(previous, page *Evidence) (*Evidence, error) {
	if !page.IsLeaf() || page.p.seen > page.p.limits.Records {
		return nil, ErrEvidence
	}
	p, err := newMatchingProfiler(page.p.source, page.p)
	if err != nil {
		return nil, err
	}
	if previous != nil {
		if !previous.IsLeaf() || previous.partition != page.partition || previous.p.source != page.p.source || previous.p.limits != page.p.limits {
			return nil, ErrEvidence
		}
		if err = mergeProfileState(p, previous.p); err != nil {
			return nil, err
		}
	}
	if err = mergeProfileState(p, page.p); err != nil {
		return nil, err
	}
	return &Evidence{p: p, partition: page.partition}, nil
}

// MergeLeafSources replaces a leaf from a bounded set of disjoint immutable
// work units. The storage owner must prove their complete live coverage at the
// target snapshot, including applicable deletes. Unit snapshot identifiers must
// be unique; this function does not infer that two different files are disjoint.
// No subtraction, stale-source authorization, or mutation of inputs occurs.
func MergeLeafSources(source Source, partition string, units []*Evidence) (*Evidence, error) {
	if len(units) == 0 || len(units) > AggregateFanout || !validPartition(partition) {
		return nil, ErrEvidence
	}
	if !units[0].IsLeaf() {
		return nil, ErrEvidence
	}
	p, err := newMatchingProfiler(source, units[0].p)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, e := range units {
		if !e.IsLeaf() || e.partition != partition || e.p.source.Collection != source.Collection || e.p.source.Slice != source.Slice || e.p.limits != p.limits || seen[e.p.source.Snapshot] {
			return nil, ErrEvidence
		}
		seen[e.p.source.Snapshot] = true
		if err = mergeProfileState(p, e.p); err != nil {
			return nil, err
		}
	}
	return &Evidence{p: p, partition: partition}, nil
}

// Shared bounded union for routing-tree children and disjoint stream pages.
// The caller owns p and discards it on error; in remains immutable.
func mergeProfileState(p, in *Profiler) error {
	if !sameFieldRange(p.fieldRange, in.fieldRange) {
		return ErrEvidence
	}
	if !addCount(&p.seen, in.seen) || !addCount(&p.profiled, in.profiled) {
		return ErrEvidence
	}
	for reason := range in.reasons {
		p.reasons[reason] = true
	}
	if len(p.reasons) > 32 {
		return ErrEvidence
	}
	// Sort to make any refusal deterministic; never return a truncated union.
	var paths []string
	for path := range in.fields {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		f := in.fields[path]
		state := p.fields[path]
		if state == nil {
			charge := fieldFootprint(path, f.field.ArrayAncestors)
			if len(p.fields) >= p.limits.Fields || charge > p.limits.MetadataBytes-p.metadataBytes {
				if p.fieldRange != nil {
					return rangeOverflow(*p.fieldRange, "", p.fields, in.fields)
				}
				return fmt.Errorf("%w: aggregate field/metadata budget", ErrIncomplete)
			}
			state = &fieldState{field: Field{ID: f.field.ID, Path: path, ArrayAncestors: append([]string(nil), f.field.ArrayAncestors...), Types: map[string]int64{}, Formats: map[string]int64{}, ValueCoverageComplete: true}, sketch: newSketch(p.limits.SketchEntries), strings: &StringRange{}}
			p.fields[path] = state
			p.metadataBytes += charge
		}
		if !addCount(&state.field.Documents, f.field.Documents) || !addCount(&state.field.Occurrences, f.field.Occurrences) || !addCount(&state.field.Cardinality.InspectedOccurrences, f.field.Cardinality.InspectedOccurrences) {
			return ErrEvidence
		}
		for k, v := range f.field.Types {
			count := state.field.Types[k]
			if !addCount(&count, v) {
				return ErrEvidence
			}
			state.field.Types[k] = count
		}
		for k, v := range f.field.Formats {
			count := state.field.Formats[k]
			if !addCount(&count, v) {
				return ErrEvidence
			}
			state.field.Formats[k] = count
		}
		if state.field.NumberKinds == nil {
			state.field.NumberKinds = map[string]int64{}
		}
		for k, v := range f.field.NumberKinds {
			count := state.field.NumberKinds[k]
			if !addCount(&count, v) {
				return ErrEvidence
			}
			state.field.NumberKinds[k] = count
		}
		state.field.ValueCoverageComplete = state.field.ValueCoverageComplete && f.field.ValueCoverageComplete
		state.sketch.merge(&f.sketch)
		mergeStringRange(&state.strings, f.strings)
		if !state.examples.merge(f.examples) {
			return ErrEvidence
		}
		state.domain.merge(f.domain)
	}
	return nil
}

func addCount(dst *int64, n int64) bool {
	if n < 0 || n > math.MaxInt64-*dst {
		return false
	}
	*dst += n
	return true
}
