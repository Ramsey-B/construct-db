package fieldvalue

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"sort"
)

// CountSummaryVersion identifies the exact measurement-serving summary. It is
// deliberately separate from MembershipProjectionVersion: membership rows find
// candidate fields, while count summaries answer the numeric portion of exact
// relationship validation without rescanning record-level occurrences.
const CountSummaryVersion = "field-value-count-summary-v1"

// CountSummarySource binds one collection summary to the complete logical
// coverage and exact occurrence snapshot from which its counts were reduced.
// Posting cuts are intentionally insufficient because they omit known noise.
type CountSummarySource struct {
	Coverage    Coverage  `json:"coverage"`
	Occurrences SourceCut `json:"occurrences"`
	// Producer revision changes on extraction, never on equivalent physical rebases.
	ContentRevision string `json:"content_revision,omitempty"`
}

// CountSummarySourceSet is a reference to sealed, immutable control metadata.
// It is not proof by itself: the admission store must resolve and verify it.
type CountSummarySourceSet struct {
	Version int    `json:"version"`
	ID      string `json:"id"`
	Count   int64  `json:"count"`
	Root    string `json:"root"`
}

const CountSummaryScopeSourceSetVersion = 3

func (s CountSummarySourceSet) Valid() bool {
	id, e1 := hex.DecodeString(s.ID)
	root, e2 := hex.DecodeString(s.Root)
	return (s.Version == 2 || s.Version == CountSummaryScopeSourceSetVersion) && s.Count > 0 && e1 == nil && e2 == nil && len(id) == 32 && len(root) == 32
}

// Version 3 retains the scope-hash order of the paged admission contract. It
// must never be interpreted as v2's collection-name-ordered root.
func CountSummaryScopeSourceSeed() string {
	h := sha256.Sum256([]byte("trino-summary-sources-scope-order-v1"))
	return hex.EncodeToString(h[:])
}

func CountSummarySourceScopeKey(s CountSummarySource) string {
	wire, _ := json.Marshal([]string{s.Coverage.Tenant, s.Coverage.Collection})
	h := sha256.Sum256(wire)
	return hex.EncodeToString(h[:])
}

func CountSummarySourceSeed() string {
	h := sha256.Sum256([]byte("count-summary-source-set-v2"))
	return hex.EncodeToString(h[:])
}

// CountSummarySourceStep binds the next source to an ordered, resumable proof.
// Callers enforce unique ascending collection keys and a common scope/policy.
func CountSummarySourceStep(prior string, source CountSummarySource) (string, error) {
	proof, err := CountSummarySourceProof([]CountSummarySource{source})
	if err != nil {
		return "", err
	}
	h := sha256.Sum256([]byte(prior + "\x00" + proof))
	return hex.EncodeToString(h[:]), nil
}

func (s CountSummarySource) Valid() bool { return s.Coverage.Complete() && s.Occurrences.Valid() }

// CountSummaryProjection is one atomically exposed logical generation backed by
// two Iceberg snapshots. Catalog replacement may commit the physical tables one
// at a time; neither is query authority until this complete source-fenced
// descriptor is published.
type CountSummaryProjection struct {
	Tenant        string                 `json:"tenant"`
	Namespace     string                 `json:"namespace"`
	Generation    string                 `json:"generation"`
	Values        SourceCut              `json:"values"`
	Fields        SourceCut              `json:"fields"`
	Sources       []CountSummarySource   `json:"sources"`
	SourceSet     *CountSummarySourceSet `json:"source_set,omitempty"`
	SourceProof   string                 `json:"source_proof"`
	ValueRows     int64                  `json:"value_rows"`
	FieldRows     int64                  `json:"field_rows"`
	Layout        string                 `json:"layout"`
	Extraction    string                 `json:"extraction_version"`
	Normalization string                 `json:"normalization_version"`
	DigestKeyID   string                 `json:"digest_key_id"`
}

func (p CountSummaryProjection) Complete() bool {
	if p.Tenant == "" || p.Namespace == "" || p.Generation == "" || !p.Values.Valid() || !p.Fields.Valid() ||
		p.ValueRows < 0 || p.FieldRows < 0 || (p.ValueRows == 0) != (p.FieldRows == 0) || p.Layout != CountSummaryVersion ||
		p.Extraction != ExtractionVersion || p.Normalization != NormalizationVersion || p.DigestKeyID == "" {
		return false
	}
	if p.SourceSet != nil {
		return len(p.Sources) == 0 && p.SourceSet.Valid() && p.SourceSet.Root == p.SourceProof
	}
	if len(p.Sources) == 0 {
		return false
	}
	for _, source := range p.Sources {
		coverage := source.Coverage
		if !source.Valid() || coverage.Tenant != p.Tenant || coverage.Namespace != p.Namespace ||
			coverage.Extraction != p.Extraction || coverage.Normalization != p.Normalization ||
			coverage.DigestKeyID != p.DigestKeyID {
			return false
		}
	}
	proof, err := CountSummarySourceProof(p.Sources)
	return err == nil && proof == p.SourceProof
}

func (p CountSummaryProjection) Covers(sources []CountSummarySource) bool {
	if p.SourceSet != nil {
		if !p.Complete() || int64(len(sources)) != p.SourceSet.Count {
			return false
		}
		ordered := append([]CountSummarySource(nil), sources...)
		key := func(s CountSummarySource) string { return s.Coverage.Collection }
		root, last := CountSummarySourceSeed(), ""
		if p.SourceSet.Version == CountSummaryScopeSourceSetVersion {
			key, root = CountSummarySourceScopeKey, CountSummaryScopeSourceSeed()
		}
		sort.Slice(ordered, func(i, j int) bool { return key(ordered[i]) < key(ordered[j]) })
		for _, source := range ordered {
			c := source.Coverage
			if key(source) <= last || c.Tenant != p.Tenant || c.Namespace != p.Namespace || c.DigestKeyID != p.DigestKeyID {
				return false
			}
			var err error
			root, err = CountSummarySourceStep(root, source)
			if err != nil {
				return false
			}
			last = key(source)
		}
		return root == p.SourceProof
	}
	if !p.Complete() || len(sources) != len(p.Sources) {
		return false
	}
	proof, err := CountSummarySourceProof(sources)
	return err == nil && proof == p.SourceProof
}

// CountSummarySourceProof is order-independent so restart and publication can
// compare a rebuilt source vector without depending on catalog enumeration order.
func CountSummarySourceProof(sources []CountSummarySource) (string, error) {
	if len(sources) == 0 {
		return "", ErrInvalid
	}
	canonical := append([]CountSummarySource(nil), sources...)
	seen := make(map[Scope]bool, len(canonical))
	first := canonical[0].Coverage
	for _, source := range canonical {
		coverage := source.Coverage
		if !source.Valid() || coverage.Tenant != first.Tenant || coverage.Namespace != first.Namespace ||
			coverage.Extraction != first.Extraction || coverage.Normalization != first.Normalization ||
			coverage.DigestKeyID != first.DigestKeyID || seen[coverage.Scope] {
			return "", ErrInvalid
		}
		seen[coverage.Scope] = true
	}
	sort.Slice(canonical, func(i, j int) bool {
		return countSummarySourceKey(canonical[i]) < countSummarySourceKey(canonical[j])
	})
	hash := sha256.New()
	for _, source := range canonical {
		hash.Write([]byte(countSummarySourceKey(source)))
		hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func countSummarySourceKey(source CountSummarySource) string {
	if source.ContentRevision != "" {
		// Domain separation keeps old snapshot-only descriptors conservative.
		// Physical cuts remain in the descriptor and immutable build/input receipts.
		wire, _ := json.Marshal(struct {
			Coverage               Coverage
			Table, ContentRevision string
		}{source.Coverage, source.Occurrences.TableUUID, source.ContentRevision})
		return "content-v1:" + string(wire)
	}
	coverage := source.Coverage
	wire, _ := json.Marshal(struct {
		Tenant, Namespace, Collection, SourceTable, SourceSnapshot, OccurrenceTable, OccurrenceSnapshot string
		ExpectedRecords, IndexedRecords                                                                 int64
		Extraction, Normalization, DigestKeyID                                                          string
	}{coverage.Tenant, coverage.Namespace, coverage.Collection, coverage.Source.TableUUID, coverage.Source.Snapshot,
		source.Occurrences.TableUUID, source.Occurrences.Snapshot, coverage.ExpectedRecords, coverage.IndexedRecords,
		coverage.Extraction, coverage.Normalization, coverage.DigestKeyID})
	return string(wire)
}

// CountSummaryValue is one exact typed value population in one field. Values
// remain tenant-keyed digests; raw or canonical values are never required.
type CountSummaryValue struct {
	ValueDigest string `json:"value_digest"`
	Memberships int64  `json:"memberships"`
	Occurrences int64  `json:"occurrences"`
	KnownNoise  bool   `json:"known_noise"`
}

// CountSummary contains the exact field totals needed by relationship weights,
// plus one compact row per distinct typed value. MaxValuesPerRecord is the
// completeness proof that permits a partial-domain scalar match to derive
// matched parent records from memberships. A partial repeated field still
// requires the protected record-level membership source.
type CountSummary struct {
	Version            string              `json:"version"`
	Field              FieldRef            `json:"field"`
	Source             Coverage            `json:"source"`
	KeyedRecords       int64               `json:"keyed_records"`
	Occurrences        int64               `json:"occurrences"`
	Memberships        int64               `json:"memberships"`
	DistinctValues     int64               `json:"distinct_values"`
	DuplicateValues    int64               `json:"duplicate_values"`
	MaxMultiplicity    int64               `json:"max_multiplicity"`
	MaxValuesPerRecord int64               `json:"max_values_per_record"`
	Values             []CountSummaryValue `json:"values"`
}

func (s CountSummary) Complete() bool {
	if s.Version != CountSummaryVersion || !s.Field.Valid() || !s.Source.Complete() || s.Source.Scope != s.Field.Scope ||
		s.KeyedRecords < 0 || s.KeyedRecords > s.Source.IndexedRecords || s.Occurrences < s.Memberships ||
		s.Memberships < s.KeyedRecords || s.DistinctValues != int64(len(s.Values)) ||
		s.DuplicateValues < 0 || s.DuplicateValues > s.DistinctValues || s.MaxMultiplicity < 0 ||
		s.MaxMultiplicity > s.KeyedRecords || s.MaxValuesPerRecord < 0 || s.MaxValuesPerRecord > s.DistinctValues {
		return false
	}
	if s.KeyedRecords == 0 {
		return s.Occurrences == 0 && s.Memberships == 0 && s.DistinctValues == 0 &&
			s.DuplicateValues == 0 && s.MaxMultiplicity == 0 && s.MaxValuesPerRecord == 0
	}
	if s.DistinctValues == 0 || s.MaxMultiplicity == 0 || s.MaxValuesPerRecord == 0 {
		return false
	}
	var memberships, occurrences, duplicates, maximum int64
	previous := ""
	for index, value := range s.Values {
		digest, digestErr := hex.DecodeString(value.ValueDigest)
		if digestErr != nil || len(digest) != 32 || value.Memberships < 1 || value.Memberships > s.KeyedRecords ||
			value.Occurrences < value.Memberships || index > 0 && previous >= value.ValueDigest ||
			value.KnownNoise && s.Field.Type != TypeString || !safeAdd(&memberships, value.Memberships) ||
			!safeAdd(&occurrences, value.Occurrences) {
			return false
		}
		if value.Memberships > 1 {
			duplicates++
		}
		if value.Memberships > maximum {
			maximum = value.Memberships
		}
		previous = value.ValueDigest
	}
	return memberships == s.Memberships && occurrences == s.Occurrences &&
		duplicates == s.DuplicateValues && maximum == s.MaxMultiplicity
}

type countSummaryValueState struct {
	records     map[string]bool
	occurrences int64
	knownNoise  bool
}

// BuildCountSummary is the exact in-memory oracle for one field and one complete
// coverage cut. Production builders must produce the same rows with bounded
// external aggregation over protected occurrence data.
func BuildCountSummary(field FieldRef, source Coverage, occurrences []Occurrence) (CountSummary, error) {
	out := CountSummary{Version: CountSummaryVersion, Field: field, Source: source}
	if !field.Valid() || !source.Complete() || source.Scope != field.Scope {
		return CountSummary{}, ErrInvalid
	}
	values := map[string]*countSummaryValueState{}
	recordValues := map[string]map[string]bool{}
	for _, occurrence := range occurrences {
		if !occurrence.Valid() || occurrence.Scope != field.Scope || occurrence.FieldID != field.FieldID ||
			occurrence.Type != field.Type || occurrence.DigestKeyID != source.DigestKeyID || occurrence.Origin != source.Source {
			return CountSummary{}, ErrInvalid
		}
		state := values[occurrence.ValueDigest]
		if state == nil {
			state = &countSummaryValueState{records: map[string]bool{}, knownNoise: occurrence.KnownNoise}
			values[occurrence.ValueDigest] = state
		} else if state.knownNoise != occurrence.KnownNoise {
			return CountSummary{}, ErrInvalid
		}
		state.records[occurrence.RecordID] = true
		if !safeAdd(&state.occurrences, occurrence.Count) || !safeAdd(&out.Occurrences, occurrence.Count) {
			return CountSummary{}, ErrInvalid
		}
		if recordValues[occurrence.RecordID] == nil {
			recordValues[occurrence.RecordID] = map[string]bool{}
		}
		recordValues[occurrence.RecordID][occurrence.ValueDigest] = true
	}
	out.KeyedRecords = int64(len(recordValues))
	out.Values = make([]CountSummaryValue, 0, len(values))
	for digest, state := range values {
		memberships := int64(len(state.records))
		if !safeAdd(&out.Memberships, memberships) {
			return CountSummary{}, ErrInvalid
		}
		if memberships > 1 {
			out.DuplicateValues++
		}
		if memberships > out.MaxMultiplicity {
			out.MaxMultiplicity = memberships
		}
		out.Values = append(out.Values, CountSummaryValue{ValueDigest: digest, Memberships: memberships,
			Occurrences: state.occurrences, KnownNoise: state.knownNoise})
	}
	for _, record := range recordValues {
		if int64(len(record)) > out.MaxValuesPerRecord {
			out.MaxValuesPerRecord = int64(len(record))
		}
	}
	sort.Slice(out.Values, func(i, j int) bool { return out.Values[i].ValueDigest < out.Values[j].ValueDigest })
	out.DistinctValues = int64(len(out.Values))
	if !out.Complete() {
		return CountSummary{}, ErrInvalid
	}
	return out, nil
}

// MeasureCountSummaries returns an exact relationship measurement when compact
// counts are sufficient. complete=false is not an error: it means a partial
// repeated-domain match needs a targeted parent-membership query before the
// ordinary PairMeasurement contract can be satisfied.
func MeasureCountSummaries(left, right CountSummary) (measurement PairMeasurement, complete bool, err error) {
	if !left.Complete() || !right.Complete() || left.Field.Tenant != right.Field.Tenant ||
		left.Field.Type != right.Field.Type || left.Source.DigestKeyID != right.Source.DigestKeyID {
		return PairMeasurement{}, false, ErrInvalid
	}
	measurement = PairMeasurement{Method: "exact_digest_v1", LeftSource: left.Source, RightSource: right.Source,
		Left: summaryPopulation(left), Right: summaryPopulation(right), JoinPairs: "0", MaxKeyJoinPairs: "0"}
	if left.Field.Type == TypeString {
		measurement.KnownNoise = &NoiseMeasurement{Version: NoiseVersion, JoinPairs: "0"}
	}
	joinPairs, largest := new(big.Int), new(big.Int)
	leftIndex, rightIndex := 0, 0
	for leftIndex < len(left.Values) && rightIndex < len(right.Values) {
		lv, rv := left.Values[leftIndex], right.Values[rightIndex]
		switch {
		case lv.ValueDigest < rv.ValueDigest:
			leftIndex++
		case lv.ValueDigest > rv.ValueDigest:
			rightIndex++
		default:
			if lv.KnownNoise != rv.KnownNoise {
				return PairMeasurement{}, false, ErrInvalid
			}
			measurement.MatchedDistinctValues++
			if !safeAdd(&measurement.Left.MatchedMemberships, lv.Memberships) ||
				!safeAdd(&measurement.Right.MatchedMemberships, rv.Memberships) {
				return PairMeasurement{}, false, ErrInvalid
			}
			pairs := new(big.Int).Mul(big.NewInt(lv.Memberships), big.NewInt(rv.Memberships))
			joinPairs.Add(joinPairs, pairs)
			if pairs.Cmp(largest) > 0 {
				largest.Set(pairs)
			}
			if rv.Memberships > measurement.MaxMatchesPerLeft {
				measurement.MaxMatchesPerLeft = rv.Memberships
			}
			if lv.Memberships > measurement.MaxMatchesPerRight {
				measurement.MaxMatchesPerRight = lv.Memberships
			}
			if lv.KnownNoise {
				noise := measurement.KnownNoise
				noise.DistinctValues++
				if !safeAdd(&noise.LeftMemberships, lv.Memberships) || !safeAdd(&noise.RightMemberships, rv.Memberships) {
					return PairMeasurement{}, false, ErrInvalid
				}
				noisePairs, _ := new(big.Int).SetString(noise.JoinPairs, 10)
				noisePairs.Add(noisePairs, pairs)
				noise.JoinPairs = noisePairs.String()
			}
			leftIndex++
			rightIndex++
		}
	}
	measurement.JoinPairs, measurement.MaxKeyJoinPairs = joinPairs.String(), largest.String()
	leftExact := assignMatchedRecords(&measurement.Left, left)
	rightExact := assignMatchedRecords(&measurement.Right, right)
	if !leftExact || !rightExact {
		return measurement, false, nil
	}
	if err = measurement.Validate(); err != nil {
		return PairMeasurement{}, false, err
	}
	return measurement, true, nil
}

func summaryPopulation(summary CountSummary) Population {
	return Population{TotalRecords: summary.Source.IndexedRecords, KeyedRecords: summary.KeyedRecords,
		Occurrences: summary.Occurrences, Memberships: summary.Memberships, DistinctValues: summary.DistinctValues,
		DuplicateValues: summary.DuplicateValues, MaxMultiplicity: summary.MaxMultiplicity}
}

func assignMatchedRecords(population *Population, summary CountSummary) bool {
	if population.MatchedMemberships == 0 {
		return true
	}
	if population.MatchedMemberships == population.Memberships {
		population.MatchedRecords = population.KeyedRecords
		return true
	}
	if summary.MaxValuesPerRecord <= 1 {
		population.MatchedRecords = population.MatchedMemberships
		return true
	}
	return false
}

func safeAdd(target *int64, value int64) bool {
	if value < 0 || *target > int64(^uint64(0)>>1)-value {
		return false
	}
	*target += value
	return true
}
