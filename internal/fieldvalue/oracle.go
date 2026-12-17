package fieldvalue

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"sync"
)

const (
	OperationReplace = "replace"
	OperationDelete  = "delete"
)

type Mutation struct {
	Operation string
	Record
}

type recordKey struct {
	scope Scope
	id    string
}

type storedRecord struct {
	revision    int64
	occurrences []Occurrence
}

type oracleScope struct {
	catalog  Catalog
	source   SourceCut
	expected int64
	complete bool
	reason   []string
}

// Oracle is a deterministic current-state reference implementation of Reader.
// It is deliberately memory-backed and test-sized; it specifies semantics for
// physical implementations rather than serving production data.
type Oracle struct {
	mu        sync.RWMutex
	extractor Extractor
	scopes    map[Scope]*oracleScope
	records   map[recordKey]storedRecord
	heads     map[recordKey]int64
}

func NewOracle(extractor Extractor) (*Oracle, error) {
	if !extractor.valid() {
		return nil, ErrInvalid
	}
	return &Oracle{extractor: extractor, scopes: map[Scope]*oracleScope{}, records: map[recordKey]storedRecord{}, heads: map[recordKey]int64{}}, nil
}

func (o *Oracle) RegisterCatalog(catalog Catalog) error {
	if !catalog.Scope.Valid() || len(catalog.Fields) == 0 {
		return ErrInvalid
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	state := o.scopes[catalog.Scope]
	if state == nil {
		state = &oracleScope{}
		o.scopes[catalog.Scope] = state
	}
	state.catalog = catalog
	state.complete = false
	state.reason = []string{"catalog_or_data_changed"}
	return nil
}

// Apply is atomic: failed extraction or a stale revision leaves the prior record
// and coverage unchanged. A successful mutation makes coverage incomplete until
// Publish binds the resulting population to an authoritative source cut.
func (o *Oracle) Apply(m Mutation) error {
	if !m.Scope.Valid() || m.ID == "" || m.Revision < 1 || !m.Source.Valid() || (m.Operation != OperationReplace && m.Operation != OperationDelete) {
		return ErrInvalid
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	state := o.scopes[m.Scope]
	if state == nil || len(state.catalog.Fields) == 0 {
		return ErrFieldNotFound
	}
	key := recordKey{scope: m.Scope, id: m.ID}
	if m.Revision <= o.heads[key] {
		return ErrStaleMutation
	}
	var occurrences []Occurrence
	if m.Operation == OperationReplace {
		var err error
		occurrences, err = o.extractor.Extract(state.catalog, m.Record)
		if err != nil {
			return err
		}
	}
	o.heads[key] = m.Revision
	if m.Operation == OperationDelete {
		delete(o.records, key)
	} else {
		o.records[key] = storedRecord{revision: m.Revision, occurrences: occurrences}
	}
	state.complete = false
	state.source = m.Source
	state.reason = []string{"unpublished_changes"}
	return nil
}

// Publish advances visibility only when the indexed current-record population
// equals the authoritative expected population. A mismatch remains an explicit
// incomplete cut; it is never interpreted as an empty or exact result.
func (o *Oracle) Publish(scope Scope, source SourceCut, expectedRecords int64) (Coverage, error) {
	if !scope.Valid() || !source.Valid() || expectedRecords < 0 {
		return Coverage{}, ErrInvalid
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	state := o.scopes[scope]
	if state == nil {
		return Coverage{}, ErrFieldNotFound
	}
	indexed := o.recordCountLocked(scope)
	state.source, state.expected = source, expectedRecords
	state.complete = indexed == expectedRecords
	state.reason = nil
	if !state.complete {
		state.reason = []string{"record_count_mismatch"}
	}
	return o.coverageLocked(scope), nil
}

func (o *Oracle) Coverage(_ context.Context, scope Scope) (Coverage, error) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if o.scopes[scope] == nil {
		return Coverage{}, ErrFieldNotFound
	}
	return o.coverageLocked(scope), nil
}

func (o *Oracle) coverageLocked(scope Scope) Coverage {
	state := o.scopes[scope]
	status := "incomplete"
	if state.complete {
		status = "complete"
	}
	return Coverage{Scope: scope, Source: state.source, Status: status, ExpectedRecords: state.expected,
		IndexedRecords: o.recordCountLocked(scope), Extraction: ExtractionVersion, Normalization: NormalizationVersion,
		DigestKeyID: o.extractor.DigestKeyID, IncompleteReasons: append([]string(nil), state.reason...)}
}

func (o *Oracle) recordCountLocked(scope Scope) int64 {
	var count int64
	for key := range o.records {
		if key.scope == scope {
			count++
		}
	}
	return count
}

type valuePopulation struct {
	canonical bool
	values    map[string]map[string]int64 // equality key -> record ID -> occurrence count
	total     int64
	coverage  Coverage
}

func (o *Oracle) populationLocked(field FieldRef) (valuePopulation, error) {
	if !field.Valid() {
		return valuePopulation{}, ErrInvalid
	}
	coverage := o.coverageLocked(field.Scope)
	if !coverage.Complete() {
		return valuePopulation{}, ErrIncompleteCoverage
	}
	out := valuePopulation{canonical: true, values: map[string]map[string]int64{}, total: coverage.IndexedRecords, coverage: coverage}
	found := false
	for key, record := range o.records {
		if key.scope != field.Scope {
			continue
		}
		for _, occurrence := range record.occurrences {
			if occurrence.FieldID != field.FieldID || occurrence.Type != field.Type {
				continue
			}
			found = true
			equality := occurrence.ValueDigest
			if occurrence.Canonical != nil {
				equality = field.Type + "\x00" + *occurrence.Canonical
			} else {
				out.canonical = false
			}
			members := out.values[equality]
			if members == nil {
				members = map[string]int64{}
				out.values[equality] = members
			}
			members[occurrence.RecordID] += occurrence.Count
		}
	}
	if !found {
		// A known field can legitimately have no values of the requested type on
		// a complete cut. Validate identity against the bound catalog before zero.
		state := o.scopes[field.Scope]
		known := false
		for _, spec := range state.catalog.Fields {
			if spec.ID == field.FieldID {
				known = true
				break
			}
		}
		if !known {
			return valuePopulation{}, ErrFieldNotFound
		}
	}
	return out, nil
}

func populationStats(field FieldRef, p valuePopulation, matched map[string]bool) (FieldStatistics, Population) {
	records := map[string]bool{}
	matchedRecords := map[string]bool{}
	var occurrences, memberships, duplicates, matchedMemberships, maxMultiplicity int64
	for value, members := range p.values {
		if int64(len(members)) > maxMultiplicity {
			maxMultiplicity = int64(len(members))
		}
		if len(members) > 1 {
			duplicates++
		}
		for record, count := range members {
			records[record] = true
			occurrences += count
			memberships++
			if matched != nil && matched[value] {
				matchedRecords[record] = true
				matchedMemberships++
			}
		}
	}
	method := "exact_digest_v1"
	if p.canonical {
		method = "exact_value_v1"
	}
	stats := FieldStatistics{Field: field, Method: method, TotalRecords: p.total, KeyedRecords: int64(len(records)), Occurrences: occurrences,
		Memberships: memberships, DistinctValues: int64(len(p.values)), MaxMultiplicity: maxMultiplicity, Source: p.coverage}
	population := Population{TotalRecords: p.total, KeyedRecords: int64(len(records)), Occurrences: occurrences, Memberships: memberships,
		DistinctValues: int64(len(p.values)), DuplicateValues: duplicates, MatchedRecords: int64(len(matchedRecords)),
		MatchedMemberships: matchedMemberships, MaxMultiplicity: maxMultiplicity}
	return stats, population
}

func (o *Oracle) Statistics(_ context.Context, field FieldRef) (FieldStatistics, error) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	p, err := o.populationLocked(field)
	if err != nil {
		return FieldStatistics{}, err
	}
	stats, _ := populationStats(field, p, nil)
	return stats, nil
}

func (o *Oracle) Probe(_ context.Context, request ProbeRequest) (ProbeResult, error) {
	if !request.Reference.Valid() || !request.Target.Valid() || request.Reference.Scope.Tenant != request.Target.Scope.Tenant ||
		request.Reference.Type != request.Target.Type || request.MaxValues < 1 || request.MaxValues > 4096 {
		return ProbeResult{}, ErrInvalid
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	left, err := o.populationLocked(request.Reference)
	if err != nil {
		return ProbeResult{}, err
	}
	right, err := o.populationLocked(request.Target)
	if err != nil {
		return ProbeResult{}, err
	}
	method := "exact_digest_v1"
	if left.canonical && right.canonical {
		method = "exact_value_v1"
	}
	result := ProbeResult{Method: method, Status: "exact", ObservedDistinct: int64(len(left.values)), ReferenceSource: left.coverage, TargetSource: right.coverage}
	if len(left.values) > request.MaxValues {
		result.Status = "domain_limit_exceeded"
		result.ObservedDistinct = int64(request.MaxValues + 1)
		return result, nil
	}
	reference, matched := int64(len(left.values)), int64(0)
	for value := range left.values {
		if right.values[value] != nil {
			matched++
		}
	}
	result.ReferenceDistinct, result.MatchedDistinct = &reference, &matched
	return result, nil
}

func (o *Oracle) Measure(_ context.Context, request PairRequest) (PairMeasurement, error) {
	if !request.Left.Valid() || !request.Right.Valid() || request.Left.Scope.Tenant != request.Right.Scope.Tenant || request.Left.Type != request.Right.Type {
		return PairMeasurement{}, ErrInvalid
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	left, err := o.populationLocked(request.Left)
	if err != nil {
		return PairMeasurement{}, err
	}
	right, err := o.populationLocked(request.Right)
	if err != nil {
		return PairMeasurement{}, err
	}
	matched := map[string]bool{}
	for value := range left.values {
		if right.values[value] != nil {
			matched[value] = true
		}
	}
	_, lp := populationStats(request.Left, left, matched)
	_, rp := populationStats(request.Right, right, matched)
	joinPairs, largest := new(big.Int), new(big.Int)
	var maxLeft, maxRight int64
	noise := &NoiseMeasurement{Version: NoiseVersion, JoinPairs: "0"}
	noisePairs := new(big.Int)
	noiseDigests := map[string]bool{}
	if request.Left.Type == TypeString {
		for _, token := range KnownNoiseTokens() {
			digest, _ := o.extractor.EqualityDigest(request.Left.Tenant, TypeString, token)
			noiseDigests[digest] = true
			noiseDigests[TypeString+"\x00"+token] = true
		}
	}
	for value := range matched {
		leftRecords, rightRecords := int64(len(left.values[value])), int64(len(right.values[value]))
		pairs := new(big.Int).Mul(big.NewInt(leftRecords), big.NewInt(rightRecords))
		joinPairs.Add(joinPairs, pairs)
		if pairs.Cmp(largest) > 0 {
			largest.Set(pairs)
		}
		if rightRecords > maxLeft {
			maxLeft = rightRecords
		}
		if leftRecords > maxRight {
			maxRight = leftRecords
		}
		if noiseDigests[value] {
			noise.DistinctValues++
			noise.LeftMemberships += leftRecords
			noise.RightMemberships += rightRecords
			noisePairs.Add(noisePairs, pairs)
		}
	}
	noise.JoinPairs = noisePairs.String()
	method := "exact_digest_v1"
	if left.canonical && right.canonical {
		method = "exact_value_v1"
	}
	return PairMeasurement{Method: method, Left: lp, Right: rp, MatchedDistinctValues: int64(len(matched)), JoinPairs: joinPairs.String(),
		MaxKeyJoinPairs: largest.String(), MaxMatchesPerLeft: maxLeft, MaxMatchesPerRight: maxRight,
		KnownNoise: noise, LeftSource: left.coverage, RightSource: right.coverage}, nil
}

func validOracleCompound(request CompoundRequest) bool {
	if len(request.Left) < 2 || len(request.Left) > 4 || len(request.Left) != len(request.Right) {
		return false
	}
	leftScope, rightScope := request.Left[0].Scope, request.Right[0].Scope
	if leftScope == rightScope || leftScope.Tenant != rightScope.Tenant || leftScope.Namespace != rightScope.Namespace {
		return false
	}
	leftSeen, rightSeen := map[string]bool{}, map[string]bool{}
	for i := range request.Left {
		left, right := request.Left[i], request.Right[i]
		if !left.Valid() || !right.Valid() || left.Scope != leftScope || right.Scope != rightScope ||
			left.Type != right.Type || leftSeen[left.FieldID] || rightSeen[right.FieldID] {
			return false
		}
		switch left.Type {
		case TypeString, TypeInteger, TypeBoolean:
		default:
			return false
		}
		leftSeen[left.FieldID], rightSeen[right.FieldID] = true, true
	}
	return true
}

func (o *Oracle) compoundPopulationLocked(fields []FieldRef) (valuePopulation, error) {
	components := make([]valuePopulation, len(fields))
	byRecord := make([]map[string][]string, len(fields))
	for i, field := range fields {
		population, err := o.populationLocked(field)
		if err != nil {
			return valuePopulation{}, err
		}
		components[i] = population
		byRecord[i] = map[string][]string{}
		for value, records := range population.values {
			for record := range records {
				byRecord[i][record] = append(byRecord[i][record], value)
			}
		}
		for record := range byRecord[i] {
			sort.Strings(byRecord[i][record])
		}
	}
	out := valuePopulation{values: map[string]map[string]int64{}, total: components[0].total, coverage: components[0].coverage}
	for record := range byRecord[0] {
		complete := true
		for i := 1; i < len(byRecord); i++ {
			if len(byRecord[i][record]) == 0 {
				complete = false
				break
			}
		}
		if !complete {
			continue
		}
		var build func(int, []string)
		build = func(component int, tuple []string) {
			if component == len(byRecord) {
				// Digests are fixed-width lowercase hex, but explicit separators
				// make positional tuple identity unambiguous in the oracle.
				key := ""
				for _, value := range tuple {
					key += fmt.Sprintf("%d:%s;", len(value), value)
				}
				members := out.values[key]
				if members == nil {
					members = map[string]int64{}
					out.values[key] = members
				}
				members[record] = 1
				return
			}
			for _, value := range byRecord[component][record] {
				build(component+1, append(tuple, value))
			}
		}
		build(0, nil)
	}
	return out, nil
}

func (o *Oracle) MeasureCompound(_ context.Context, request CompoundRequest) (PairMeasurement, error) {
	if !validOracleCompound(request) {
		return PairMeasurement{}, ErrInvalid
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	left, err := o.compoundPopulationLocked(request.Left)
	if err != nil {
		return PairMeasurement{}, err
	}
	right, err := o.compoundPopulationLocked(request.Right)
	if err != nil {
		return PairMeasurement{}, err
	}
	matched := map[string]bool{}
	for tuple := range left.values {
		if right.values[tuple] != nil {
			matched[tuple] = true
		}
	}
	_, lp := populationStats(request.Left[0], left, matched)
	_, rp := populationStats(request.Right[0], right, matched)
	joinPairs, largest := new(big.Int), new(big.Int)
	var maxLeft, maxRight int64
	for tuple := range matched {
		leftRecords, rightRecords := int64(len(left.values[tuple])), int64(len(right.values[tuple]))
		pairs := new(big.Int).Mul(big.NewInt(leftRecords), big.NewInt(rightRecords))
		joinPairs.Add(joinPairs, pairs)
		if pairs.Cmp(largest) > 0 {
			largest.Set(pairs)
		}
		if rightRecords > maxLeft {
			maxLeft = rightRecords
		}
		if leftRecords > maxRight {
			maxRight = leftRecords
		}
	}
	out := PairMeasurement{Method: "exact_compound_digest_v1", Left: lp, Right: rp,
		MatchedDistinctValues: int64(len(matched)), JoinPairs: joinPairs.String(), MaxKeyJoinPairs: largest.String(),
		MaxMatchesPerLeft: maxLeft, MaxMatchesPerRight: maxRight, LeftSource: left.coverage, RightSource: right.coverage}
	if err := out.Validate(); err != nil {
		return PairMeasurement{}, err
	}
	return out, nil
}

func (o *Oracle) Occurrences(scope Scope) []Occurrence {
	o.mu.RLock()
	defer o.mu.RUnlock()
	var out []Occurrence
	for key, record := range o.records {
		if key.scope == scope {
			out = append(out, record.occurrences...)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RecordID != out[j].RecordID {
			return out[i].RecordID < out[j].RecordID
		}
		if out[i].FieldID != out[j].FieldID {
			return out[i].FieldID < out[j].FieldID
		}
		return lineageLess(out[i].MemberLineage, out[j].MemberLineage)
	})
	return out
}

var _ Reader = (*Oracle)(nil)
var _ CompoundMeasurer = (*Oracle)(nil)

func (m PairMeasurement) Validate() error {
	if m.Method != "exact_value_v1" && m.Method != "exact_digest_v1" && m.Method != "exact_compound_digest_v1" {
		return ErrInvalid
	}
	if !m.LeftSource.Complete() || !m.RightSource.Complete() || m.MatchedDistinctValues < 0 ||
		m.MaxMatchesPerLeft < 0 || m.MaxMatchesPerRight < 0 ||
		m.MaxMatchesPerLeft > m.Right.KeyedRecords || m.MaxMatchesPerRight > m.Left.KeyedRecords {
		return ErrInvalid
	}
	for _, p := range []Population{m.Left, m.Right} {
		if p.TotalRecords < 0 || p.KeyedRecords < 0 || p.KeyedRecords > p.TotalRecords || p.Occurrences < p.Memberships || p.Memberships < p.KeyedRecords ||
			p.DistinctValues < 0 || p.DistinctValues > p.Memberships || p.DuplicateValues < 0 || p.DuplicateValues > p.DistinctValues ||
			p.MatchedRecords < 0 || p.MatchedRecords > p.KeyedRecords ||
			p.MatchedMemberships < p.MatchedRecords || p.MatchedMemberships > p.Memberships || p.MaxMultiplicity < 0 || p.MaxMultiplicity > p.KeyedRecords {
			return ErrInvalid
		}
	}
	join, ok := new(big.Int).SetString(m.JoinPairs, 10)
	if !ok || join.Sign() < 0 || join.String() != m.JoinPairs {
		return ErrInvalid
	}
	largest, ok := new(big.Int).SetString(m.MaxKeyJoinPairs, 10)
	if !ok || largest.Sign() < 0 || largest.String() != m.MaxKeyJoinPairs || largest.Cmp(join) > 0 {
		return ErrInvalid
	}
	if n := m.KnownNoise; n != nil {
		noisePairs, valid := new(big.Int).SetString(n.JoinPairs, 10)
		if !valid || n.Version != NoiseVersion || n.DistinctValues < 0 || n.DistinctValues > m.MatchedDistinctValues ||
			n.LeftMemberships < n.DistinctValues || n.LeftMemberships > m.Left.MatchedMemberships ||
			n.RightMemberships < n.DistinctValues || n.RightMemberships > m.Right.MatchedMemberships ||
			noisePairs.Sign() < 0 || noisePairs.String() != n.JoinPairs || noisePairs.Cmp(join) > 0 {
			return ErrInvalid
		}
		if n.DistinctValues == 0 && (n.LeftMemberships != 0 || n.RightMemberships != 0 || noisePairs.Sign() != 0) {
			return ErrInvalid
		}
	}
	return nil
}

func (o *Oracle) String() string {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return fmt.Sprintf("fieldvalue oracle: %d scopes, %d current records", len(o.scopes), len(o.records))
}
