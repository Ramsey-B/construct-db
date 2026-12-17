package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

type countSummaryOracleValue struct {
	records     map[string]bool
	occurrences int64
	knownNoise  bool
}

type countSummaryOracleField struct {
	ref          fieldvalue.FieldRef
	source       fieldvalue.Coverage
	records      map[string]bool
	recordValues map[string]map[string]bool
	values       map[string]*countSummaryOracleValue
}

func countSummaryOracleKey(collection, fieldID, kind string) string {
	return collection + "\x00" + fieldID + "\x00" + kind
}

func countSummaryGeneratedDigest(kind, value string) string {
	digest := sha256.Sum256([]byte(kind + "\x00" + value))
	return hex.EncodeToString(digest[:])
}

// countSummaryGeneratedCorpus intentionally emits sparse fields, scalar and
// nested repeated fields, compressed duplicate occurrences, skew, fixed string
// noise and a changed second source generation. It does not call the summary
// implementation or use SQL to derive its oracle.
func countSummaryGeneratedCorpus(t *testing.T, generation int) ([]fieldvalue.CountSummarySource,
	map[string][]fieldvalue.Occurrence, map[string]*countSummaryOracleField) {
	t.Helper()
	collections := []string{"devices", "principals", "packages", "groups", "accounts", "resources"}
	types := []struct {
		name     string
		kind     string
		repeated bool
		sparse   bool
	}{
		{"entity_ref", fieldvalue.TypeString, false, false},
		{"labels", fieldvalue.TypeString, true, false},
		{"lifecycle", fieldvalue.TypeString, false, false},
		{"numeric_ref", fieldvalue.TypeInteger, false, false},
		{"wide_ref", fieldvalue.TypeWideInteger, false, true},
		{"ratio", fieldvalue.TypeDecimal, false, true},
		{"switches", fieldvalue.TypeBoolean, true, false},
		{"explicit_null", fieldvalue.TypeNull, false, true},
	}
	records := 96 + generation*11
	sources := make([]fieldvalue.CountSummarySource, 0, len(collections))
	byCollection := make(map[string][]fieldvalue.Occurrence, len(collections))
	oracle := make(map[string]*countSummaryOracleField, len(collections)*len(types))
	for collectionIndex, collection := range collections {
		coverage := fieldvalue.Coverage{
			Scope: fieldvalue.Scope{Tenant: "oracle-tenant", Namespace: "generated", Collection: collection},
			Source: fieldvalue.SourceCut{TableUUID: "raw-" + collection,
				Snapshot: fmt.Sprintf("%d", 100+generation)}, Status: "complete",
			ExpectedRecords: int64(records), IndexedRecords: int64(records), Extraction: fieldvalue.ExtractionVersion,
			Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "oracle-digest-key",
		}
		sources = append(sources, fieldvalue.CountSummarySource{Coverage: coverage,
			Occurrences: fieldvalue.SourceCut{TableUUID: "occurrences-" + collection,
				Snapshot: fmt.Sprintf("%d", 200+generation)}})
		for recordIndex := 0; recordIndex < records; recordIndex++ {
			recordID := fmt.Sprintf("%s-%04d", collection, recordIndex)
			for fieldIndex, spec := range types {
				if spec.sparse && (recordIndex+fieldIndex+collectionIndex+generation)%4 != 0 ||
					generation > 0 && (recordIndex+fieldIndex+collectionIndex)%37 == 0 {
					continue
				}
				fieldID := fmt.Sprintf("f%02d_%s_%s", fieldIndex, collection, spec.name)
				count := 1
				if spec.repeated {
					count = 1 + (recordIndex+collectionIndex+generation)%5
				}
				for position := 0; position < count; position++ {
					value := ""
					switch spec.name {
					case "entity_ref":
						value = fmt.Sprintf("entity-%03d", (recordIndex+generation*(recordIndex%13))%131)
					case "labels":
						// Collection-specific domain widths create high-overlap but
						// incomplete repeated domains. Compact counts must decline
						// these pairs until the targeted parent lookup exists.
						domain := 31 + collectionIndex*5
						value = fmt.Sprintf("label-%02d", (recordIndex*3+position+generation)%domain)
					case "lifecycle":
						states := []string{"active", "disabled", "pending", "unknown"}
						value = states[(recordIndex+collectionIndex+generation)%len(states)]
					case "numeric_ref":
						value = fmt.Sprintf("%d", (recordIndex*7+collectionIndex+generation)%67)
					case "wide_ref":
						value = fmt.Sprintf("92233720368548%05d", (recordIndex+collectionIndex+generation)%10000)
					case "ratio":
						value = fmt.Sprintf("%d.%03d", (recordIndex+generation)%17, (recordIndex*19+collectionIndex)%1000)
					case "switches":
						value = []string{"false", "true"}[(recordIndex+position+generation)%2]
					case "explicit_null":
						value = "null"
					}
					digest := countSummaryGeneratedDigest(spec.kind, value)
					knownNoise := spec.kind == fieldvalue.TypeString && value == "unknown"
					occurrence := fieldvalue.Occurrence{Scope: coverage.Scope, FieldID: fieldID, RecordID: recordID,
						RecordRevision: int64(generation + 1), ContentProof: fmt.Sprintf("proof-%d-%s", generation, recordID),
						Origin: coverage.Source, Type: spec.kind, ValueDigest: digest, DigestKeyID: coverage.DigestKeyID,
						KnownNoise: knownNoise, Count: int64(1 + (recordIndex+position+fieldIndex)%3),
						Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion}
					if spec.repeated {
						occurrence.MemberLineage = []fieldvalue.MemberPosition{{ArrayFieldID: fieldID + "_outer",
							Ordinal: uint32(position / 2)}, {ArrayFieldID: fieldID, Ordinal: uint32(position)}}
					}
					byCollection[collection] = append(byCollection[collection], occurrence)
					key := countSummaryOracleKey(collection, fieldID, spec.kind)
					field := oracle[key]
					if field == nil {
						field = &countSummaryOracleField{ref: fieldvalue.FieldRef{Scope: coverage.Scope,
							FieldID: fieldID, Type: spec.kind}, source: coverage, records: map[string]bool{},
							recordValues: map[string]map[string]bool{}, values: map[string]*countSummaryOracleValue{}}
						oracle[key] = field
					}
					field.records[recordID] = true
					if field.recordValues[recordID] == nil {
						field.recordValues[recordID] = map[string]bool{}
					}
					field.recordValues[recordID][digest] = true
					entry := field.values[digest]
					if entry == nil {
						entry = &countSummaryOracleValue{records: map[string]bool{}, knownNoise: knownNoise}
						field.values[digest] = entry
					}
					if entry.knownNoise != knownNoise {
						t.Fatalf("generator assigned inconsistent noise to %s", digest)
					}
					entry.records[recordID] = true
					entry.occurrences += occurrence.Count
					// A second physical row for the same record/value verifies that
					// membership remains parent-distinct while occurrences are summed.
					if position == 0 && (recordIndex+fieldIndex+generation)%43 == 0 {
						duplicate := occurrence
						duplicate.Count = 2
						byCollection[collection] = append(byCollection[collection], duplicate)
						entry.occurrences += duplicate.Count
					}
				}
			}
		}
	}
	return sources, byCollection, oracle
}

func countSummaryOracleSummary(field *countSummaryOracleField) fieldvalue.CountSummary {
	summary := fieldvalue.CountSummary{Version: fieldvalue.CountSummaryVersion, Field: field.ref, Source: field.source,
		KeyedRecords: int64(len(field.records)), DistinctValues: int64(len(field.values))}
	for digest, value := range field.values {
		memberships := int64(len(value.records))
		summary.Values = append(summary.Values, fieldvalue.CountSummaryValue{ValueDigest: digest,
			Memberships: memberships, Occurrences: value.occurrences, KnownNoise: value.knownNoise})
		summary.Memberships += memberships
		summary.Occurrences += value.occurrences
		if memberships > 1 {
			summary.DuplicateValues++
		}
		if memberships > summary.MaxMultiplicity {
			summary.MaxMultiplicity = memberships
		}
	}
	for _, values := range field.recordValues {
		if int64(len(values)) > summary.MaxValuesPerRecord {
			summary.MaxValuesPerRecord = int64(len(values))
		}
	}
	sort.Slice(summary.Values, func(i, j int) bool { return summary.Values[i].ValueDigest < summary.Values[j].ValueDigest })
	return summary
}

func loadGeneratedCountSummaries(t *testing.T, plan CountSummaryPlan,
	sources []fieldvalue.CountSummarySource) map[string]fieldvalue.CountSummary {
	t.Helper()
	coverages := make(map[string]fieldvalue.Coverage, len(sources))
	for _, source := range sources {
		coverages[source.Coverage.Collection] = source.Coverage
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT collection,field_id,value_type,keyed_records,occurrences,memberships,
distinct_values,duplicate_values,max_multiplicity,max_values_per_record FROM read_parquet(?)
ORDER BY collection,field_id,value_type`, plan.Fields.Path)
	if err != nil {
		t.Fatal(err)
	}
	loaded := map[string]fieldvalue.CountSummary{}
	for rows.Next() {
		var collection, fieldID, kind string
		var summary fieldvalue.CountSummary
		if err = rows.Scan(&collection, &fieldID, &kind, &summary.KeyedRecords, &summary.Occurrences,
			&summary.Memberships, &summary.DistinctValues, &summary.DuplicateValues, &summary.MaxMultiplicity,
			&summary.MaxValuesPerRecord); err != nil {
			t.Fatal(err)
		}
		summary.Version, summary.Source = fieldvalue.CountSummaryVersion, coverages[collection]
		summary.Field = fieldvalue.FieldRef{Scope: summary.Source.Scope, FieldID: fieldID, Type: kind}
		loaded[countSummaryOracleKey(collection, fieldID, kind)] = summary
	}
	if err = rows.Close(); err != nil {
		t.Fatal(err)
	}
	rows, err = db.Query(`SELECT collection,field_id,value_type,value_digest,memberships,occurrences,known_noise
FROM read_parquet(?) ORDER BY collection,field_id,value_type,value_digest`, plan.Values.Path)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var collection, fieldID, kind string
		var value fieldvalue.CountSummaryValue
		if err = rows.Scan(&collection, &fieldID, &kind, &value.ValueDigest, &value.Memberships,
			&value.Occurrences, &value.KnownNoise); err != nil {
			t.Fatal(err)
		}
		key := countSummaryOracleKey(collection, fieldID, kind)
		summary, ok := loaded[key]
		if !ok {
			t.Fatalf("value without field row: %s", key)
		}
		summary.Values = append(summary.Values, value)
		loaded[key] = summary
	}
	if err = rows.Close(); err != nil {
		t.Fatal(err)
	}
	return loaded
}

func countSummaryOracleMeasurement(left, right *countSummaryOracleField) fieldvalue.PairMeasurement {
	leftSummary, rightSummary := countSummaryOracleSummary(left), countSummaryOracleSummary(right)
	out := fieldvalue.PairMeasurement{Method: "exact_digest_v1", LeftSource: left.source, RightSource: right.source,
		Left: fieldvalue.Population{TotalRecords: left.source.IndexedRecords, KeyedRecords: leftSummary.KeyedRecords,
			Occurrences: leftSummary.Occurrences, Memberships: leftSummary.Memberships,
			DistinctValues: leftSummary.DistinctValues, DuplicateValues: leftSummary.DuplicateValues,
			MaxMultiplicity: leftSummary.MaxMultiplicity},
		Right: fieldvalue.Population{TotalRecords: right.source.IndexedRecords, KeyedRecords: rightSummary.KeyedRecords,
			Occurrences: rightSummary.Occurrences, Memberships: rightSummary.Memberships,
			DistinctValues: rightSummary.DistinctValues, DuplicateValues: rightSummary.DuplicateValues,
			MaxMultiplicity: rightSummary.MaxMultiplicity}, JoinPairs: "0", MaxKeyJoinPairs: "0"}
	if left.ref.Type == fieldvalue.TypeString {
		out.KnownNoise = &fieldvalue.NoiseMeasurement{Version: fieldvalue.NoiseVersion, JoinPairs: "0"}
	}
	joinPairs, largest := new(big.Int), new(big.Int)
	matched := map[string]bool{}
	for digest, leftValue := range left.values {
		rightValue := right.values[digest]
		if rightValue == nil {
			continue
		}
		matched[digest] = true
		leftMemberships, rightMemberships := int64(len(leftValue.records)), int64(len(rightValue.records))
		out.MatchedDistinctValues++
		out.Left.MatchedMemberships += leftMemberships
		out.Right.MatchedMemberships += rightMemberships
		pairs := new(big.Int).Mul(big.NewInt(leftMemberships), big.NewInt(rightMemberships))
		joinPairs.Add(joinPairs, pairs)
		if pairs.Cmp(largest) > 0 {
			largest.Set(pairs)
		}
		if rightMemberships > out.MaxMatchesPerLeft {
			out.MaxMatchesPerLeft = rightMemberships
		}
		if leftMemberships > out.MaxMatchesPerRight {
			out.MaxMatchesPerRight = leftMemberships
		}
		if leftValue.knownNoise {
			out.KnownNoise.DistinctValues++
			out.KnownNoise.LeftMemberships += leftMemberships
			out.KnownNoise.RightMemberships += rightMemberships
			noisePairs, _ := new(big.Int).SetString(out.KnownNoise.JoinPairs, 10)
			out.KnownNoise.JoinPairs = noisePairs.Add(noisePairs, pairs).String()
		}
	}
	for record, values := range left.recordValues {
		for digest := range values {
			if matched[digest] {
				out.Left.MatchedRecords++
				break
			}
		}
		_ = record
	}
	for _, values := range right.recordValues {
		for digest := range values {
			if matched[digest] {
				out.Right.MatchedRecords++
				break
			}
		}
	}
	out.JoinPairs, out.MaxKeyJoinPairs = joinPairs.String(), largest.String()
	return out
}

func countSummaryOracleComplete(summary fieldvalue.CountSummary, matchedMemberships int64) bool {
	return matchedMemberships == 0 || matchedMemberships == summary.Memberships || summary.MaxValuesPerRecord <= 1
}

func TestCountSummaryGeneratedCorpusMatchesIndependentOccurrenceOracle(t *testing.T) {
	ctx := context.Background()
	for generation := 0; generation < 2; generation++ {
		sources, byCollection, oracle := countSummaryGeneratedCorpus(t, generation)
		input := filepath.Join(t.TempDir(), "input")
		if err := os.Mkdir(input, 0o700); err != nil {
			t.Fatal(err)
		}
		for collection, occurrences := range byCollection {
			writeCountSummaryOccurrences(t, filepath.Join(input, collection+".parquet"), occurrences)
		}
		plan, err := BuildCountSummaryPlan(ctx, filepath.Join(input, "*.parquet"), filepath.Join(t.TempDir(), "summary"),
			sources, MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1,
				RowGroupRows: 2048, TempDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		loaded := loadGeneratedCountSummaries(t, plan, sources)
		if len(loaded) != len(oracle) {
			t.Fatalf("generation %d fields got=%d want=%d", generation, len(loaded), len(oracle))
		}
		for key, field := range oracle {
			want, ok := loaded[key]
			if !ok || !want.Complete() {
				t.Fatalf("generation %d missing/incomplete summary %s: %+v", generation, key, want)
			}
			got := countSummaryOracleSummary(field)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("generation %d summary mismatch %s\n got: %+v\nwant: %+v", generation, key, got, want)
			}
		}
		keys := make([]string, 0, len(oracle))
		for key := range oracle {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		eligible, incomplete := 0, 0
		for leftIndex, leftKey := range keys {
			for _, rightKey := range keys[leftIndex+1:] {
				left, right := oracle[leftKey], oracle[rightKey]
				if left.ref.Collection == right.ref.Collection || left.ref.Type != right.ref.Type {
					continue
				}
				got, complete, err := fieldvalue.MeasureCountSummaries(loaded[leftKey], loaded[rightKey])
				if err != nil {
					t.Fatalf("generation %d pair %s / %s: %v", generation, leftKey, rightKey, err)
				}
				want := countSummaryOracleMeasurement(left, right)
				wantComplete := countSummaryOracleComplete(loaded[leftKey], want.Left.MatchedMemberships) &&
					countSummaryOracleComplete(loaded[rightKey], want.Right.MatchedMemberships)
				if complete != wantComplete {
					t.Fatalf("generation %d pair %s / %s completeness got=%t want=%t", generation,
						leftKey, rightKey, complete, wantComplete)
				}
				if !complete {
					incomplete++
					continue
				}
				eligible++
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("generation %d pair mismatch %s / %s\n got: %+v\nwant: %+v", generation,
						leftKey, rightKey, got, want)
				}
			}
		}
		if eligible < 100 || incomplete < 10 {
			t.Fatalf("generation %d insufficient breadth eligible=%d incomplete=%d", generation, eligible, incomplete)
		}
		t.Logf("generation=%d records=%d value_rows=%d fields=%d eligible_pairs=%d partial_repeated=%d",
			generation, sources[0].Coverage.IndexedRecords, plan.Values.Rows, len(loaded), eligible, incomplete)
	}
}
