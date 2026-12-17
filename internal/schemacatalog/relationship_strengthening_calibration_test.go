package schemacatalog

import (
	"encoding/json"
	"os"
	"strconv"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type strengtheningCalibrationFile struct {
	Version string                         `json:"version"`
	Policy  string                         `json:"policy"`
	Cases   []strengtheningCalibrationCase `json:"cases"`
}

type strengtheningCalibrationCase struct {
	ID        string                         `json:"id"`
	Label     string                         `json:"label"`
	KeyType   string                         `json:"key_type"`
	Format    string                         `json:"format"`
	Semantic  string                         `json:"semantic"`
	Identity  string                         `json:"identity"`
	Source    string                         `json:"source"`
	Competing int                            `json:"competing"`
	Temporal  bool                           `json:"temporal"`
	Array     bool                           `json:"array"`
	Sketch    strengtheningCalibrationSketch `json:"sketch"`
	Exact     *strengtheningCalibrationExact `json:"exact"`
	Expected  string                         `json:"expected"`
}

type strengtheningCalibrationSketch struct {
	Matched       int     `json:"matched"`
	LeftDistinct  int     `json:"left_distinct"`
	RightDistinct int     `json:"right_distinct"`
	LeftEstimate  float64 `json:"left_estimate"`
	RightEstimate float64 `json:"right_estimate"`
	LeftRecords   int64   `json:"left_records"`
	RightRecords  int64   `json:"right_records"`
	Sampled       bool    `json:"sampled"`
}

type strengtheningCalibrationExact struct {
	Algorithm               string `json:"algorithm"`
	LeftDistinct            int64  `json:"left_distinct"`
	RightDistinct           int64  `json:"right_distinct"`
	Matched                 int64  `json:"matched"`
	LeftRecords             int64  `json:"left_records"`
	RightRecords            int64  `json:"right_records"`
	LeftKeyedRecords        int64  `json:"left_keyed_records"`
	RightKeyedRecords       int64  `json:"right_keyed_records"`
	LeftMatchedRecords      int64  `json:"left_matched_records"`
	RightMatchedRecords     int64  `json:"right_matched_records"`
	LeftMemberships         int64  `json:"left_memberships"`
	RightMemberships        int64  `json:"right_memberships"`
	LeftMatchedMemberships  int64  `json:"left_matched_memberships"`
	RightMatchedMemberships int64  `json:"right_matched_memberships"`
	JoinPairs               int64  `json:"join_pairs"`
	MaxKeyJoinPairs         int64  `json:"max_key_join_pairs"`
	MaxMatchesPerLeft       int64  `json:"max_matches_per_left"`
	MaxMatchesPerRight      int64  `json:"max_matches_per_right"`
	MaxMultiplicity         int64  `json:"max_multiplicity"`
	DuplicateKeys           int64  `json:"duplicate_keys"`
	NoiseDistinct           int64  `json:"noise_distinct"`
	NoiseLeftMemberships    int64  `json:"noise_left_memberships"`
	NoiseRightMemberships   int64  `json:"noise_right_memberships"`
	NoiseJoinPairs          int64  `json:"noise_join_pairs"`
}

func loadStrengtheningCalibration(t *testing.T) (InferredPolicy, []strengtheningCalibrationCase) {
	t.Helper()
	raw, err := os.ReadFile("testdata/relationship-strengthening-calibration-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture strengtheningCalibrationFile
	if err = json.Unmarshal(raw, &fixture); err != nil || fixture.Version != "relationship-strengthening-calibration-v1" || len(fixture.Cases) < 20 {
		t.Fatal("invalid strengthening calibration fixture", err)
	}
	policyRaw, err := os.ReadFile("testdata/inferred-policy-sketch-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy InferredPolicy
	if err = json.Unmarshal(policyRaw, &policy); err != nil || policy.Validate() != nil || policy.ID != fixture.Policy {
		t.Fatal("invalid strengthening calibration policy", err)
	}
	return policy, fixture.Cases
}

func calibrationExactEvidence(in strengtheningCalibrationExact, leftTotal, rightTotal int64) ExactRelationshipEvidence {
	algorithm := in.Algorithm
	if algorithm == "" {
		algorithm = "exact_grouped_keys_v1"
	}
	leftRecords, rightRecords := in.LeftRecords, in.RightRecords
	if leftRecords == 0 {
		leftRecords = leftTotal
	}
	if rightRecords == 0 {
		rightRecords = rightTotal
	}
	leftKeyed, rightKeyed := in.LeftKeyedRecords, in.RightKeyedRecords
	if leftKeyed == 0 {
		leftKeyed = in.LeftDistinct
	}
	if rightKeyed == 0 {
		rightKeyed = in.RightDistinct
	}
	leftMatched, rightMatched := in.LeftMatchedRecords, in.RightMatchedRecords
	if leftMatched == 0 && in.Matched > 0 {
		leftMatched = in.Matched
	}
	if rightMatched == 0 && in.Matched > 0 {
		rightMatched = in.Matched
	}
	joinPairs := in.JoinPairs
	if joinPairs == 0 && in.Matched > 0 {
		joinPairs = in.Matched
	}
	maxKey, maxLeft, maxRight, maxMultiplicity := in.MaxKeyJoinPairs, in.MaxMatchesPerLeft, in.MaxMatchesPerRight, in.MaxMultiplicity
	if in.Matched > 0 {
		if maxKey == 0 {
			maxKey = 1
		}
		if maxLeft == 0 {
			maxLeft = 1
		}
		if maxRight == 0 {
			maxRight = 1
		}
		if maxMultiplicity == 0 {
			maxMultiplicity = 1
		}
	}
	evidence := ExactRelationshipEvidence{
		Algorithm: algorithm,
		Left: ExactKeyPopulation{
			Records: leftRecords, KeyedRecords: leftKeyed, DistinctKeys: in.LeftDistinct, DuplicateKeys: in.DuplicateKeys,
			MaxMultiplicity: maxMultiplicity, MatchedRecords: leftMatched,
			KeyMemberships: in.LeftMemberships, MatchedKeyMemberships: in.LeftMatchedMemberships,
		},
		Right: ExactKeyPopulation{
			Records: rightRecords, KeyedRecords: rightKeyed, DistinctKeys: in.RightDistinct, DuplicateKeys: in.DuplicateKeys,
			MaxMultiplicity: maxMultiplicity, MatchedRecords: rightMatched,
			KeyMemberships: in.RightMemberships, MatchedKeyMemberships: in.RightMatchedMemberships,
		},
		MatchedDistinctKeys: in.Matched, JoinPairs: strconv.FormatInt(joinPairs, 10),
		MaxKeyJoinPairs: strconv.FormatInt(maxKey, 10), MaxMatchesPerLeft: maxLeft, MaxMatchesPerRight: maxRight,
		KnownNoise: &RelationshipNoiseCounts{
			Version: RelationshipNoiseVersion, DistinctKeys: in.NoiseDistinct,
			LeftMemberships: in.NoiseLeftMemberships, RightMemberships: in.NoiseRightMemberships,
			JoinPairs: strconv.FormatInt(in.NoiseJoinPairs, 10),
		},
	}
	return evidence
}

func calibrationGeneration(candidate RelationshipField, keyType, format, source string, evidence ExactKeyPopulation) Generation {
	typeName := keyType
	numberKinds := map[string]int64(nil)
	if keyType == "integer" {
		typeName = "number"
		numberKinds = map[string]int64{"integer": evidence.KeyedRecords}
	}
	field := jsonprofile.Field{
		ID: candidate.FieldID, Path: candidate.Path, Documents: evidence.Records, Occurrences: evidence.KeyedRecords,
		Types: map[string]int64{typeName: evidence.KeyedRecords}, NumberKinds: numberKinds,
	}
	if format == "uuid" {
		field.Formats = map[string]int64{"uuid-shaped": evidence.KeyedRecords}
	}
	return Generation{Revision: 1, Profile: jsonprofile.Summary{
		Source:          jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: candidate.Collection}, Slice: "current", Snapshot: source},
		RecordsProfiled: evidence.Records, Fields: []jsonprofile.Field{field},
	}}
}

func TestRelationshipStrengtheningCalibrationV1(t *testing.T) {
	policy, cases := loadStrengtheningCalibration(t)
	counts := map[string]int{}
	seen := map[string]bool{}
	for _, tc := range cases {
		t.Run(tc.ID, func(t *testing.T) {
			if tc.ID == "" || seen[tc.ID] || (tc.Label != "useful" && tc.Label != "unrelated" && tc.Label != "ambiguous") {
				t.Fatal("invalid or duplicate calibration case", tc)
			}
			seen[tc.ID] = true
			candidate := sketchCandidate(t, tc.KeyType, tc.Sketch.Matched, tc.Sketch.LeftDistinct, tc.Sketch.RightDistinct, tc.Sketch.LeftEstimate, tc.Sketch.RightEstimate, tc.Sketch.Sampled)
			leftRecords, rightRecords := tc.Sketch.LeftRecords, tc.Sketch.RightRecords
			if leftRecords == 0 {
				leftRecords = 100
			}
			if rightRecords == 0 {
				rightRecords = 100
			}
			setPopulation := func(population *RelationshipPopulation, records int64) {
				population.RecordsProfiled, population.Documents = records, records
				population.Occurrences, population.InspectedScalars = records, records
				if tc.KeyType == "string" {
					population.StringOccurrences = records
				}
			}
			setPopulation(&candidate.Signals.Left, leftRecords)
			setPopulation(&candidate.Signals.Right, rightRecords)
			if tc.Format == "uuid" {
				candidate.Signals.Left.UUIDOccurrences = candidate.Signals.Left.StringOccurrences
				candidate.Signals.Right.UUIDOccurrences = candidate.Signals.Right.StringOccurrences
			}
			if tc.Temporal {
				candidate.Signals.Left.TemporalOccurrences = candidate.Signals.Left.StringOccurrences
				candidate.Signals.Right.TemporalOccurrences = candidate.Signals.Right.StringOccurrences
			}
			definition := sketchDefinition(candidate, tc.KeyType)
			if tc.Array {
				candidate.Left.Path, candidate.Right.Path = `$["members"][]["foreign"]`, `$["owners"][]["primary"]`
				candidate.Left.ArrayAncestors, candidate.Right.ArrayAncestors = []string{`$["members"]`}, []string{`$["owners"]`}
				candidate.Signals.Left.ArrayValued, candidate.Signals.Right.ArrayValued = true, true
				definition = sketchDefinition(candidate, tc.KeyType)
				definition.KeyMode = ElementTupleV1
			}
			identity, source := sketchContext("unknown"), sketchSource("unknown")
			if tc.Identity != "" {
				identity = sketchContext(tc.Identity)
			}
			if tc.Source != "" {
				source = sketchSource(tc.Source)
			}
			semantic := tc.Semantic
			if semantic == "" {
				semantic = "unknown"
			}
			decision, support := policy.AssessSketchInference("tenant", definition, tc.Format, semantic, tc.Competing, *mustSketch(t, candidate), identity, source)
			actual := ""
			switch decision.Outcome {
			case AutomaticInternal:
				actual = "sketch_rejected"
			case AutomaticClarify:
				actual = "sketch_clarify"
			case AutomaticUse:
				if support == nil || tc.Exact == nil {
					t.Fatal("admitted case lacks strengthening evidence", decision, support)
				}
				exact := calibrationExactEvidence(*tc.Exact, leftRecords, rightRecords)
				left := calibrationGeneration(candidate.Left, tc.KeyType, tc.Format, "left-source", exact.Left)
				right := calibrationGeneration(candidate.Right, tc.KeyType, tc.Format, "right-source", exact.Right)
				features, err := BuildInferredFeatures(definition, exact, left, right)
				if err != nil {
					t.Fatal("exact feature construction", err, exact)
				}
				features.IdentityContext, features.SourceContext = support.Features.IdentityContext, support.Features.SourceContext
				strengthening, _, err := AssessExactSketchStrengthening("tenant", definition, tc.Format, policy, exact,
					"left-source", "right-source", features, *support)
				if err != nil || !strengthening.Valid("tenant", definition, tc.Format, *support) {
					t.Fatal("invalid exact strengthening", err, strengthening)
				}
				actual = strengthening.Outcome
			default:
				t.Fatal("unexpected sketch decision", decision)
			}
			if actual != tc.Expected {
				t.Fatalf("calibration drift: label=%s expected=%s actual=%s decision=%+v", tc.Label, tc.Expected, actual, decision)
			}
			counts[tc.Label+":"+actual]++
		})
	}
	if len(seen) != len(cases) || counts["useful:confirmed"] != 9 || counts["unrelated:vetoed"] != 4 || counts["unrelated:sketch_rejected"] != 7 ||
		counts["ambiguous:confirmed"] != 3 || counts["ambiguous:sketch_clarify"] != 2 {
		t.Fatal("unexpected calibration coverage", counts)
	}
	t.Logf("strengthening_calibration cases=%d useful_confirmed=%d unrelated_sketch_rejected=%d unrelated_exact_vetoed=%d ambiguous_confirmed=%d ambiguous_clarify=%d",
		len(cases), counts["useful:confirmed"], counts["unrelated:sketch_rejected"], counts["unrelated:vetoed"], counts["ambiguous:confirmed"], counts["ambiguous:sketch_clarify"])
}
