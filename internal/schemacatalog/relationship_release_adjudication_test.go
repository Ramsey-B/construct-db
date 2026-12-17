package schemacatalog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/schemacatalog"
)

// releaseReviewUnit is a blinded semantic review unit. Domain/family keys join
// the independent decision back to the frozen corpus but are never sent to the
// reviewer. Rows within a unit are deterministic numeric/value-shape variants,
// not independent semantic judgments.
type releaseReviewUnit struct {
	ID       string   `json:"id"`
	Facts    []string `json:"facts"`
	Variants int      `json:"variants"`
	domain   string
	family   string
}

func releaseReviewUnits() []releaseReviewUnit {
	return []releaseReviewUnit{
		{ID: "r01", domain: "identity", family: "partial_string_reference", Variants: 12, Facts: []string{"The left field stores the principal assigned to an object.", "The right field stores canonical principal identifiers.", "Observed references may be missing on either side; matched values identify the same principal."}},
		{ID: "r02", domain: "cloud", family: "partial_string_reference", Variants: 12, Facts: []string{"The left field stores a network-interface identifier referenced by a cloud resource.", "The right field stores canonical network-interface identifiers in the same source scope.", "Only part of either population currently overlaps."}},
		{ID: "r03", domain: "commerce", family: "partial_string_reference", Variants: 12, Facts: []string{"The left field stores a shipment identifier referenced by a commerce event.", "The right field stores canonical shipment identifiers in the same source scope.", "Only part of either population currently overlaps."}},
		{ID: "r04", domain: "research", family: "array_membership", Variants: 12, Facts: []string{"The left field is an array of specimen identifiers attached to a research record.", "The right field stores canonical specimen identifiers.", "Duplicate memberships can occur and not every specimen appears on both sides."}},
		{ID: "r05", domain: "operations", family: "category_association", Variants: 12, Facts: []string{"Both fields represent the same operational grade category in two related collections.", "The categories are intentionally many-to-many and are not entity identifiers.", "The observed category domains overlap completely."}},
		{ID: "r06", domain: "identity", family: "small_uuid_reference", Variants: 8, Facts: []string{"The left field references an identity using UUID values.", "The right field stores canonical identity UUIDs.", "The current populations contain only one to three distinct UUIDs, with repeated references."}},
		{ID: "r07", domain: "commerce", family: "scoped_integer_reference", Variants: 12, Facts: []string{"The left field references a local numeric entity identifier.", "The right field stores the corresponding numeric identifiers.", "Independent source evidence confirms both fields use the same account scope."}},
		{ID: "r08", domain: "cloud", family: "compound_identity", Variants: 8, Facts: []string{"Neither individual component is globally unique.", "The complete two-field tuple has a declared typed binding, preserves every matched parent, and reduces ambiguity in both directions under exact validation.", "Both components come from the same confirmed source scope."}},
		{ID: "r09", domain: "software", family: "constructed_identity", Variants: 8, Facts: []string{"Source product/version fields and target identifiers use a registered deterministic normalization operator.", "The operator binds all required inputs and exact validation confirms the constructed keys against the target population.", "The transformation is typed code, not free-form model text."}},
		{ID: "r10", domain: "cross_domain", family: "known_noise", Variants: 12, Facts: []string{"The two fields describe lifecycle/status values of different entity populations.", "Their shared values are generic constants such as active, disabled, unknown, default, or N/A.", "No source scope or semantic mapping connects the entities."}},
		{ID: "r11", domain: "cross_domain", family: "temporal", Variants: 12, Facts: []string{"The two fields are dates from different event populations.", "Equal calendar values occur because events share days, not because the rows identify one another.", "No typed temporal relationship was declared."}},
		{ID: "r12", domain: "cross_domain", family: "boolean", Variants: 12, Facts: []string{"The two fields are independent boolean flags on different entity populations.", "Their only possible shared values are true and false.", "No semantic mapping connects the flags."}},
		{ID: "r13", domain: "cross_domain", family: "float", Variants: 12, Facts: []string{"The two fields are decimal measurements from different populations.", "Some numeric values happen to be equal.", "No unit, scope, key, or semantic mapping connects the measurements."}},
		{ID: "r14", domain: "cross_domain", family: "low_overlap", Variants: 12, Facts: []string{"The fields contain identifier-shaped strings from otherwise undescribed populations.", "Only 1 to 14 percent of a 100-value domain overlaps.", "There is no source-scope evidence, field description, or caller assertion establishing what the shared values mean."}},
		{ID: "r15", domain: "cross_domain", family: "unscoped_integer", Variants: 12, Facts: []string{"The fields contain the same local integer values in two populations.", "Integers may be identifiers, ordinals, counters, or reused local keys.", "No source-scope evidence, field description, or caller assertion establishes whether the namespaces are shared."}},
		{ID: "r16", domain: "cross_domain", family: "conflicting_integer_scope", Variants: 12, Facts: []string{"The fields contain matching local integer values.", "Independent source evidence establishes that the two fields belong to different account scopes.", "Local integers can be reused across those scopes."}},
		{ID: "r17", domain: "cross_domain", family: "concentrated_overlap", Variants: 12, Facts: []string{"Most apparent overlap is produced by one dominant common value repeated across unrelated populations.", "Only four to six other distinct values contribute weak overlap.", "No scope, description, or caller assertion connects the fields."}},
		{ID: "r18", domain: "cross_domain", family: "source_conflict", Variants: 8, Facts: []string{"The value domains overlap exactly.", "Independent profiled source context establishes that the fields belong to conflicting tenant/account scopes.", "The same local values can exist in both scopes."}},
		{ID: "r19", domain: "software", family: "unbound_transform", Variants: 8, Facts: []string{"A possible normalization was proposed between source software fields and a target identifier.", "The registered operator cannot bind or validate all required inputs for these rows.", "No exact constructed-key evidence is available."}},
		{ID: "r20", domain: "cross_domain", family: "copied_namespace", Variants: 12, Facts: []string{"Two collections contain exactly the same high-cardinality value namespace.", "The observed statistics are equally compatible with a genuine reference and with independent systems copying/reusing the same codes.", "No source scope, description, query role, or caller assertion distinguishes those interpretations."}},
	}
}

type releaseReviewDecision struct {
	ID        string `json:"id"`
	Label     string `json:"label"`
	Rationale string `json:"rationale"`
}

type releaseReviewResponse struct {
	Decisions []releaseReviewDecision `json:"decisions"`
}

type retainedReleaseReview struct {
	Version   string                  `json:"version"`
	Reviewer  map[string]any          `json:"reviewer"`
	Decisions []releaseReviewDecision `json:"decisions"`
}

type releaseReviewUsageTransport struct {
	base          http.RoundTripper
	input, output int64
}

func (u *releaseReviewUsageTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := u.base.RoundTrip(r)
	if err != nil {
		return resp, err
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, modelwire.MaxProviderResponseBytes+1))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(b))
	// OpenAI Responses uses input_tokens/output_tokens; compatible endpoints may
	// use prompt_tokens/completion_tokens. Decode explicitly to avoid retaining a
	// provider response or any credentials in evidence.
	var raw struct {
		Usage struct {
			Input      int64 `json:"input_tokens"`
			Output     int64 `json:"output_tokens"`
			Prompt     int64 `json:"prompt_tokens"`
			Completion int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if len(b) <= modelwire.MaxProviderResponseBytes && json.Unmarshal(b, &raw) == nil {
		u.input += raw.Usage.Input + raw.Usage.Prompt
		u.output += raw.Usage.Output + raw.Usage.Completion
	}
	return resp, nil
}

func releaseReviewSchema(units []releaseReviewUnit) map[string]any {
	ids := make([]any, len(units))
	for i, unit := range units {
		ids[i] = unit.ID
	}
	return map[string]any{
		"type": "object", "additionalProperties": false,
		"properties": map[string]any{
			"decisions": map[string]any{
				"type": "array", "minItems": len(units), "maxItems": len(units),
				"items": map[string]any{
					"type": "object", "additionalProperties": false,
					"properties": map[string]any{
						"id":        map[string]any{"type": "string", "enum": ids},
						"label":     map[string]any{"type": "string", "enum": []string{"usable", "reject", "uncertain"}},
						"rationale": map[string]any{"type": "string", "maxLength": 320},
					},
					"required": []string{"id", "label", "rationale"},
				},
			},
		},
		"required": []string{"decisions"},
	}
}

func releaseReviewContext(units []releaseReviewUnit) ([]byte, error) {
	type publicUnit struct {
		ID       string   `json:"id"`
		Facts    []string `json:"facts"`
		Variants int      `json:"variants"`
	}
	public := make([]publicUnit, len(units))
	// Deterministic non-semantic order prevents positive/negative source grouping
	// from becoming reviewer evidence while keeping the packet reproducible.
	order := []int{14, 3, 17, 0, 11, 8, 19, 5, 12, 1, 16, 6, 10, 18, 2, 15, 7, 13, 4, 9}
	for i, index := range order {
		public[i] = publicUnit{ID: units[index].ID, Facts: units[index].Facts, Variants: units[index].Variants}
	}
	return json.Marshal(map[string]any{
		"task": "Classify whether each described field association should be automatically executable as a statistical relationship.",
		"rubric": map[string]string{
			"usable":    "The stated semantics and evidence make automatic use reasonable for exact query execution. Missing references, partial overlap, arrays, or many-to-many multiplicity do not by themselves disqualify it.",
			"reject":    "The stated semantics or evidence show that automatically joining would be misleading, contradicted, or technically unvalidated.",
			"uncertain": "A relationship is plausible, but the stated facts cannot distinguish it from namespace reuse or another unrelated coincidence. Preserve it as a hypothesis; do not assume it automatically.",
		},
		"units": public,
	})
}

func releaseReviewerLabel(label string) string {
	switch label {
	case "usable":
		return "useful"
	case "reject":
		return "unrelated"
	case "uncertain":
		return "ambiguous"
	default:
		return ""
	}
}

func validateReleaseReviewCoverage(t *testing.T, units []releaseReviewUnit, rows []schemacatalog.ReleaseReviewCase) map[string]releaseReviewUnit {
	t.Helper()
	byKey := map[string]releaseReviewUnit{}
	ids := map[string]bool{}
	for _, unit := range units {
		key := unit.domain + "\x00" + unit.family
		if unit.ID == "" || ids[unit.ID] || unit.Variants < 1 || len(unit.Facts) < 2 || byKey[key].ID != "" {
			t.Fatal("invalid duplicate review unit", unit.ID)
		}
		ids[unit.ID] = true
		byKey[key] = unit
	}
	counts := map[string]int{}
	for _, row := range rows {
		key := row.Domain + "\x00" + row.Family
		if byKey[key].ID == "" {
			t.Fatal("unreviewed release family", row.Domain, row.Family)
		}
		counts[key]++
	}
	for key, unit := range byKey {
		if counts[key] != unit.Variants {
			t.Fatal("review unit variant count drift", unit.ID, counts[key], unit.Variants)
		}
	}
	return byKey
}

func TestReleaseRelationshipAdjudicationPacket(t *testing.T) {
	units := releaseReviewUnits()
	rows := schemacatalog.ReleaseReviewCases(t)
	validateReleaseReviewCoverage(t, units, rows)
	packet, err := releaseReviewContext(units)
	if err != nil || len(packet) > modelwire.MaxContextBytes || !json.Valid(packet) {
		t.Fatal("invalid review packet", len(packet), err)
	}
	// Internal family names and authored row labels must not enter the reviewer
	// packet. Rubric label words are intentionally present.
	text := string(packet)
	for _, leak := range []string{`"domain"`, `"family"`, "negative.", "ambiguous.", "identity.principal."} {
		if strings.Contains(text, leak) {
			t.Fatal("review packet leaks authored grouping", leak)
		}
	}
	if len(releaseReviewSchema(units)) == 0 {
		t.Fatal("missing review schema")
	}
}

func TestReleaseRelationshipIndependentAdjudicationFixture(t *testing.T) {
	units := releaseReviewUnits()
	rows := schemacatalog.ReleaseReviewCases(t)
	byKey := validateReleaseReviewCoverage(t, units, rows)
	b, err := os.ReadFile("testdata/relationship-release-independent-adjudication-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var review retainedReleaseReview
	if json.Unmarshal(b, &review) != nil || review.Version != "relationship-release-independent-adjudication-v1" || len(review.Decisions) != len(units) {
		t.Fatal("invalid retained independent adjudication")
	}
	decisions := map[string]releaseReviewDecision{}
	for _, decision := range review.Decisions {
		if releaseReviewerLabel(decision.Label) == "" || decisions[decision.ID].ID != "" || decision.Rationale == "" || len(decision.Rationale) > 320 {
			t.Fatal("invalid retained independent decision", decision.ID)
		}
		decisions[decision.ID] = decision
	}
	agreementUnits, agreementRows := 0, 0
	disagreements := map[string]string{}
	for _, unit := range units {
		decision, ok := decisions[unit.ID]
		if !ok {
			t.Fatal("missing retained independent decision", unit.ID)
		}
		var authored string
		for _, row := range rows {
			if byKey[row.Domain+"\x00"+row.Family].ID != unit.ID {
				continue
			}
			if authored != "" && authored != row.Label {
				t.Fatal("mixed authored labels inside retained review unit", unit.ID)
			}
			authored = row.Label
		}
		if authored == releaseReviewerLabel(decision.Label) {
			agreementUnits++
			agreementRows += unit.Variants
		} else {
			disagreements[unit.ID] = authored + "->" + releaseReviewerLabel(decision.Label)
		}
	}
	wantDisagreements := map[string]string{
		"r06": "useful->ambiguous",
		"r14": "unrelated->ambiguous",
		"r15": "unrelated->ambiguous",
	}
	if agreementUnits != 17 || agreementRows != 188 || fmt.Sprint(disagreements) != fmt.Sprint(wantDisagreements) {
		t.Fatalf("retained independent adjudication drift: units=%d rows=%d disagreements=%v", agreementUnits, agreementRows, disagreements)
	}
}

func TestReleaseRelationshipIndependentAdjudicationLive(t *testing.T) {
	if os.Getenv("LAKE_RELEASE_ADJUDICATION") != "1" {
		t.Skip("explicit independent hosted-review opt-in required")
	}
	units := releaseReviewUnits()
	rows := schemacatalog.ReleaseReviewCases(t)
	byKey := validateReleaseReviewCoverage(t, units, rows)
	packet, err := releaseReviewContext(units)
	if err != nil {
		t.Fatal(err)
	}
	provider, err := modelwire.FromEnv(os.Getenv)
	if err != nil || provider == nil {
		t.Fatal("configured hosted reviewer required", err)
	}
	defer provider.Client().CloseIdleConnections()
	usage := &releaseReviewUsageTransport{base: provider.Client().Transport}
	provider.Client().Transport = usage
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	instructions := "Act as an independent data-model reviewer. Use only the supplied semantic facts and rubric. Do not assume matching values prove business identity. Do not reject a genuine sparse reference merely because overlap is incomplete. Do not infer missing account/source scope. Review each opaque unit independently, return every ID exactly once, and keep each rationale concise."
	raw, err := provider.ProposeStructured(ctx, instructions, packet, releaseReviewSchema(units))
	if err != nil {
		t.Fatal(err)
	}
	var response releaseReviewResponse
	if json.Unmarshal(raw, &response) != nil || len(response.Decisions) != len(units) {
		t.Fatal("invalid independent review response")
	}
	decisions := map[string]releaseReviewDecision{}
	for _, decision := range response.Decisions {
		if releaseReviewerLabel(decision.Label) == "" || decisions[decision.ID].ID != "" || len(decision.Rationale) == 0 || len(decision.Rationale) > 320 {
			t.Fatal("invalid independent review decision", decision.ID)
		}
		decisions[decision.ID] = decision
	}
	type disagreement struct {
		Unit, Authored, Reviewer, Rationale string
		Rows                                int
	}
	var disagreements []disagreement
	agreementRows := 0
	for _, unit := range units {
		decision, ok := decisions[unit.ID]
		if !ok {
			t.Fatal("missing independent review decision", unit.ID)
		}
		var authored string
		for _, row := range rows {
			if byKey[row.Domain+"\x00"+row.Family].ID != unit.ID {
				continue
			}
			if authored != "" && authored != row.Label {
				t.Fatal("mixed authored labels inside review unit", unit.ID)
			}
			authored = row.Label
		}
		reviewer := releaseReviewerLabel(decision.Label)
		if authored == reviewer {
			agreementRows += unit.Variants
		} else {
			disagreements = append(disagreements, disagreement{Unit: unit.ID, Authored: authored, Reviewer: string(reviewer), Rationale: decision.Rationale, Rows: unit.Variants})
		}
	}
	sort.Slice(disagreements, func(i, j int) bool { return disagreements[i].Unit < disagreements[j].Unit })
	report := map[string]any{
		"provider": provider.PublicConfig(), "review_units": len(units), "corpus_rows": len(rows),
		"agreement_rows": agreementRows, "disagreement_rows": len(rows) - agreementRows,
		"disagreements": disagreements, "decisions": response.Decisions,
		"input_tokens": usage.input, "output_tokens": usage.output,
	}
	encoded, _ := json.Marshal(report)
	t.Logf("RELEASE_RELATIONSHIP_INDEPENDENT_ADJUDICATION %s", encoded)
	if len(decisions) != len(units) {
		t.Fatal(fmt.Errorf("independent review incomplete"))
	}
}
