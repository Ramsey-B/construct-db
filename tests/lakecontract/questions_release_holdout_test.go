package lakecontract

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
)

// This is the first independently frozen family of the release holdout. It is
// deliberately not wired to a hosted-model test until all three domain files are
// frozen, preventing development feedback from leaking into the remaining cases.
//
//go:embed testdata/questions-release-security-v1.json
var releaseSecurityJSON []byte

const releaseSecuritySHA256 = "a34938372a76ad8fbe3567352042b53dfd8ffecd4f35b4323f0e306c4bf56ff2"

//go:embed testdata/questions-release-commerce-v1.json
var releaseCommerceJSON []byte

const releaseCommerceSHA256 = "cd50a7f72918f04e143bcd436276591c69a650a55cc78f6cc37391e9e63f4da2"

//go:embed testdata/questions-release-research-v1.json
var releaseResearchJSON []byte

const releaseResearchSHA256 = "198e6cb346399903da038b484a33d75d9fd13cf02c285d7c2c3c2675cbe915e9"

func loadReleaseFixture(t *testing.T, raw []byte, digest string) holdoutFixture {
	t.Helper()
	if got := fmt.Sprintf("%x", sha256.Sum256(raw)); got != digest {
		t.Fatalf("frozen release fixture changed: got %s want %s", got, digest)
	}
	var fixture holdoutFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func TestQuestionsReleaseOracle(t *testing.T) {
	fixtures := []struct {
		name, version, domain, digest string
		raw                           []byte
	}{
		{"security", "questions-release-security-v1", "security_identity", releaseSecuritySHA256, releaseSecurityJSON},
		{"commerce", "questions-release-commerce-v1", "commerce_logistics", releaseCommerceSHA256, releaseCommerceJSON},
		{"research", "questions-release-research-v1", "research_operations", releaseResearchSHA256, releaseResearchJSON},
	}
	totalSupported, totalRefusals := 0, 0
	allNames := map[string]bool{}
	for _, item := range fixtures {
		t.Run(item.name, func(t *testing.T) {
			fixture := loadReleaseFixture(t, item.raw, item.digest)
			if fixture.Version != item.version || fixture.Domain != item.domain ||
				len(fixture.Records) != 4 || len(fixture.Relationships) != 3 || len(fixture.Cases) != 24 {
				t.Fatal("release inventory changed")
			}
			supported, refusals := 0, 0
			for _, c := range fixture.Cases {
				if c.Name == "" || c.Question == "" || allNames[c.Name] {
					t.Fatal("invalid/duplicate release case", c.Name)
				}
				allNames[c.Name] = true
				if c.Refusal != "" {
					refusals++
					continue
				}
				supported++
				want, err := holdoutOracle(fixture, c)
				if err != nil {
					t.Fatalf("%s: %v", c.Name, err)
				}
				if want.Count != int64(len(c.IDs)) {
					t.Fatalf("%s: oracle count drift", c.Name)
				}
			}
			if supported != 22 || refusals != 2 {
				t.Fatal("release supported/refusal inventory changed", supported, refusals)
			}
			totalSupported += supported
			totalRefusals += refusals
		})
	}
	if totalSupported != 66 || totalRefusals != 6 || len(allNames) != 72 {
		t.Fatal("combined release inventory changed", totalSupported, totalRefusals, len(allNames))
	}
}

func TestReleaseRelationshipOracleAllowsOnlyLabelledEquivalence(t *testing.T) {
	f := releaseDiscoveryFixture(loadReleaseFixture(t, releaseSecurityJSON, releaseSecuritySHA256))
	ref := func(path string) schemacatalog.Reference {
		r, err := schemacatalog.ParseProfilePath(path)
		if err != nil {
			t.Fatal(err)
		}
		r.Type = "string"
		return r
	}
	edge := func(leftCollection, leftPath, rightCollection, rightPath string) collectionapi.QuestionRelation {
		return collectionapi.QuestionRelation{
			Definition: schemacatalog.RelationDefinition{
				Left:  schemacatalog.RelationEndpoint{Collection: leftCollection},
				Right: schemacatalog.RelationEndpoint{Collection: rightCollection},
			},
			Bindings: []schemacatalog.RelationBinding{{Left: ref(leftPath), Right: ref(rightPath)}},
		}
	}
	if !answerOracleAllowsRelation(f, edge("alerts", `$["endpointRef"]`, "device_groups", `$["members"][]["deviceRef"]`)) {
		t.Fatal("labelled transitive key shortcut rejected")
	}
	if answerOracleAllowsRelation(f, edge("endpoints", `$["site"]`, "identities", `$["region"]`)) {
		t.Fatal("unrelated high-overlap fields accepted")
	}
}

func TestReleaseQuestionExplicitCollectionRoles(t *testing.T) {
	records := map[string]map[string]string{
		"alerts": {}, "endpoints": {}, "device_groups": {}, "identities": {},
	}
	got := explicitQuestionCollections(
		"Sum alert score for alerts connected to endpoints that are members of a device group where active is true.",
		records,
	)
	want := []string{"alerts", "device_groups", "endpoints"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatal("explicit collection roles changed", got, want)
	}
	got = explicitQuestionCollections("Count enabled identities grouped by department.", records)
	if len(got) != 1 || got[0] != "identities" {
		t.Fatal("grouping verb was mistaken for device_groups", got)
	}
}

func releaseDiscoveryFixture(f holdoutFixture) inferredDiscoveryFixture {
	out := inferredDiscoveryFixture{
		breadthFixture:   breadthFixture{Version: f.Version, Records: f.Records},
		AnswerOracleOnly: true,
	}
	for _, c := range f.Cases {
		out.Cases = append(out.Cases, breadthCase{holdoutCase: c})
	}
	path := func(value string) string {
		if strings.HasPrefix(value, "$") {
			return value
		}
		return fmt.Sprintf("$[%q]", value)
	}
	for _, relation := range f.Relationships {
		for i, pair := range relation.Pairs {
			name := relation.ID
			if len(relation.Pairs) > 1 {
				name = fmt.Sprintf("%s-%d", name, i)
			}
			out.Edges = append(out.Edges, inferredDiscoveryEdge{
				Name: name, Left: relation.Left, Right: relation.Right,
				LeftPath: path(pair[0]), RightPath: path(pair[1]),
			})
		}
	}
	return out
}

func releaseRelationshipFixture(f holdoutFixture) inferredDiscoveryFixture {
	out := releaseDiscoveryFixture(f)
	// Relationship readiness is deliberately evaluated before question/model
	// execution. Gold questions and answers are not needed for this stage.
	out.Cases = nil
	return out
}

// TestLakeQuestionsReleaseLive is the sealed question-only accuracy gate. Gold
// memberships stay in gradeHoldout; no reference plans, scopes, field IDs,
// relationship IDs or expected answers enter the request or model context.
func TestLakeQuestionsReleaseLive(t *testing.T) {
	if os.Getenv("LAKE_RELEASE_HOLDOUT") != "1" {
		t.Skip("explicit sealed release qualification only")
	}
	fixtures := []struct {
		name, digest string
		raw          []byte
	}{
		{"security", releaseSecuritySHA256, releaseSecurityJSON},
		{"commerce", releaseCommerceSHA256, releaseCommerceJSON},
		{"research", releaseResearchSHA256, releaseResearchJSON},
	}
	startAt := os.Getenv("LAKE_RELEASE_START_AT")
	started := startAt == ""
	for _, item := range fixtures {
		f := loadReleaseFixture(t, item.raw, item.digest)
		if !started {
			index := -1
			for i := range f.Cases {
				if f.Cases[i].Name == startAt {
					index = i
					break
				}
			}
			if index < 0 {
				continue
			}
			f.Cases = f.Cases[index:]
			started = true
		}
		if !t.Run(item.name, func(t *testing.T) {
			runInferredFixture(t, true, len(f.Records), releaseDiscoveryFixture(f), item.digest)
		}) {
			return
		}
	}
	if !started {
		t.Fatalf("LAKE_RELEASE_START_AT case not found: %s", startAt)
	}
}

// Qualifies only autonomous raw-data -> inferred-edge readiness. It deliberately
// has no query cases or model provider, so a failure cannot expose the sealed
// question labels before the combined release run.
func TestLakeQuestionsReleaseRelationshipDiscovery(t *testing.T) {
	if os.Getenv("LAKE_RELEASE_HOLDOUT") != "1" {
		t.Skip("explicit sealed release qualification only")
	}
	fixtures := []struct {
		name, digest string
		raw          []byte
	}{
		{"security", releaseSecuritySHA256, releaseSecurityJSON},
		{"commerce", releaseCommerceSHA256, releaseCommerceJSON},
		{"research", releaseResearchSHA256, releaseResearchJSON},
	}
	for _, item := range fixtures {
		t.Run(item.name, func(t *testing.T) {
			f := loadReleaseFixture(t, item.raw, item.digest)
			runInferredFixture(t, false, len(f.Records), releaseRelationshipFixture(f), item.digest)
		})
	}
}

func releaseGrowthCollections(t *testing.T) int {
	t.Helper()
	n := 100
	if raw := os.Getenv("LAKE_RELEASE_GROWTH_COLLECTIONS"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatal("invalid LAKE_RELEASE_GROWTH_COLLECTIONS", err)
		}
		n = parsed
	}
	// These are frozen catalog rungs, not an unbounded load-test knob. Adding a
	// rung requires an explicit evidence and resource-budget decision.
	if n != 100 && n != 1000 {
		t.Fatal("LAKE_RELEASE_GROWTH_COLLECTIONS must be 100 or 1000")
	}
	return n
}

func releaseRejectedEdges(domain string) []inferredDiscoveryEdge {
	path := func(value string) string { return fmt.Sprintf("$[%q]", value) }
	arrayPath := func(array, value string) string { return fmt.Sprintf("$[%q][][%q]", array, value) }
	switch domain {
	case "security":
		return []inferredDiscoveryEdge{
			{Name: "reject-enabled-compliant", Left: "identities", Right: "endpoints", LeftPath: path("enabled"), RightPath: path("compliant")},
			{Name: "reject-compliant-active", Left: "endpoints", Right: "device_groups", LeftPath: path("compliant"), RightPath: path("active")},
			{Name: "reject-open-enabled", Left: "alerts", Right: "identities", LeftPath: path("open"), RightPath: path("enabled")},
		}
	case "commerce":
		return []inferredDiscoveryEdge{
			{Name: "reject-customer-warehouse-flags", Left: "customers", Right: "warehouses", LeftPath: path("active"), RightPath: path("enabled")},
			{Name: "reject-approved-express", Left: "orders", Right: "shipments", LeftPath: arrayPath("lines", "approved"), RightPath: path("express")},
			{Name: "reject-express-enabled", Left: "shipments", Right: "warehouses", LeftPath: path("express"), RightPath: path("enabled")},
		}
	case "research":
		return []inferredDiscoveryEdge{
			{Name: "reject-researcher-instrument-flags", Left: "researchers", Right: "instruments", LeftPath: path("active"), RightPath: path("online")},
			{Name: "reject-qc-verified", Left: "studies", Right: "assays", LeftPath: arrayPath("samples", "qc"), RightPath: path("verified")},
			{Name: "reject-verified-online", Left: "assays", Right: "instruments", LeftPath: path("verified"), RightPath: path("online")},
		}
	default:
		return nil
	}
}

func TestReleaseAdversarialCatalogSeedOrder(t *testing.T) {
	core := []string{"a", "b", "c", "d"}
	order, err := inferredCatalogSeedOrder(core, 1000, lateInterleavedPlacementV1)
	if err != nil || len(order) != 1000 {
		t.Fatal(err, len(order))
	}
	for i, position := range []int{750, 875, 937, 999} {
		if order[position] != core[i] {
			t.Fatalf("core %s placed at %d as %s", core[i], position, order[position])
		}
	}
	seen := map[string]bool{}
	for _, collection := range order {
		if seen[collection] {
			t.Fatal("duplicate collection", collection)
		}
		seen[collection] = true
	}
	if len(seen) != 1000 || !seen["archive_995"] {
		t.Fatal("distractor inventory", len(seen), seen["archive_995"])
	}
}

func runReleaseCatalogGrowth(t *testing.T, live, adversarial, concurrent bool) {
	t.Helper()
	if os.Getenv("LAKE_RELEASE_GROWTH") != "1" {
		t.Skip("explicit release catalog-growth qualification only")
	}
	if adversarial && os.Getenv("LAKE_RELEASE_GROWTH_ADVERSARIAL") != "1" {
		t.Skip("explicit adversarial catalog-order qualification only")
	}
	if live && os.Getenv("LAKE_RELEASE_GROWTH_LIVE") != "1" {
		t.Skip("explicit hosted-model catalog-growth qualification only")
	}
	if concurrent && os.Getenv("LAKE_RELEASE_GROWTH_CONCURRENT") != "1" {
		t.Skip("explicit concurrent catalog-growth qualification only")
	}
	collections := releaseGrowthCollections(t)
	domain := os.Getenv("LAKE_RELEASE_GROWTH_DOMAIN")
	if domain != "" && domain != "security" && domain != "commerce" && domain != "research" {
		t.Fatal("LAKE_RELEASE_GROWTH_DOMAIN must be security, commerce, or research")
	}
	fixtures := []struct {
		name, digest string
		raw          []byte
	}{
		{"security", releaseSecuritySHA256, releaseSecurityJSON},
		{"commerce", releaseCommerceSHA256, releaseCommerceJSON},
		{"research", releaseResearchSHA256, releaseResearchJSON},
	}
	for _, item := range fixtures {
		if domain != "" && item.name != domain {
			continue
		}
		if !t.Run(item.name, func(t *testing.T) {
			fixture := loadReleaseFixture(t, item.raw, item.digest)
			prepared := releaseDiscoveryFixture(fixture)
			if !live {
				prepared = releaseRelationshipFixture(fixture)
			}
			if adversarial {
				prepared.CorePlacement = lateInterleavedPlacementV1
				prepared.RejectedEdges = releaseRejectedEdges(item.name)
			}
			prepared.ConcurrentCatalogGrowth = concurrent
			runInferredFixture(t, live, collections, prepared, item.digest)
		}) {
			return
		}
	}
}

// The discovery arm qualifies publication and autonomous relationship readiness
// at the same catalog rung before any provider calls. The release question files
// intentionally contain no reference plans, so this does not pretend to be a
// scripted natural-language compiler gate.
func TestLakeQuestionsReleaseCatalogGrowthDiscovery(t *testing.T) {
	runReleaseCatalogGrowth(t, false, false, false)
}

// The adversarial arm puts all four useful collections in the final quarter of
// enrollment and the last one in the final slot. Boolean/noise pairs must remain
// non-executable while every labelled useful edge meets the same deadline.
func TestLakeQuestionsReleaseCatalogGrowthAdversarialDiscovery(t *testing.T) {
	runReleaseCatalogGrowth(t, false, true, false)
}

// The live arm repeats the identical fixtures and budgets through the configured
// provider. It is deliberately opt-in and separate from the compiler arm so a
// paid run starts only after the selected catalog rung passes deterministically.
func TestLakeQuestionsReleaseCatalogGrowthLive(t *testing.T) {
	runReleaseCatalogGrowth(t, true, false, false)
}

func TestLakeQuestionsReleaseCatalogGrowthAdversarialLive(t *testing.T) {
	runReleaseCatalogGrowth(t, true, true, false)
}

// This arm starts the unchanged two-worker discovery pool before any collection
// is enrolled. It qualifies autonomous relationship readiness while the same
// late/interleaved catalog is still accepting and publishing writes.
func TestLakeQuestionsReleaseCatalogGrowthConcurrentDiscovery(t *testing.T) {
	runReleaseCatalogGrowth(t, false, true, true)
}

// This release-only arm starts with a durable ordinary-candidate backlog, then
// continuously replaces a signal-eligible collection. Passing requires ordinary
// work to finish before the signal producer stops, followed by the unchanged
// autonomous relationship and exact model-free query checks.
func TestLakeQuestionsReleaseLowSignalFairness(t *testing.T) {
	if os.Getenv("LAKE_RELEASE_FAIRNESS") != "1" {
		t.Skip("explicit low-signal fairness qualification only")
	}
	domain := os.Getenv("LAKE_RELEASE_GROWTH_DOMAIN")
	if domain != "" && domain != "security" && domain != "commerce" && domain != "research" {
		t.Fatal("LAKE_RELEASE_GROWTH_DOMAIN must be security, commerce, or research")
	}
	fixtures := []struct {
		name, digest string
		raw          []byte
	}{
		{"security", releaseSecuritySHA256, releaseSecurityJSON},
		{"commerce", releaseCommerceSHA256, releaseCommerceJSON},
		{"research", releaseResearchSHA256, releaseResearchJSON},
	}
	for _, item := range fixtures {
		if domain != "" && domain != item.name {
			continue
		}
		if !t.Run(item.name, func(t *testing.T) {
			fixture := loadReleaseFixture(t, item.raw, item.digest)
			prepared := releaseDiscoveryFixture(fixture)
			prepared.CorePlacement = lateInterleavedPlacementV1
			prepared.RejectedEdges = releaseRejectedEdges(item.name)
			prepared.LowSignalFairness = true
			runInferredFixture(t, false, 100, prepared, item.digest)
		}) {
			return
		}
	}
}
