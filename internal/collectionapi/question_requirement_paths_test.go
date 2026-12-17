package collectionapi

import (
	"fmt"
	"reflect"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestRequirementPathCardsAreBoundedSelfContainedObservedHypotheses(t *testing.T) {
	ref := func(path string, arrays ...string) schemacatalog.Reference {
		return schemacatalog.Reference{Path: []string{path}, ArrayPaths: func() [][]string {
			out := [][]string{}
			for _, array := range arrays {
				out = append(out, []string{array})
			}
			return out
		}(), Type: "string"}
	}
	score := .87
	edges := []discoveryInspectionEdge{
		{ID: "edge0", Revision: 4, Left: "a", Right: "b", Origin: "system_inferred", Score: &score,
			Bindings: []schemacatalog.RelationBinding{{Left: ref("owner", "members"), Right: ref("id")}}},
		{ID: "edge1", Revision: 2, Left: "b", Right: "c",
			Bindings: []schemacatalog.RelationBinding{{Left: ref("machine"), Right: ref("asset")}}},
		{ID: "misleading", Revision: 1, Left: "a", Right: "d",
			Bindings: []schemacatalog.RelationBinding{{Left: ref("planned"), Right: ref("id")}}},
	}
	overviews := map[string]requirementOverview{
		"a": requirementOverview{Collection: "a", Fields: []requirementField{
			{Path: `$["members"]`, Types: []string{"array"}},
			{Path: `$["members"][]["owner"]`, Types: []string{"string"}, Arrays: []string{`$["members"]`}},
			{Path: `$["quotedCost"]`, Types: []string{"number"}, ExactInt64: true},
		}},
		"b": requirementOverview{Collection: "b", Fields: []requirementField{{Path: `$["id"]`, Types: []string{"string"}}, {Path: `$["machine"]`, Types: []string{"string"}}}},
		"c": requirementOverview{Collection: "c", Fields: []requirementField{{Path: `$["asset"]`, Types: []string{"string"}}, {Path: `$["state"]`, Types: []string{"string"}}}},
		"d": requirementOverview{Collection: "d", Fields: []requirementField{{Path: `$["id"]`, Types: []string{"string"}}, {Path: `$["planned"]`, Types: []string{"string"}}}},
		"x": requirementOverview{Collection: "x", Fields: []requirementField{{Path: `$["captureRun"]`, Types: []string{"string"}}}, Descriptions: []QuestionDescription{{ID: "meaning", Text: "Validated observations"}}},
	}
	cards := requirementPathCards("total quoted cost for assets in state ready", nil, edges, []string{"a", "c", "d", "x"}, overviews)
	if len(cards) == 0 || len(cards) > requirementPathCardLimit || !reflect.DeepEqual(cards, requirementPathCards("total quoted cost for assets in state ready", nil, edges, []string{"a", "c", "d", "x"}, overviews)) {
		t.Fatal("unbounded or nondeterministic cards", cards)
	}

	var complete, described bool
	for _, card := range cards {
		nodes := map[string]requirementPathCollection{}
		for _, node := range card.Collections {
			nodes[node.Collection] = node
		}
		if len(nodes) == 3 && nodes["a"].Collection != "" && nodes["b"].Collection != "" && nodes["c"].Collection != "" {
			for _, alt := range card.Alternatives {
				if len(alt) == 2 && alt[0].ID == "edge0" && alt[1].ID == "edge1" {
					complete = reflect.DeepEqual(alt[0], edges[0]) && containsRequirementField(nodes["a"].RelevantFields, `$["quotedCost"]`) &&
						containsRequirementField(nodes["a"].RelevantFields, `$["members"][]["owner"]`) &&
						!containsRequirementField(nodes["a"].RelevantFields, `$["members"]`) &&
						containsRequirementField(nodes["c"].RelevantFields, `$["state"]`)
				}
			}
		}
		if len(nodes) == 1 && nodes["x"].Collection != "" {
			described = len(nodes["x"].Descriptions) == 1
		}
	}
	if !complete || !described {
		t.Fatal("complete path or scoped meaning missing", complete, described, cards)
	}

	oversized := append([]discoveryInspectionEdge(nil), edges...)
	for len(oversized) <= 32 {
		i := len(oversized)
		oversized = append(oversized, discoveryInspectionEdge{ID: fmt.Sprint(i), Left: "a", Right: "b"})
	}
	if requirementPathCards("q", nil, oversized, []string{"a"}, overviews) != nil {
		t.Fatal("oversized observed graph ignored card-work bound")
	}
}

func TestRequirementPathCardsKeepCompetingAlternativesAndAmbiguity(t *testing.T) {
	overviews := map[string]requirementOverview{
		"a": requirementOverview{Collection: "a"}, "b": requirementOverview{Collection: "b"}, "c": requirementOverview{Collection: "c"},
		"x": requirementOverview{Collection: "x"}, "y": requirementOverview{Collection: "y"},
	}
	edges := []discoveryInspectionEdge{}
	for i := 0; i < 6; i++ {
		edges = append(edges, discoveryInspectionEdge{ID: fmt.Sprintf("ab%d", i), Left: "a", Right: "b"})
	}
	edges = append(edges, discoveryInspectionEdge{ID: "bc", Left: "b", Right: "c"})
	cards := requirementPathCards("ambiguous", nil, edges, []string{"a", "c", "x", "y"}, overviews)
	foundPath, x, y := false, false, false
	for _, card := range cards {
		ids := map[string]bool{}
		for _, node := range card.Collections {
			ids[node.Collection] = true
		}
		if len(ids) >= 2 && ids["a"] && ids["b"] {
			foundPath = card.MoreAlternatives && len(card.Alternatives) == 1
		}
		x = x || len(ids) == 1 && ids["x"]
		y = y || len(ids) == 1 && ids["y"]
	}
	if !foundPath || !x || !y {
		t.Fatal("alternatives or indistinguishable singleton populations hidden", cards)
	}
}

func TestRequirementPathCardsPreferDirectNonExcludedSource(t *testing.T) {
	ref := func(path string) schemacatalog.Reference {
		return schemacatalog.Reference{Path: []string{path}, Type: "string"}
	}
	overviews := map[string]requirementOverview{
		"shipments": {Collection: "shipments", Fields: []requirementField{{Path: `$["consigneeCode"]`, Types: []string{"string"}}}},
		"customers": {Collection: "customers", Fields: []requirementField{{Path: `$["customerCode"]`, Types: []string{"string"}}, {Path: `$["marketSegment"]`, Types: []string{"string"}}}},
		"suppliers": {Collection: "suppliers", Fields: []requirementField{{Path: `$["customerCode"]`, Types: []string{"string"}}, {Path: `$["supplierName"]`, Types: []string{"string"}}, {Path: `$["marketSegment"]`, Types: []string{"string"}}}},
	}
	edges := []discoveryInspectionEdge{
		{ID: "customer", Left: "shipments", Right: "customers", Bindings: []schemacatalog.RelationBinding{{Left: ref("consigneeCode"), Right: ref("customerCode")}}},
		{ID: "supplier-detour", Left: "shipments", Right: "suppliers", Bindings: []schemacatalog.RelationBinding{{Left: ref("consigneeCode"), Right: ref("customerCode")}}},
		{ID: "segment", Left: "customers", Right: "suppliers", Bindings: []schemacatalog.RelationBinding{{Left: ref("marketSegment"), Right: ref("marketSegment")}}},
	}
	cards := requirementPathCards("consignments addressed to wholesale customers. Use customer records, not supplier records.", nil, edges, []string{"shipments", "customers", "suppliers"}, overviews)
	if len(cards) == 0 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) != 1 || cards[0].Alternatives[0][0].ID != "customer" {
		t.Fatal("excluded detour outranked direct customer relationship", cards)
	}
}

func TestRequirementPathCardsUseRoleFieldsAndAssociationEvidence(t *testing.T) {
	ref := func(path string, arrays ...string) schemacatalog.Reference {
		out := schemacatalog.Reference{Path: []string{path}, Type: "string"}
		for _, array := range arrays {
			out.ArrayPaths = append(out.ArrayPaths, []string{array})
		}
		return out
	}
	weak, strong := .75, .9
	overviews := map[string]requirementOverview{
		"purchase_orders": {Collection: "purchase_orders", Fields: []requirementField{
			{Path: `$["purchaseOrder"]`, Types: []string{"string"}},
			{Path: `$["materialRequired"]`, Types: []string{"string"}},
			{Path: `$["orderState"]`, Types: []string{"string"}},
			{Path: `$["quotedCost"]`, Types: []string{"number"}, ExactInt64: true},
		}},
		"calibration": {Collection: "calibration", Fields: []requirementField{
			{Path: `$["machineKey"]`, Types: []string{"string"}},
			{Path: `$["calibrationMaterials"][]["grade"]`, Types: []string{"string"}, Arrays: []string{`$["calibrationMaterials"]`}},
			{Path: `$["calibrationMaterials"][]["certified"]`, Types: []string{"boolean"}, Arrays: []string{`$["calibrationMaterials"]`}},
		}},
		"work_orders": {Collection: "work_orders", Fields: []requirementField{
			{Path: `$["workOrder"]`, Types: []string{"string"}},
			{Path: `$["materialRequired"]`, Types: []string{"string"}},
			{Path: `$["orderState"]`, Types: []string{"string"}},
			{Path: `$["quotedCost"]`, Types: []string{"number"}, ExactInt64: true},
		}},
		"certified_machines": {Collection: "certified_machines", Fields: []requirementField{
			{Path: `$["machineKey"]`, Types: []string{"string"}},
			{Path: `$["certifiedMaterials"][]["grade"]`, Types: []string{"string"}, Arrays: []string{`$["certifiedMaterials"]`}},
			{Path: `$["certifiedMaterials"][]["certified"]`, Types: []string{"boolean"}, Arrays: []string{`$["certifiedMaterials"]`}},
		}},
	}
	edges := []discoveryInspectionEdge{
		{ID: "noise", Left: "purchase_orders", Right: "calibration", Score: &weak, Bindings: []schemacatalog.RelationBinding{{Left: ref("materialRequired"), Right: ref("grade", "calibrationMaterials")}}},
		{ID: "wanted", Left: "work_orders", Right: "certified_machines", Score: &strong, Bindings: []schemacatalog.RelationBinding{{Left: ref("materialRequired"), Right: ref("grade", "certifiedMaterials")}}},
	}
	question := "What is the total quoted cost of queued work orders requiring material a machine is certified to process?"
	cards := requirementPathCards(question, nil, edges, []string{"purchase_orders", "calibration", "work_orders", "certified_machines"}, overviews)
	if len(cards) == 0 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) != 1 || cards[0].Alternatives[0][0].ID != "wanted" {
		t.Fatal("earlier noisy population outranked the role-complete stronger path", cards)
	}
}

func TestRequirementPathCardsDoNotLetCopiedNamespaceStrengthOverrideQuestionMeaning(t *testing.T) {
	ref := func(path string) schemacatalog.Reference {
		return schemacatalog.Reference{Path: []string{path}, Type: "string"}
	}
	useful, copied := .72, .999
	overviews := map[string]requirementOverview{
		"opaque-a": {Collection: "opaque-a", Fields: []requirementField{
			{Path: `$["deviceName"]`, Types: []string{"string"}},
			{Path: `$["owner"]`, Types: []string{"string"}},
		}},
		"opaque-b": {Collection: "opaque-b", Fields: []requirementField{
			{Path: `$["userId"]`, Types: []string{"string"}},
			{Path: `$["userDisplayName"]`, Types: []string{"string"}},
		}},
		"opaque-c": {Collection: "opaque-c", Fields: []requirementField{
			{Path: `$["archiveBatch"]`, Types: []string{"string"}},
			{Path: `$["shipmentCode"]`, Types: []string{"string"}},
		}},
		"opaque-d": {Collection: "opaque-d", Fields: []requirementField{
			{Path: `$["legacyBatch"]`, Types: []string{"string"}},
			{Path: `$["shipmentStatus"]`, Types: []string{"string"}},
		}},
	}
	edges := []discoveryInspectionEdge{
		{ID: "device-owner", Left: "opaque-a", Right: "opaque-b", Score: &useful, Bindings: []schemacatalog.RelationBinding{{Left: ref("owner"), Right: ref("userId")}}},
		{ID: "copied-batch-namespace", Left: "opaque-c", Right: "opaque-d", Score: &copied, Bindings: []schemacatalog.RelationBinding{{Left: ref("archiveBatch"), Right: ref("legacyBatch")}}},
	}
	cards := requirementPathCards("Which users own these devices? Return the user display name and device name.", nil, edges, []string{"opaque-a", "opaque-b", "opaque-c", "opaque-d"}, overviews)
	if len(cards) == 0 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) != 1 || cards[0].Alternatives[0][0].ID != "device-owner" {
		t.Fatal("association score overrode question-grounded schema meaning", cards)
	}
}

func TestRequirementPathCardsKeepSufficientDirectPathAheadOfNoisySupersets(t *testing.T) {
	ref := func(path string, arrays ...string) schemacatalog.Reference {
		out := schemacatalog.Reference{Path: []string{path}, Type: "string"}
		for _, array := range arrays {
			out.ArrayPaths = append(out.ArrayPaths, []string{array})
		}
		return out
	}
	score := .9375
	overviews := map[string]requirementOverview{
		"identities": {Collection: "identities", Fields: []requirementField{
			{Path: `$["principalKey"]`, Types: []string{"string"}},
			{Path: `$["displayName"]`, Types: []string{"string"}},
			{Path: `$["region"]`, Types: []string{"string"}},
		}},
		"endpoints": {Collection: "endpoints", Fields: []requirementField{
			{Path: `$["deviceKey"]`, Types: []string{"string"}},
			{Path: `$["ownerRef"]`, Types: []string{"string"}},
			{Path: `$["site"]`, Types: []string{"string"}},
			{Path: `$["software"][]["title"]`, Types: []string{"string"}, Arrays: []string{`$["software"]`}},
			{Path: `$["software"][]["version"]`, Types: []string{"string"}, Arrays: []string{`$["software"]`}},
		}},
		"device_groups": {Collection: "device_groups", Fields: []requirementField{
			{Path: `$["members"][]["deviceRef"]`, Types: []string{"string"}, Arrays: []string{`$["members"]`}},
		}},
		"alerts": {Collection: "alerts", Fields: []requirementField{
			{Path: `$["endpointRef"]`, Types: []string{"string"}},
		}},
	}
	edges := []discoveryInspectionEdge{
		{ID: "site-region", Left: "endpoints", Right: "identities", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("site"), Right: ref("region")}}},
		{ID: "owner", Left: "endpoints", Right: "identities", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("ownerRef"), Right: ref("principalKey")}}},
		{ID: "group-device", Left: "device_groups", Right: "endpoints", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("deviceRef", "members"), Right: ref("deviceKey")}}},
		{ID: "alert-device", Left: "alerts", Right: "endpoints", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("endpointRef"), Right: ref("deviceKey")}}},
		{ID: "alert-group", Left: "alerts", Right: "device_groups", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("endpointRef"), Right: ref("deviceRef", "members")}}},
	}
	question := "Which identities own endpoints containing software whose title is Notepad++ and version is 8.6.2 on the same element?"
	cards := requirementPathCards(question, nil, edges, []string{"identities", "endpoints", "alerts", "device_groups"}, overviews)
	if len(cards) == 0 || len(cards[0].Collections) != 2 || len(cards[0].Alternatives) != 1 ||
		len(cards[0].Alternatives[0]) != 1 || cards[0].Alternatives[0][0].ID != "owner" {
		t.Fatal("sufficient direct owner path did not precede noisy supersets", cards)
	}
}

func TestRequirementPathCardsSelectProviderArrayAndCompoundMeaning(t *testing.T) {
	ref := func(path string, arrays ...string) schemacatalog.Reference {
		out := schemacatalog.Reference{Path: []string{path}, Type: "string"}
		for _, array := range arrays {
			out.ArrayPaths = append(out.ArrayPaths, []string{array})
		}
		return out
	}
	weak, strong := .72, .999

	arrayOverviews := map[string]requirementOverview{
		"groups": {Collection: "groups", Fields: []requirementField{{Path: `$["displayName"]`, Types: []string{"string"}}, {Path: `$["members"][]["id"]`, Types: []string{"string"}, Arrays: []string{`$["members"]`}}}},
		"users":  {Collection: "users", Fields: []requirementField{{Path: `$["id"]`, Types: []string{"string"}}, {Path: `$["displayName"]`, Types: []string{"string"}}, {Path: `$["userPrincipalName"]`, Types: []string{"string"}}}},
		"copies": {Collection: "copies", Fields: []requirementField{{Path: `$["copiedUserKey"]`, Types: []string{"string"}}, {Path: `$["archiveBatch"]`, Types: []string{"string"}}}},
	}
	arrayEdges := []discoveryInspectionEdge{
		{ID: "group-members", Left: "groups", Right: "users", Score: &weak, Mode: schemacatalog.ElementTupleV1, Bindings: []schemacatalog.RelationBinding{{Left: ref("id", "members"), Right: ref("id")}}},
		{ID: "copied-users", Left: "users", Right: "copies", Score: &strong, Bindings: []schemacatalog.RelationBinding{{Left: ref("id"), Right: ref("copiedUserKey")}}},
	}
	arrayCards := requirementPathCards("Return user display names for members of each group and the group display name.", nil, arrayEdges, []string{"groups", "users", "copies"}, arrayOverviews)
	if len(arrayCards) == 0 || len(arrayCards[0].Alternatives) != 1 || len(arrayCards[0].Alternatives[0]) != 1 || arrayCards[0].Alternatives[0][0].ID != "group-members" {
		t.Fatal("strong copied namespace outranked provider array meaning", arrayCards)
	}

	compoundOverviews := map[string]requirementOverview{
		"assets": {Collection: "assets", Fields: []requirementField{{Path: `$["LocalKey"]`, Types: []string{"string"}}, {Path: `$["Region"]`, Types: []string{"string"}}, {Path: `$["AssetName"]`, Types: []string{"string"}}}},
		"refs":   {Collection: "refs", Fields: []requirementField{{Path: `$["ResourceRef"]`, Types: []string{"string"}}, {Path: `$["Location"]`, Types: []string{"string"}}, {Path: `$["ReferenceName"]`, Types: []string{"string"}}}},
	}
	compoundEdges := []discoveryInspectionEdge{
		{ID: "scoped-key", Left: "assets", Right: "refs", Score: &weak, Bindings: []schemacatalog.RelationBinding{{Left: ref("LocalKey"), Right: ref("ResourceRef")}, {Left: ref("Region"), Right: ref("Location")}}},
		{ID: "local-key-only", Left: "assets", Right: "refs", Score: &strong, Bindings: []schemacatalog.RelationBinding{{Left: ref("LocalKey"), Right: ref("ResourceRef")}}},
		{ID: "region-only", Left: "assets", Right: "refs", Score: &strong, Bindings: []schemacatalog.RelationBinding{{Left: ref("Region"), Right: ref("Location")}}},
	}
	compoundCards := requirementPathCards("Return asset and reference names where the local key matches in the same region or location.", nil, compoundEdges, []string{"assets", "refs"}, compoundOverviews)
	if len(compoundCards) == 0 || len(compoundCards[0].Alternatives) != 1 || len(compoundCards[0].Alternatives[0]) != 1 || compoundCards[0].Alternatives[0][0].ID != "scoped-key" || !compoundCards[0].MoreAlternatives {
		t.Fatal("strong partial key outranked question-complete compound relationship", compoundCards)
	}
}

// This selection holdout uses schema families that are absent from the direct
// policy calibration. Statistical authorization deliberately leaves strong copied
// and partial alternatives available; question/schema meaning must select the
// useful edge without treating association score as semantic truth.
func TestDirectPolicyHoldoutQuestionGroundedSelection(t *testing.T) {
	ref := func(path string, arrays ...string) schemacatalog.Reference {
		out := schemacatalog.Reference{Path: []string{path}, Type: "string"}
		for _, array := range arrays {
			out.ArrayPaths = append(out.ArrayPaths, []string{array})
		}
		return out
	}
	weak, copied := .71, .995
	first := func(question string, edges []discoveryInspectionEdge, roots []string, overviews map[string]requirementOverview) string {
		cards := requirementPathCards(question, nil, edges, roots, overviews)
		if len(cards) == 0 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) == 0 {
			t.Fatalf("no complete first path for %q: %+v", question, cards)
		}
		ids := ""
		for _, edge := range cards[0].Alternatives[0] {
			ids += edge.ID + ","
		}
		return ids
	}

	fleet := map[string]requirementOverview{
		"vehicles":    {Collection: "vehicles", Fields: []requirementField{{Path: `$["assignedOperator"]`, Types: []string{"string"}}, {Path: `$["vehicleName"]`, Types: []string{"string"}}}},
		"operators":   {Collection: "operators", Fields: []requirementField{{Path: `$["personKey"]`, Types: []string{"string"}}, {Path: `$["displayName"]`, Types: []string{"string"}}}},
		"ledger_copy": {Collection: "ledger_copy", Fields: []requirementField{{Path: `$["copiedPersonKey"]`, Types: []string{"string"}}, {Path: `$["batchName"]`, Types: []string{"string"}}}},
	}
	fleetEdges := []discoveryInspectionEdge{
		{ID: "fleet-owner", Left: "vehicles", Right: "operators", Score: &weak, Bindings: []schemacatalog.RelationBinding{{Left: ref("assignedOperator"), Right: ref("personKey")}}},
		{ID: "copied-ledger", Left: "operators", Right: "ledger_copy", Score: &copied, Bindings: []schemacatalog.RelationBinding{{Left: ref("personKey"), Right: ref("copiedPersonKey")}}},
	}
	if got := first("Return operator display names for assigned fleet vehicles.", fleetEdges, []string{"vehicles", "operators", "ledger_copy"}, fleet); got != "fleet-owner," {
		t.Fatal("fleet copied namespace selected", got)
	}

	research := map[string]requirementOverview{
		"studies":         {Collection: "studies", Fields: []requirementField{{Path: `$["specimens"][]["sampleRef"]`, Types: []string{"string"}, Arrays: []string{`$["specimens"]`}}, {Path: `$["studyTitle"]`, Types: []string{"string"}}}},
		"samples":         {Collection: "samples", Fields: []requirementField{{Path: `$["sampleKey"]`, Types: []string{"string"}}, {Path: `$["measuredValue"]`, Types: []string{"number"}}}},
		"planned_samples": {Collection: "planned_samples", Fields: []requirementField{{Path: `$["sampleKey"]`, Types: []string{"string"}}, {Path: `$["plannedValue"]`, Types: []string{"number"}}}},
	}
	researchEdges := []discoveryInspectionEdge{
		{ID: "observed-specimens", Left: "studies", Right: "samples", Mode: schemacatalog.ElementTupleV1, Score: &weak, Bindings: []schemacatalog.RelationBinding{{Left: ref("sampleRef", "specimens"), Right: ref("sampleKey")}}},
		{ID: "planned-specimens", Left: "studies", Right: "planned_samples", Mode: schemacatalog.ElementTupleV1, Score: &copied, Bindings: []schemacatalog.RelationBinding{{Left: ref("sampleRef", "specimens"), Right: ref("sampleKey")}}},
	}
	if got := first("Return measured sample values for specimens observed in each study, not planned sample values.", researchEdges, []string{"studies", "samples", "planned_samples"}, research); got != "observed-specimens," {
		t.Fatal("planned research source selected", got)
	}

	logistics := map[string]requirementOverview{
		"shipments":    {Collection: "shipments", Fields: []requirementField{{Path: `$["destinationCode"]`, Types: []string{"string"}}, {Path: `$["freightCost"]`, Types: []string{"number"}}}},
		"ports":        {Collection: "ports", Fields: []requirementField{{Path: `$["portCode"]`, Types: []string{"string"}}, {Path: `$["tradeRegion"]`, Types: []string{"string"}}}},
		"rate_archive": {Collection: "rate_archive", Fields: []requirementField{{Path: `$["legacyPort"]`, Types: []string{"string"}}, {Path: `$["archivedRate"]`, Types: []string{"number"}}}},
	}
	logisticsEdges := []discoveryInspectionEdge{
		{ID: "shipment-port", Left: "shipments", Right: "ports", Score: &weak, Bindings: []schemacatalog.RelationBinding{{Left: ref("destinationCode"), Right: ref("portCode")}}},
		{ID: "copied-port-rate", Left: "ports", Right: "rate_archive", Score: &copied, Bindings: []schemacatalog.RelationBinding{{Left: ref("portCode"), Right: ref("legacyPort")}}},
	}
	if got := first("Sum freight cost for shipments whose destination port is in the coastal trade region.", logisticsEdges, []string{"shipments", "ports", "rate_archive"}, logistics); got != "shipment-port," {
		t.Fatal("logistics archive selected", got)
	}

	warehouse := map[string]requirementOverview{
		"stock": {Collection: "stock", Fields: []requirementField{{Path: `$["binCode"]`, Types: []string{"string"}}, {Path: `$["zone"]`, Types: []string{"string"}}, {Path: `$["quantity"]`, Types: []string{"number"}}}},
		"bins":  {Collection: "bins", Fields: []requirementField{{Path: `$["locationRef"]`, Types: []string{"string"}}, {Path: `$["area"]`, Types: []string{"string"}}, {Path: `$["temperatureClass"]`, Types: []string{"string"}}}},
	}
	warehouseEdges := []discoveryInspectionEdge{
		{ID: "scoped-bin", Left: "stock", Right: "bins", Score: &weak, Bindings: []schemacatalog.RelationBinding{{Left: ref("binCode"), Right: ref("locationRef")}, {Left: ref("zone"), Right: ref("area")}}},
		{ID: "bin-only", Left: "stock", Right: "bins", Score: &copied, Bindings: []schemacatalog.RelationBinding{{Left: ref("binCode"), Right: ref("locationRef")}}},
		{ID: "zone-only", Left: "stock", Right: "bins", Score: &copied, Bindings: []schemacatalog.RelationBinding{{Left: ref("zone"), Right: ref("area")}}},
	}
	if got := first("Return stock quantity joined to the matching bin code in the same zone or area.", warehouseEdges, []string{"stock", "bins"}, warehouse); got != "scoped-bin," {
		t.Fatal("partial warehouse key selected", got)
	}
}

func TestRequirementPathCardsPreferRoleCompleteTwoHopPath(t *testing.T) {
	ref := func(path string, arrays ...string) schemacatalog.Reference {
		out := schemacatalog.Reference{Path: []string{path}, Type: "string"}
		for _, array := range arrays {
			out.ArrayPaths = append(out.ArrayPaths, []string{array})
		}
		return out
	}
	score := .88
	overviews := map[string]requirementOverview{
		"employees": {Collection: "employees", Fields: []requirementField{{Path: `$["subjectKey"]`, Types: []string{"string"}}, {Path: `$["employeeName"]`, Types: []string{"string"}}}},
		"inventory": {Collection: "inventory", Fields: []requirementField{{Path: `$["assetTag"]`, Types: []string{"string"}}, {Path: `$["assignedTo"]`, Types: []string{"string"}}, {Path: `$["hostname"]`, Types: []string{"string"}}}},
		"installs":  {Collection: "installs", Fields: []requirementField{{Path: `$["packageTitle"]`, Types: []string{"string"}}, {Path: `$["release"]`, Types: []string{"string"}}, {Path: `$["observedInstalls"][]["endpointKey"]`, Types: []string{"string"}, Arrays: []string{`$["observedInstalls"]`}}, {Path: `$["observedInstalls"][]["present"]`, Types: []string{"boolean"}, Arrays: []string{`$["observedInstalls"]`}}}},
		"archive":   {Collection: "archive", Fields: []requirementField{{Path: `$["subjectKey"]`, Types: []string{"string"}}, {Path: `$["formerEmployeeName"]`, Types: []string{"string"}}}},
	}
	edges := []discoveryInspectionEdge{
		{ID: "owner", Left: "inventory", Right: "employees", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("assignedTo"), Right: ref("subjectKey")}}},
		{ID: "installed", Left: "inventory", Right: "installs", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("assetTag"), Right: ref("endpointKey", "observedInstalls")}}},
		{ID: "former", Left: "inventory", Right: "archive", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("assignedTo"), Right: ref("subjectKey")}}},
	}
	question := "Return current employee records for people assigned endpoints in observed inventory with InkEdit recorded present in observed installs, not the former employee archive."
	cards := requirementPathCards(question, nil, edges, []string{"employees", "archive", "inventory", "installs"}, overviews)
	if len(cards) == 0 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) != 2 {
		t.Fatal("role-complete two-hop path was not ranked first", cards)
	}
	ids := map[string]bool{}
	for _, edge := range cards[0].Alternatives[0] {
		ids[edge.ID] = true
	}
	if !ids["owner"] || !ids["installed"] || ids["former"] {
		t.Fatal("wrong two-hop path ranked first", cards[0])
	}
}

func TestRequirementPathCardsPreferStrongRoleCompleteThreeHopTree(t *testing.T) {
	ref := func(path string) schemacatalog.Reference {
		return schemacatalog.Reference{Path: []string{path}, Type: "string"}
	}
	weak, strong, stronger := .83, .87, .94
	overviews := map[string]requirementOverview{
		"researchers": {Collection: "researchers", Fields: []requirementField{{Path: `$["researcherKey"]`, Types: []string{"string"}}, {Path: `$["lab"]`, Types: []string{"string"}}}},
		"studies":     {Collection: "studies", Fields: []requirementField{{Path: `$["leadRef"]`, Types: []string{"string"}}, {Path: `$["samples"][]["specimenKey"]`, Types: []string{"string"}, Arrays: []string{`$["samples"]`}}}},
		"assays":      {Collection: "assays", Fields: []requirementField{{Path: `$["specimenRef"]`, Types: []string{"string"}}, {Path: `$["instrumentRef"]`, Types: []string{"string"}}}},
		"instruments": {Collection: "instruments", Fields: []requirementField{{Path: `$["instrumentKey"]`, Types: []string{"string"}}, {Path: `$["room"]`, Types: []string{"string"}}, {Path: `$["online"]`, Types: []string{"boolean"}}}},
	}
	edges := []discoveryInspectionEdge{
		{ID: "instrument-lab-shortcut", Left: "instruments", Right: "researchers", Score: &weak, Bindings: []schemacatalog.RelationBinding{{Left: ref("room"), Right: ref("lab")}}},
		{ID: "study-lead", Left: "studies", Right: "researchers", Score: &stronger, Bindings: []schemacatalog.RelationBinding{{Left: ref("leadRef"), Right: ref("researcherKey")}}},
		{ID: "study-assay", Left: "studies", Right: "assays", Score: &stronger, Bindings: []schemacatalog.RelationBinding{{Left: ref("specimenKey"), Right: ref("specimenRef")}}},
		{ID: "assay-instrument", Left: "assays", Right: "instruments", Score: &strong, Bindings: []schemacatalog.RelationBinding{{Left: ref("instrumentRef"), Right: ref("instrumentKey")}}},
	}
	question := "How many researchers lead a study connected to an assay using an instrument where online is true?"
	cards := requirementPathCards(question, nil, edges, []string{"researchers", "studies", "assays", "instruments"}, overviews)
	if len(cards) == 0 || len(cards[0].Collections) != 4 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) != 3 || !cards[0].MoreAlternatives {
		t.Fatal("complete competing three-hop trees were not grouped", cards)
	}
	selected := map[string]bool{}
	for _, edge := range cards[0].Alternatives[0] {
		selected[edge.ID] = true
	}
	if !selected["study-lead"] || !selected["study-assay"] || !selected["assay-instrument"] || selected["instrument-lab-shortcut"] {
		t.Fatal("weaker shortcut tree outranked complete reference path", cards[0])
	}
}

func TestRequirementPathCardsBuildBoundedSixPopulationReasoningTree(t *testing.T) {
	ref := func(path string) schemacatalog.Reference {
		return schemacatalog.Reference{Path: []string{path}, Type: "string"}
	}
	measured, shortcut := .91, .999
	overviews := map[string]requirementOverview{
		"incidents":    {Collection: "incidents", Fields: []requirementField{{Path: `$["serviceRef"]`, Types: []string{"string"}}, {Path: `$["severity"]`, Types: []string{"string"}}, {Path: `$["region"]`, Types: []string{"string"}}}},
		"services":     {Collection: "services", Fields: []requirementField{{Path: `$["serviceKey"]`, Types: []string{"string"}}, {Path: `$["releaseRef"]`, Types: []string{"string"}}}},
		"releases":     {Collection: "releases", Fields: []requirementField{{Path: `$["releaseKey"]`, Types: []string{"string"}}, {Path: `$["repositoryRef"]`, Types: []string{"string"}}}},
		"repositories": {Collection: "repositories", Fields: []requirementField{{Path: `$["repositoryKey"]`, Types: []string{"string"}}, {Path: `$["ownerTeamRef"]`, Types: []string{"string"}}}},
		"teams":        {Collection: "teams", Fields: []requirementField{{Path: `$["teamKey"]`, Types: []string{"string"}}, {Path: `$["divisionRef"]`, Types: []string{"string"}}}},
		"divisions":    {Collection: "divisions", Fields: []requirementField{{Path: `$["divisionKey"]`, Types: []string{"string"}}, {Path: `$["active"]`, Types: []string{"boolean"}}, {Path: `$["region"]`, Types: []string{"string"}}}},
	}
	edges := []discoveryInspectionEdge{
		{ID: "incident-service", Left: "incidents", Right: "services", Score: &measured, Bindings: []schemacatalog.RelationBinding{{Left: ref("serviceRef"), Right: ref("serviceKey")}}},
		{ID: "service-release", Left: "services", Right: "releases", Score: &measured, Bindings: []schemacatalog.RelationBinding{{Left: ref("releaseRef"), Right: ref("releaseKey")}}},
		{ID: "release-repository", Left: "releases", Right: "repositories", Score: &measured, Bindings: []schemacatalog.RelationBinding{{Left: ref("repositoryRef"), Right: ref("repositoryKey")}}},
		{ID: "repository-team", Left: "repositories", Right: "teams", Score: &measured, Bindings: []schemacatalog.RelationBinding{{Left: ref("ownerTeamRef"), Right: ref("teamKey")}}},
		{ID: "team-division", Left: "teams", Right: "divisions", Score: &measured, Bindings: []schemacatalog.RelationBinding{{Left: ref("divisionRef"), Right: ref("divisionKey")}}},
		// A stronger copied namespace is available but cannot satisfy the five
		// explicitly requested intermediate population roles.
		{ID: "incident-division-shortcut", Left: "incidents", Right: "divisions", Score: &shortcut, Bindings: []schemacatalog.RelationBinding{{Left: ref("region"), Right: ref("region")}}},
	}
	question := "How many critical incidents affect services deployed by releases built from repositories owned by teams in active divisions?"
	cards := requirementPathCards(question, nil, edges, []string{"incidents", "services", "releases", "repositories", "teams", "divisions"}, overviews)
	var complete *requirementPathCard
	for i := range cards {
		if len(cards[i].Collections) == 6 && len(cards[i].Alternatives) == 1 && len(cards[i].Alternatives[0]) == 5 {
			complete = &cards[i]
			break
		}
	}
	if complete == nil {
		t.Fatal("complete six-population reasoning tree was not retained in the bounded shortlist", cards)
	}
	want := map[string]bool{"incident-service": true, "service-release": true, "release-repository": true, "repository-team": true, "team-division": true}
	for _, edge := range complete.Alternatives[0] {
		if !want[edge.ID] {
			t.Fatal("copied shortcut displaced a required semantic hop", edge.ID, complete)
		}
		delete(want, edge.ID)
	}
	if len(want) != 0 {
		t.Fatal("missing required semantic hops", want, complete)
	}
}

func TestResolvedRequirementPathCardsKeepCompleteTwelveCollectionRoute(t *testing.T) {
	overviews := map[string]requirementOverview{}
	path := QuestionRelationPath{}
	relations := []QuestionRelation{}
	for i := 0; i < 12; i++ {
		id := fmt.Sprintf("node%02d", i)
		path.Collections = append(path.Collections, id)
		overviews[id] = requirementOverview{Collection: id, Fields: []requirementField{{Path: `$["id"]`, Types: []string{"string"}}}}
		if i == 0 {
			continue
		}
		edgeID := fmt.Sprintf("edge%02d", i)
		path.Relations = append(path.Relations, discoveryMeaningRef{ID: edgeID, Revision: 2})
		relations = append(relations, QuestionRelation{
			ID: edgeID, Revision: 2,
			Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: fmt.Sprintf("node%02d", i-1)}, Right: schemacatalog.RelationEndpoint{Collection: id}},
			Bindings:   []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"id"}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{"id"}, Type: "string"}}},
		})
	}
	cards := resolvedRequirementPathCards([]QuestionRelationPath{path}, relations, overviews)
	if len(cards) != 1 || len(cards[0].Collections) != 12 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) != 11 {
		t.Fatal("resolved approved path was not preserved as one complete candidate", cards)
	}
	for i, edge := range cards[0].Alternatives[0] {
		if edge.ID != fmt.Sprintf("edge%02d", i+1) || len(edge.Bindings) != 1 {
			t.Fatal("resolved path order or bindings changed", i, edge)
		}
	}
}

func TestLiteralSourceExclusionsDoNotTreatEntityPredicateAsSourceChoice(t *testing.T) {
	if got := literalSourceExclusions("return devices not compliant with policy"); len(got) != 0 {
		t.Fatal("entity predicate treated as a source exclusion", got)
	}
	if got := literalSourceExclusions("Use current records, not the archive or planned sources."); len(got) != 1 {
		t.Fatal("explicit source exclusion missed", got)
	}
}

func TestRequirementPathExclusionsRequirePhraseDiscriminator(t *testing.T) {
	path := &rankedRequirementPath{nodes: []string{"certified"}}
	overviews := map[string]requirementOverview{"certified": {
		Collection: "certified", Fields: []requirementField{{Path: `$["certifiedMaterials"][]`, Types: []string{"string"}}},
	}}
	if got := requirementPathExclusionHits("Use certified material capabilities, not planned materials.", nil, path, overviews); got != 0 {
		t.Fatal("shared entity noun incorrectly matched exclusion phrase", got)
	}
	overviews["certified"] = requirementOverview{Collection: "certified", Fields: []requirementField{{Path: `$["plannedMaterials"][]`, Types: []string{"string"}}}}
	if got := requirementPathExclusionHits("Use certified material capabilities, not planned materials.", nil, path, overviews); got != 1 {
		t.Fatal("planned-material source exclusion missed", got)
	}
}

func TestRequirementPathCardsDoNotTruncateSingletonAmbiguity(t *testing.T) {
	overviews := map[string]requirementOverview{}
	roots := []string{}
	for i := 0; i <= requirementPathCardLimit; i++ {
		id := fmt.Sprintf("source%d", i)
		overviews[id] = requirementOverview{Collection: id}
		roots = append(roots, id)
	}
	if cards := requirementPathCards("ambiguous", nil, nil, roots, overviews); cards != nil {
		t.Fatal("truncated ambiguity was presented as a complete shortlist", cards)
	}
}

func TestRequirementPathCardsKeepConnectedRoutesAmidNoisySingletonMatches(t *testing.T) {
	ref := func(path string, arrays ...string) schemacatalog.Reference {
		out := schemacatalog.Reference{Path: []string{path}, Type: "string"}
		for _, array := range arrays {
			out.ArrayPaths = append(out.ArrayPaths, []string{array})
		}
		return out
	}
	score := .9375
	overviews := map[string]requirementOverview{
		"alerts":        {Collection: "alerts", Fields: []requirementField{{Path: `$["endpointRef"]`, Types: []string{"string"}}, {Path: `$["score"]`, Types: []string{"number"}, ExactInt64: true}}},
		"endpoints":     {Collection: "endpoints", Fields: []requirementField{{Path: `$["deviceKey"]`, Types: []string{"string"}}}},
		"device_groups": {Collection: "device_groups", Fields: []requirementField{{Path: `$["active"]`, Types: []string{"boolean"}}, {Path: `$["members"][]["deviceRef"]`, Types: []string{"string"}, Arrays: []string{`$["members"]`}}}},
	}
	roots := []string{"alerts", "endpoints", "device_groups"}
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("archive_%03d", i)
		overviews[id] = requirementOverview{Collection: id, Fields: []requirementField{{Path: `$["active"]`, Types: []string{"boolean"}}}}
		roots = append(roots, id)
	}
	edges := []discoveryInspectionEdge{
		{ID: "alert-group-shortcut", Left: "alerts", Right: "device_groups", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("endpointRef"), Right: ref("deviceRef", "members")}}},
		{ID: "alert-endpoint", Left: "alerts", Right: "endpoints", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("endpointRef"), Right: ref("deviceKey")}}},
		{ID: "group-endpoint", Left: "device_groups", Right: "endpoints", Score: &score, Bindings: []schemacatalog.RelationBinding{{Left: ref("deviceRef", "members"), Right: ref("deviceKey")}}},
	}
	cards := requirementPathCards("Sum alert score for alerts connected to endpoints that are members of a device group where active is true.", nil, edges, roots, overviews)
	if len(cards) == 0 || len(cards[0].Collections) != 3 || len(cards[0].Alternatives) != 1 || len(cards[0].Alternatives[0]) != 2 {
		t.Fatal("role-complete connected route was not ranked first", cards)
	}
	found := false
	for _, card := range cards {
		if len(card.Collections) == 3 && len(card.Alternatives) == 1 && len(card.Alternatives[0]) == 2 {
			found = true
		}
	}
	if !found {
		t.Fatal("isolated lexical noise erased the connected two-edge route", cards)
	}
}

func containsRequirementField(fields []requirementField, path string) bool {
	for _, field := range fields {
		if field.Path == path {
			return true
		}
	}
	return false
}
