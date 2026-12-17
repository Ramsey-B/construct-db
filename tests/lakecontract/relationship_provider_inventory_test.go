package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type providerInventoryPage struct {
	Provider   string          `json:"provider"`
	Collection string          `json:"collection"`
	Path       []string        `json:"path"`
	Response   json.RawMessage `json:"response"`
}

func providerInventoryItems(raw json.RawMessage, path []string) ([]json.RawMessage, error) {
	if len(path) == 0 {
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, err
		}
		return items, nil
	}
	if path[0] == "*" {
		var parents []json.RawMessage
		if err := json.Unmarshal(raw, &parents); err != nil {
			return nil, err
		}
		out := []json.RawMessage{}
		for _, parent := range parents {
			items, err := providerInventoryItems(parent, path[1:])
			if err != nil {
				return nil, err
			}
			out = append(out, items...)
		}
		return out, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil, err
	}
	next, ok := object[path[0]]
	if !ok {
		return nil, fmt.Errorf("missing provider envelope field %q", path[0])
	}
	return providerInventoryItems(next, path[1:])
}

func providerInventoryCollections(t *testing.T, site string) map[string][]json.RawMessage {
	t.Helper()
	raw, err := os.ReadFile("../architecture/integration_inventory.json")
	if err != nil {
		t.Fatal(err)
	}
	var pack struct {
		Pages []providerInventoryPage `json:"pages"`
	}
	if err := json.Unmarshal([]byte(strings.ReplaceAll(string(raw), "@SITE@", site)), &pack); err != nil {
		t.Fatal(err)
	}
	wanted := map[string]string{
		"crowdstrike/devices":        "crowdstrike_devices",
		"defender/machines":          "defender_machines",
		"defender/softwareInventory": "defender_software",
		"entra/users":                "entra_users",
		"entra/devices":              "entra_devices",
		"entra/groups":               "entra_groups",
		"intune/detectedAppDevices":  "intune_app_devices",
		"intune/managedDevices":      "intune_devices",
		"okta/users":                 "okta_users",
		"aws/instances":              "aws_instances",
		"aws/subnets":                "aws_subnets",
		"aws/scopedAssets":           "aws_scoped_assets",
		"aws/scopedReferences":       "aws_scoped_refs",
	}
	out := map[string][]json.RawMessage{}
	for _, page := range pack.Pages {
		name := wanted[page.Provider+"/"+page.Collection]
		if name == "" {
			continue
		}
		items, err := providerInventoryItems(page.Response, page.Path)
		if err != nil {
			t.Fatal(err)
		}
		out["s"+site[len(site)-1:]+"_"+name] = append(out["s"+site[len(site)-1:]+"_"+name], items...)
	}
	return out
}

func TestProviderOwnerDiscoverySignatures(t *testing.T) {
	collections := providerInventoryCollections(t, "000000")
	profile := func(collection, path string) jsonprofile.DiscoverySignature {
		t.Helper()
		p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}, Slice: "current", Snapshot: "fixture"}, jsonprofile.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		for _, raw := range collections[collection] {
			if err = p.Observe(raw); err != nil {
				t.Fatal(err)
			}
		}
		var fieldID string
		for _, field := range p.Summary().Fields {
			if field.Path == path {
				fieldID = field.ID
				break
			}
		}
		for _, signature := range p.DiscoverySignatures() {
			if signature.FieldID == fieldID {
				return signature
			}
		}
		t.Fatalf("missing discovery signature collection=%s path=%s field=%s", collection, path, fieldID)
		return jsonprofile.DiscoverySignature{}
	}
	owner := profile("s0_intune_devices", `$["userId"]`)
	user := profile("s0_entra_users", `$["id"]`)
	overlap, err := schemacatalog.CompareDiscovery(owner, user)
	if err != nil || !owner.GlobalEligible() || !user.GlobalEligible() || overlap.Matched != 2 || overlap.LeftContainment != 1 || overlap.RightContainment != 1 {
		t.Fatalf("provider owner discovery evidence unavailable owner=%+v user=%+v overlap=%+v err=%v", owner, user, overlap, err)
	}
}

func TestLakeProviderShapedRelationshipNominationAndAccountScope(t *testing.T) {
	runLakeProviderShapedRelationshipNominationAndAccountScope(t, false, "")
}

// TestLakeProviderShapedRelationshipDirectPolicy is the FV4 rollout-candidate
// gate. It intentionally reuses the frozen provider-shaped raw inventory and
// exact answer oracle while changing only the configured statistical authority
// policy. The older synthetic-policy test remains a separate regression so a
// rollout candidate cannot silently redefine its evidence.
func TestLakeProviderShapedRelationshipDirectPolicy(t *testing.T) {
	runLakeProviderShapedRelationshipNominationAndAccountScope(t, false, "../../internal/schemacatalog/policies/direct-association-v2.json")
}

func TestLakeProviderShapedRelationshipDirectPolicyLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeProviderShapedRelationshipNominationAndAccountScope(t, true, "../../internal/schemacatalog/policies/direct-association-v2.json")
}

func TestLakeProviderShapedRelationshipNominationAndAccountScopeLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeProviderShapedRelationshipNominationAndAccountScope(t, true, "")
}

func runLakeProviderShapedRelationshipNominationAndAccountScope(t *testing.T, live bool, rolloutPolicyPath string) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	policyPath := "../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json"
	if rolloutPolicyPath != "" {
		policyPath = rolloutPolicyPath
	}
	b, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if json.Unmarshal(b, &policy) != nil {
		t.Fatal("policy")
	}
	if rolloutPolicyPath == "" {
		policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	}
	if policy.Validate() != nil {
		t.Fatal("policy")
	}
	t.Logf("provider relationship policy=%s version=%s digest=%s", policy.ID, policy.Version, policy.Digest())

	warehouse, db, _, admission, _ := queueFixture(t)
	var lastScriptError string
	scripted := lakeProposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
		var meta collectionapi.QuestionContext
		if err := json.Unmarshal(raw, &meta); err != nil {
			return nil, err
		}
		leftCollection, rightCollection, output := "s0_intune_devices", "s0_entra_users", "s0_intune_devices"
		wantedBindings := 1
		ownerQuestion := true
		compositeQuestion := strings.Contains(meta.Question, "AWS account-A")
		if compositeQuestion {
			ownerQuestion = false
			leftCollection, rightCollection, output = "s0_aws_assets", "s0_aws_refs", "s0_aws_assets"
		} else if strings.Contains(meta.Question, "Azure subscription-A") {
			compositeQuestion = true
			ownerQuestion = false
			leftCollection, rightCollection, output = "s0_azure_assets", "s0_azure_refs", "s0_azure_assets"
		} else if strings.Contains(meta.Question, "GCP project-A") {
			compositeQuestion = true
			ownerQuestion = false
			leftCollection, rightCollection, output = "s0_gcp_assets", "s0_gcp_refs", "s0_gcp_assets"
		} else if strings.Contains(meta.Question, "Entra group members") {
			ownerQuestion = false
			leftCollection, rightCollection, output = "s0_entra_groups", "s0_entra_users", "s0_entra_users"
		} else if strings.Contains(meta.Question, "AWS instances share an availability zone") {
			ownerQuestion = false
			leftCollection, rightCollection, output = "s0_aws_instances", "s0_aws_subnets", "s0_aws_instances"
		} else if strings.Contains(meta.Question, "scoped AWS assets") {
			ownerQuestion = false
			wantedBindings = 2
			leftCollection, rightCollection, output = "s0_aws_scoped_assets", "s0_aws_scoped_refs", "s0_aws_scoped_assets"
		}
		matches := []collectionapi.QuestionRelation{}
		for _, relation := range meta.Relations {
			endpoints := map[string]bool{relation.Definition.Left.Collection: true, relation.Definition.Right.Collection: true}
			if endpoints[leftCollection] && endpoints[rightCollection] && len(relation.Bindings) == wantedBindings {
				matches = append(matches, relation)
			}
		}
		if len(matches) != 1 {
			offered, _ := json.Marshal(meta.Relations)
			lastScriptError = fmt.Sprintf("wanted one provider relation between %s and %s, got %d; offered=%s", leftCollection, rightCollection, len(matches), offered)
			return nil, errors.New(lastScriptError)
		}
		ownerField := ""
		if ownerQuestion {
			for _, collection := range meta.Collections {
				if collection.Collection != "s0_intune_devices" {
					continue
				}
				for _, field := range collection.Fields {
					if field.Path == `$["userId"]` {
						ownerField = field.ID
					}
				}
			}
			if ownerField == "" {
				return nil, errors.New("provider owner field missing from question context")
			}
		}
		// The model chooses the output entity once. Go roots the undirected join
		// tree at that output instead of asking for the same choice twice. Keep
		// the redundant-but-valid non-null branch selected by the corrected live
		// trial as a regression for exact execution and replay.
		plan := map[string]any{
			"version": queryspec.JoinTreeV1, "output": output, "mode": "count",
			"relations": []string{matches[0].ID}, "sum_field": "", "group_by": []string{},
			"predicates": []queryspec.Predicate{}, "any_of": []queryspec.FilterBranch{},
		}
		if ownerQuestion {
			plan["any_of"] = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{{Side: "s0_intune_devices", Field: ownerField, Op: queryspec.OpNotNull}}}}
		}
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
	})
	var planner collectionapi.ModelProvider = scripted
	var lastProposal []byte
	if live {
		provider, err := modelwire.FromEnv(os.Getenv)
		if err != nil || provider == nil {
			t.Fatal("configured model required", err)
		}
		defer provider.Client().CloseIdleConnections()
		usage := &questionUsageTransport{base: provider.Client().Transport}
		provider.Client().Transport = usage
		defer func() { t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output) }()
		planner = lakeProposalFunc(func(ctx context.Context, instructions string, raw []byte, schema map[string]any) ([]byte, error) {
			proposal, err := provider.ProposeStructured(ctx, instructions, raw, schema)
			lastProposal = append([]byte(nil), proposal...)
			if os.Getenv("LAKE_LOG_MODEL_PROPOSALS") == "1" {
				t.Logf("provider model proposal=%s error=%v", proposal, err)
			}
			return proposal, err
		})
		t.Logf("real-model provider=%s model=%s prompt=%s suite=provider-relationship-v1", provider.PublicConfig().Backend, provider.PublicConfig().Model, collectionapi.QuestionVersion)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy, planner: planner}
	for _, site := range []string{"0", "1"} {
		h.automaticScopes = append(h.automaticScopes,
			schemacatalog.IdentityScope{Tenant: "acceptance-primary", ID: "site-" + site + "-user-id", Members: []schemacatalog.IdentityMember{
				{Collection: "s" + site + "_intune_devices", Path: []string{"userId"}, Type: "string"},
				{Collection: "s" + site + "_entra_users", Path: []string{"id"}, Type: "string"},
				{Collection: "s" + site + "_entra_groups", ArrayPaths: [][]string{{"members"}}, Path: []string{"id"}, Type: "string"},
			}},
			schemacatalog.IdentityScope{Tenant: "acceptance-primary", ID: "site-" + site + "-device-id", Members: []schemacatalog.IdentityMember{
				{Collection: "s" + site + "_intune_devices", Path: []string{"azureADDeviceId"}, Type: "string"},
				{Collection: "s" + site + "_entra_devices", Path: []string{"deviceId"}, Type: "string"},
				{Collection: "s" + site + "_defender_machines", Path: []string{"aadDeviceId"}, Type: "string"},
			}},
			schemacatalog.IdentityScope{Tenant: "acceptance-primary", ID: "site-" + site + "-login", Members: []schemacatalog.IdentityMember{
				{Collection: "s" + site + "_okta_users", Path: []string{"profile", "login"}, Type: "string"},
				{Collection: "s" + site + "_entra_users", Path: []string{"userPrincipalName"}, Type: "string"},
			}},
			schemacatalog.IdentityScope{Tenant: "acceptance-primary", ID: "site-" + site + "-serial", Members: []schemacatalog.IdentityMember{
				{Collection: "s" + site + "_intune_devices", Path: []string{"serialNumber"}, Type: "string"},
				{Collection: "s" + site + "_crowdstrike_devices", Path: []string{"serial_number"}, Type: "string"},
			}},
			schemacatalog.IdentityScope{Tenant: "acceptance-primary", ID: "site-" + site + "-defender-machine", Members: []schemacatalog.IdentityMember{
				{Collection: "s" + site + "_defender_machines", Path: []string{"id"}, Type: "string"},
				{Collection: "s" + site + "_defender_software", Path: []string{"deviceId"}, Type: "string"},
			}},
			schemacatalog.IdentityScope{Tenant: "acceptance-primary", ID: "site-" + site + "-managed-device", Members: []schemacatalog.IdentityMember{
				{Collection: "s" + site + "_intune_devices", Path: []string{"id"}, Type: "string"},
				{Collection: "s" + site + "_intune_app_devices", Path: []string{"id"}, Type: "string"},
			}},
		)
	}
	h.open()
	defer h.close()

	collections := map[string][]json.RawMessage{}
	for _, site := range []string{"000000", "000001"} {
		for name, records := range providerInventoryCollections(t, site) {
			collections[name] = append(collections[name], records...)
		}
	}
	for site, account := range map[string]string{"0": "111111111111", "1": "222222222222"} {
		for i := 0; i < 3; i++ {
			shared := fmt.Sprintf("shared-%d", i)
			collections["s"+site+"_aws_assets"] = append(collections["s"+site+"_aws_assets"], json.RawMessage(fmt.Sprintf(`{"arn":"arn:aws:ec2:us-east-1:%s:instance/i-%d","localId":%q}`, account, i, shared)))
			collections["s"+site+"_aws_refs"] = append(collections["s"+site+"_aws_refs"], json.RawMessage(fmt.Sprintf(`{"resourceArn":"arn:aws:ssm:us-east-1:%s:managed-instance/mi-%d","assetRef":%q}`, account, i, shared)))
		}
	}
	for site, subscription := range map[string]string{"0": "12345678-abcd-9876-abcd-abcdef012345", "1": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"} {
		for i := 0; i < 3; i++ {
			shared := fmt.Sprintf("azure-shared-%d", i)
			collections["s"+site+"_azure_assets"] = append(collections["s"+site+"_azure_assets"], json.RawMessage(fmt.Sprintf(`{"resourceId":"/subscriptions/%s/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/vm-%d","localId":%q}`, subscription, i, shared)))
			collections["s"+site+"_azure_refs"] = append(collections["s"+site+"_azure_refs"], json.RawMessage(fmt.Sprintf(`{"scope":"/subscriptions/%s/resourceGroups/rg/providers/Microsoft.Insights/components/ref-%d","assetRef":%q}`, subscription, i, shared)))
		}
	}
	for site, project := range map[string]string{"0": "alpha-project", "1": "beta-project"} {
		for i := 0; i < 3; i++ {
			shared := fmt.Sprintf("gcp-shared-%d", i)
			collections["s"+site+"_gcp_assets"] = append(collections["s"+site+"_gcp_assets"], json.RawMessage(fmt.Sprintf(`{"fullResourceName":"//compute.googleapis.com/projects/%s/zones/us-central1-a/instances/vm-%d","localId":%q}`, project, i, shared)))
			collections["s"+site+"_gcp_refs"] = append(collections["s"+site+"_gcp_refs"], json.RawMessage(fmt.Sprintf(`{"parent":"projects/%s/locations/global","assetRef":%q}`, project, shared)))
		}
	}
	for i := 0; i < 3; i++ {
		shared := fmt.Sprintf("azure-unknown-%d", i)
		resourceID := fmt.Sprintf("/subscriptions/12345678-abcd-9876-abcd-abcdef012345/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/vm-%d", i)
		if i == 2 {
			resourceID = "/subscriptions/not-a-uuid/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/vm-2"
		}
		collections["control_azure_mixed_assets"] = append(collections["control_azure_mixed_assets"], json.RawMessage(fmt.Sprintf(`{"resourceId":%q,"localId":%q}`, resourceID, shared)))
		collections["control_azure_mixed_refs"] = append(collections["control_azure_mixed_refs"], json.RawMessage(fmt.Sprintf(`{"scope":"/subscriptions/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/resourceGroups/rg/providers/Microsoft.Insights/components/ref-%d","assetRef":%q}`, i, shared)))

		gcpShared := fmt.Sprintf("gcp-unknown-%d", i)
		if i == 2 {
			collections["control_gcp_partial_assets"] = append(collections["control_gcp_partial_assets"], json.RawMessage(fmt.Sprintf(`{"localId":%q}`, gcpShared)))
		} else {
			collections["control_gcp_partial_assets"] = append(collections["control_gcp_partial_assets"], json.RawMessage(fmt.Sprintf(`{"fullResourceName":"//compute.googleapis.com/projects/alpha-project/zones/us-central1-a/instances/vm-%d","localId":%q}`, i, gcpShared)))
		}
		collections["control_gcp_partial_refs"] = append(collections["control_gcp_partial_refs"], json.RawMessage(fmt.Sprintf(`{"parent":"projects/beta-project/locations/global","assetRef":%q}`, gcpShared)))
	}
	schemas := map[string]collectionapi.Schema{}
	fieldIDs := map[string]map[string]string{}
	names := make([]string, 0, len(collections))
	for name := range collections {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		records := collections[name]
		receipts := make([]collectionapi.After, 0, len(records))
		for i, raw := range records {
			m := h.write("primary", name, fmt.Sprint(i), string(raw), false)
			receipts = append(receipts, collectionapi.After{RecordID: m.id, OperationID: m.op})
		}
		schemas[name] = h.ready("primary", name, receipts)
		fieldIDs[name] = map[string]string{}
		for _, field := range h.fields("primary", name, schemas[name]) {
			fieldIDs[name][field.Path] = field.ID
		}
	}

	type target struct {
		name, left, leftPath, right, rightPath, state string
	}
	targets := []target{}
	for _, site := range []string{"0", "1"} {
		targets = append(targets,
			target{"site-" + site + "-owner", "s" + site + "_intune_devices", `$["userId"]`, "s" + site + "_entra_users", `$["id"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-device", "s" + site + "_intune_devices", `$["azureADDeviceId"]`, "s" + site + "_entra_devices", `$["deviceId"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-login", "s" + site + "_okta_users", `$["profile"]["login"]`, "s" + site + "_entra_users", `$["userPrincipalName"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-serial", "s" + site + "_intune_devices", `$["serialNumber"]`, "s" + site + "_crowdstrike_devices", `$["serial_number"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-defender-device", "s" + site + "_intune_devices", `$["azureADDeviceId"]`, "s" + site + "_defender_machines", `$["aadDeviceId"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-defender-software", "s" + site + "_defender_machines", `$["id"]`, "s" + site + "_defender_software", `$["deviceId"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-app-membership", "s" + site + "_intune_devices", `$["id"]`, "s" + site + "_intune_app_devices", `$["id"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-group-member", "s" + site + "_entra_groups", `$["members"][]["id"]`, "s" + site + "_entra_users", `$["id"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-availability-zone", "s" + site + "_aws_instances", `$["Placement"]["AvailabilityZone"]`, "s" + site + "_aws_subnets", `$["AvailabilityZone"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-scoped-local-partial", "s" + site + "_aws_scoped_assets", `$["LocalKey"]`, "s" + site + "_aws_scoped_refs", `$["ResourceRef"]`, schemacatalog.AutomaticInferredState},
			target{"site-" + site + "-scoped-region-partial", "s" + site + "_aws_scoped_assets", `$["Region"]`, "s" + site + "_aws_scoped_refs", `$["Location"]`, schemacatalog.AutomaticInferredState},
		)
	}
	targets = append(targets,
		target{"cross-account-owner", "s0_intune_devices", `$["userId"]`, "s1_entra_users", `$["id"]`, schemacatalog.AutomaticInternal},
		target{"cross-account-user-namespace", "s0_entra_users", `$["id"]`, "s1_entra_users", `$["id"]`, schemacatalog.AutomaticInternal},
		// This copied provider namespace has no host identity scope. Its complete
		// per-collection cid domains must supply the conflicting source context.
		target{"unasserted-cross-account-crowdstrike-device", "s0_crowdstrike_devices", `$["device_id"]`, "s1_crowdstrike_devices", `$["device_id"]`, schemacatalog.AutomaticInternal},
		target{"site-0-aws-local", "s0_aws_assets", `$["localId"]`, "s0_aws_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
		target{"site-1-aws-local", "s1_aws_assets", `$["localId"]`, "s1_aws_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
		target{"cross-account-aws-0-to-1", "s0_aws_assets", `$["localId"]`, "s1_aws_refs", `$["assetRef"]`, schemacatalog.AutomaticInternal},
		target{"cross-account-aws-1-to-0", "s1_aws_assets", `$["localId"]`, "s0_aws_refs", `$["assetRef"]`, schemacatalog.AutomaticInternal},
		target{"site-0-azure-local", "s0_azure_assets", `$["localId"]`, "s0_azure_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
		target{"site-1-azure-local", "s1_azure_assets", `$["localId"]`, "s1_azure_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
		target{"cross-subscription-azure-0-to-1", "s0_azure_assets", `$["localId"]`, "s1_azure_refs", `$["assetRef"]`, schemacatalog.AutomaticInternal},
		target{"cross-subscription-azure-1-to-0", "s1_azure_assets", `$["localId"]`, "s0_azure_refs", `$["assetRef"]`, schemacatalog.AutomaticInternal},
		target{"site-0-gcp-local", "s0_gcp_assets", `$["localId"]`, "s0_gcp_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
		target{"site-1-gcp-local", "s1_gcp_assets", `$["localId"]`, "s1_gcp_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
		target{"cross-project-gcp-0-to-1", "s0_gcp_assets", `$["localId"]`, "s1_gcp_refs", `$["assetRef"]`, schemacatalog.AutomaticInternal},
		target{"cross-project-gcp-1-to-0", "s1_gcp_assets", `$["localId"]`, "s0_gcp_refs", `$["assetRef"]`, schemacatalog.AutomaticInternal},
		target{"mixed-azure-provenance-unknown", "control_azure_mixed_assets", `$["localId"]`, "control_azure_mixed_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
		target{"partial-gcp-provenance-unknown", "control_gcp_partial_assets", `$["localId"]`, "control_gcp_partial_refs", `$["assetRef"]`, schemacatalog.AutomaticInferredState},
	)

	ids := make([]string, len(targets))
	intendedDirect := map[string]bool{}
	for i, target := range targets {
		leftID, rightID := fieldIDs[target.left][target.leftPath], fieldIDs[target.right][target.rightPath]
		if leftID == "" || rightID == "" {
			t.Fatal("provider field missing", target, leftID, rightID)
		}
		definition := schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: target.left, Generation: schemas[target.left].Generation},
			Right: schemacatalog.RelationEndpoint{Collection: target.right, Generation: schemas[target.right].Generation},
			Pairs: []schemacatalog.RelationPair{{Left: leftID, Right: rightID, Type: "string"}},
		}
		if strings.Contains(target.leftPath, "[]") || strings.Contains(target.rightPath, "[]") {
			definition.KeyMode = schemacatalog.ElementTupleV1
		}
		ids[i], err = schemacatalog.AutomaticRelationshipID("acceptance-primary", schemacatalog.AutomaticRelationshipEvidence{Kind: schemacatalog.AutomaticDirect, Definition: definition})
		if err != nil {
			t.Fatal(err)
		}
		intendedDirect[ids[i]] = target.state == schemacatalog.AutomaticInferredState
	}

	// Measure retrieval before the worker starts. This separates a bounded-index
	// recall loss from queue/validation failures and makes the FV4 candidate
	// metric observable even when a later stage cannot complete.
	candidatePresent := func(page schemacatalog.RelationshipPage, leftCollection, leftField, rightCollection, rightField string) bool {
		for _, candidate := range page.Candidates {
			forward := candidate.Left.Collection == leftCollection && candidate.Left.FieldID == leftField &&
				candidate.Right.Collection == rightCollection && candidate.Right.FieldID == rightField
			reverse := candidate.Left.Collection == rightCollection && candidate.Left.FieldID == rightField &&
				candidate.Right.Collection == leftCollection && candidate.Right.FieldID == leftField
			if forward || reverse {
				return true
			}
		}
		return false
	}
	retrieved := 0
	retrievalMissing := []string{}
	for _, target := range targets {
		leftField, rightField := fieldIDs[target.left][target.leftPath], fieldIDs[target.right][target.rightPath]
		leftPage, leftErr := h.repo.Relationships(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: target.left}, leftField, schemacatalog.RelationshipSearch{Generation: schemas[target.left].Generation, Limit: 32})
		rightPage, rightErr := h.repo.Relationships(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: target.right}, rightField, schemacatalog.RelationshipSearch{Generation: schemas[target.right].Generation, Limit: 32})
		if leftErr != nil || rightErr != nil {
			t.Fatalf("provider candidate retrieval %s left_err=%v right_err=%v", target.name, leftErr, rightErr)
		}
		if candidatePresent(leftPage, target.left, leftField, target.right, rightField) || candidatePresent(rightPage, target.left, leftField, target.right, rightField) {
			retrieved++
			continue
		}
		retrievalMissing = append(retrievalMissing, fmt.Sprintf("%s:left(count=%d truncated=%t):right(count=%d truncated=%t)", target.name, len(leftPage.Candidates), leftPage.Truncated, len(rightPage.Candidates), rightPage.Truncated))
	}
	t.Logf("provider candidate retrieval recall=%d/%d missing=%v", retrieved, len(targets), retrievalMissing)
	if len(retrievalMissing) > 0 {
		t.Fatalf("provider candidate retrieval lost expected relationships: %v", retrievalMissing)
	}

	handlers, closeRelationshipReader, err := h.ports.BackgroundAutomationHandlers(h.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeRelationshipReader(); err != nil {
			t.Error(err)
		}
	}()
	runner := backgroundwork.Runner{Store: h.repo, Handlers: handlers, Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 256, OutputBytes: 256 << 10}, Lease: time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond, CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("relationship runner did not stop")
		}
	}()

	resolved := map[string]schemacatalog.AutomaticRelationshipRecord{}
	observed := map[string]schemacatalog.AutomaticRelationshipRecord{}
	directStarted := time.Now()
	var firstUsableDirect time.Duration
	// The provider fixture deliberately profiles and compares fourteen collections
	// per account under a 2-CPU/2-GiB test cgroup. Keep the wait finite but allow
	// the background fairness scheduler to visit the tail collection pair.
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) && len(resolved) != len(targets) {
		for start := 0; start < len(ids); start += 32 {
			end := min(start+32, len(ids))
			records, err := h.repo.GetAutomaticRelationships(context.Background(), "acceptance-primary", ids[start:end])
			if err != nil {
				t.Fatal(err)
			}
			for _, record := range records {
				observed[record.ID] = record
				if record.State != "candidate" {
					resolved[record.ID] = record
					if firstUsableDirect == 0 && intendedDirect[record.ID] && record.State == schemacatalog.AutomaticInferredState {
						firstUsableDirect = time.Since(directStarted)
					}
				}
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if len(resolved) != len(targets) {
		missing := []string{}
		for i, target := range targets {
			if resolved[ids[i]].ID == "" {
				record := observed[ids[i]]
				missing = append(missing, target.name+":"+record.State+":"+strings.Join(record.Decision.Reasons, ","))
				leftPage, leftErr := h.repo.Relationships(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: target.left}, fieldIDs[target.left][target.leftPath], schemacatalog.RelationshipSearch{Generation: schemas[target.left].Generation, Limit: 32})
				rightPage, rightErr := h.repo.Relationships(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: target.right}, fieldIDs[target.right][target.rightPath], schemacatalog.RelationshipSearch{Generation: schemas[target.right].Generation, Limit: 32})
				t.Logf("missing provider relationship=%s left_candidates=%d left_truncated=%t left_err=%v right_candidates=%d right_truncated=%t right_err=%v", target.name, len(leftPage.Candidates), leftPage.Truncated, leftErr, len(rightPage.Candidates), rightPage.Truncated, rightErr)
			}
		}
		t.Fatal("provider relationships did not resolve", len(resolved), len(targets), missing)
	}
	directElapsed := time.Since(directStarted)
	for i, target := range targets {
		record := resolved[ids[i]]
		if record.State != target.state {
			t.Fatal("provider relationship state", target.name, record.State, record.Decision)
		}
		if target.state == schemacatalog.AutomaticInternal {
			if record.Evidence.Features == nil {
				t.Fatal("cross-account context missing", target.name, record.Evidence.Features)
			}
			if target.name == "unasserted-cross-account-crowdstrike-device" || strings.HasPrefix(target.name, "cross-account-aws-") || strings.HasPrefix(target.name, "cross-subscription-azure-") || strings.HasPrefix(target.name, "cross-project-gcp-") {
				if record.Evidence.Features.SourceContext == nil || record.Evidence.Features.SourceContext.Status != "conflict" {
					t.Fatal("inferred source context missing", target.name, record.Evidence.Features)
				}
			} else if record.Evidence.Features.IdentityContext == nil || record.Evidence.Features.IdentityContext.Status != "conflict" {
				t.Fatal("host identity context missing", target.name, record.Evidence.Features)
			}
		} else {
			if record.Evidence.Inference == nil || !record.Evidence.Inference.Valid() {
				t.Fatal("provider inferred evidence missing", target.name, record)
			}
			if strings.HasSuffix(target.name, "provenance-unknown") && (record.Evidence.Features == nil || record.Evidence.Features.SourceContext == nil || record.Evidence.Features.SourceContext.Status != "unknown") {
				t.Fatal("malformed or partial provenance became source authority", target.name, record.Evidence.Features)
			}
		}
	}
	// The scalar LocalKey/ResourceRef and Region/Location associations remain
	// executable statistical evidence, but neither one identifies a scoped
	// record. The autonomous background lane must discover the second component
	// from persisted profiles and validate the complete tuple against protected
	// bucket cuts. These endpoints independently preserve inspectability; they do
	// not trigger or authorize the background result.
	scopedLeft, scopedRight := "s0_aws_scoped_assets", "s0_aws_scoped_refs"
	compoundBase := schemacatalog.RelationDefinition{
		Left:  schemacatalog.RelationEndpoint{Collection: scopedLeft, Generation: schemas[scopedLeft].Generation},
		Right: schemacatalog.RelationEndpoint{Collection: scopedRight, Generation: schemas[scopedRight].Generation},
		Pairs: []schemacatalog.RelationPair{{Left: fieldIDs[scopedLeft][`$["LocalKey"]`], Right: fieldIDs[scopedRight][`$["ResourceRef"]`], Type: "string"}},
	}
	b = h.expect("primary", scopedLeft, "POST", "/relationships/suggest", map[string]any{"definition": compoundBase}, "", 200)
	var compoundSuggestions schemacatalog.CompoundSuggestions
	if json.Unmarshal(b, &compoundSuggestions) != nil || compoundSuggestions.Truncated || compoundSuggestions.EligibleComponents != 1 || len(compoundSuggestions.Extensions) != 1 || len(compoundSuggestions.Extensions[0]) != 1 {
		t.Fatal("provider scoped compound suggestion", string(b))
	}
	wantScopePair := schemacatalog.RelationPair{Left: fieldIDs[scopedLeft][`$["Region"]`], Right: fieldIDs[scopedRight][`$["Location"]`], Type: "string"}
	if compoundSuggestions.Extensions[0][0] != wantScopePair {
		t.Fatal("provider scoped compound extension changed", compoundSuggestions)
	}
	b = h.expect("primary", scopedLeft, "POST", "/relationships/refine", collectionapi.RelationshipRefinementRequest{Base: collectionapi.RelationshipValidationRequest{Definition: compoundBase}, Discover: true}, "", 200)
	var compoundRefinement collectionapi.RelationshipRefinement
	if json.Unmarshal(b, &compoundRefinement) != nil || compoundRefinement.Discovery == nil {
		t.Fatal("provider scoped compound refinement", string(b))
	}
	var compoundDefinition schemacatalog.RelationDefinition
	for _, candidate := range compoundRefinement.Candidates {
		if len(candidate.Validation.Definition.Pairs) == 2 && candidate.Comparison.LeftImproved && candidate.Comparison.RightImproved && candidate.Validation.Assessment.LeftToRight && candidate.Validation.Assessment.RightToLeft {
			compoundDefinition = candidate.Validation.Definition
			break
		}
	}
	if len(compoundDefinition.Pairs) != 2 {
		t.Fatal("provider scoped compound did not reduce ambiguity in both directions", string(b))
	}
	sort.Slice(compoundDefinition.Pairs, func(i, j int) bool {
		if compoundDefinition.Pairs[i].Left != compoundDefinition.Pairs[j].Left {
			return compoundDefinition.Pairs[i].Left < compoundDefinition.Pairs[j].Left
		}
		return compoundDefinition.Pairs[i].Right < compoundDefinition.Pairs[j].Right
	})
	compoundID, err := schemacatalog.AutomaticRelationshipID("acceptance-primary", schemacatalog.AutomaticRelationshipEvidence{Kind: schemacatalog.AutomaticDirect, Definition: compoundDefinition})
	if err != nil {
		t.Fatal(err)
	}
	var compoundRecord schemacatalog.AutomaticRelationshipRecord
	compoundDeadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(compoundDeadline) {
		records, getErr := h.repo.GetAutomaticRelationships(context.Background(), "acceptance-primary", []string{compoundID})
		if getErr != nil {
			t.Fatal(getErr)
		}
		if len(records) == 1 && records[0].State != "candidate" {
			compoundRecord = records[0]
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if compoundRecord.State != schemacatalog.AutomaticInferredState || len(compoundRecord.Bindings) != 2 || compoundRecord.Evidence.Refinement == nil || compoundRecord.Evidence.Inference == nil || compoundRecord.Evidence.Inference.Version != schemacatalog.CompoundInferredRelationshipVersion || !compoundRecord.Evidence.Inference.Valid() {
		t.Fatal("provider scoped compound was not autonomously inferred from exact refinement", compoundRecord)
	}
	parent := resolved[compoundRecord.Evidence.Refinement.ParentRelationship]
	if parent.ID == "" || !compoundRecord.UpdatedAt.After(parent.UpdatedAt) {
		t.Fatal("compound enrichment did not follow its executable direct parent", parent, compoundRecord.UpdatedAt)
	}
	t.Logf("relationship readiness first_usable_direct=%s all_expected_direct=%s compound_total=%s compound_after_parent=%s", firstUsableDirect, directElapsed, time.Since(directStarted), compoundRecord.UpdatedAt.Sub(parent.UpdatedAt))
	b = h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{
		Question: "How many site-zero Intune devices are connected to an Entra user?",
		Scope: []collectionapi.QuestionScope{
			{Collection: "s0_intune_devices"},
			{Collection: "s0_entra_users"},
			{Collection: "s0_entra_devices"},
			{Collection: "s0_okta_users"},
		},
		Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20},
	}, 200)
	var answer collectionapi.QuestionResult
	if json.Unmarshal(b, &answer) != nil {
		t.Fatal("provider answer decode", string(b))
	}

	byName := map[string]schemacatalog.AutomaticRelationshipRecord{}
	for i, target := range targets {
		byName[target.name] = resolved[ids[i]]
	}
	selected := map[string]bool{}
	for _, relationship := range answer.SelectedRelationships {
		selected[relationship.ID] = true
	}
	evaluation, err := schemacatalog.EvaluateRelationshipPipeline("acceptance-primary", policy, []schemacatalog.RelationshipEvaluationCase{
		{ID: "provider-owner", Family: "provider-identity", SelectionSet: "owner-question", Candidate: true, Useful: true, Preferred: true, Selected: selected[ids[0]], Evidence: byName["site-0-owner"].Evidence},
		{ID: "provider-device", Family: "provider-identity", SelectionSet: "owner-question", Candidate: true, Useful: true, Selected: selected[ids[1]], Evidence: byName["site-0-device"].Evidence},
		{ID: "provider-login", Family: "provider-identity", SelectionSet: "owner-question", Candidate: true, Useful: true, Selected: selected[ids[2]], Evidence: byName["site-0-login"].Evidence},
		{ID: "scoped-cross-account", Family: "provider-identity", Candidate: true, Useful: false, Evidence: byName["cross-account-owner"].Evidence},
		{ID: "unasserted-cross-account", Family: "provider-identity", Candidate: true, Useful: false, Evidence: byName["unasserted-cross-account-crowdstrike-device"].Evidence},
	})
	if err != nil {
		t.Fatal(err)
	}
	if evaluation.Candidate.TruePositive != 3 || evaluation.Candidate.FalsePositive != 2 ||
		evaluation.Authorization.TruePositive != 3 || evaluation.Authorization.TrueNegative != 2 || evaluation.Authorization.FalsePositive != 0 ||
		evaluation.Selection.TruePositive != 1 || evaluation.Selection.TrueNegative != 2 || evaluation.Selection.FalsePositive != 0 || evaluation.Selection.FalseNegative != 0 {
		t.Fatalf("provider relationship stage evaluation=%+v answer=%s proposal=%s", evaluation, b, lastProposal)
	}
	if answer.Status != "answered" || answer.Result == nil || answer.Result.Count != 3 || len(answer.SelectedRelationships) != 1 || answer.SelectedRelationships[0].ID != ids[0] || len(answer.ExecutedQueries) != 1 {
		t.Fatalf("provider selected-edge answer=%s proposal=%s", b, lastProposal)
	}
	assertQuestionReplay(t, h, answer)
	// The FV4 rollout-candidate live gate exercises every selected-edge family;
	// retain the older one-question live smoke for the legacy synthetic policy.
	if !live || rolloutPolicyPath != "" {
		newCases := []struct {
			name, question, preferred string
			count                     int64
			scope                     []collectionapi.QuestionScope
			forbidden                 []string
		}{
			{"array", "How many Entra group members are represented by site-zero Entra users?", "site-0-group-member", 2, []collectionapi.QuestionScope{{Collection: "s0_entra_groups"}, {Collection: "s0_entra_users"}}, nil},
			{"non-id", "How many site-zero AWS instances share an availability zone with a site-zero subnet?", "site-0-availability-zone", 2, []collectionapi.QuestionScope{{Collection: "s0_aws_instances"}, {Collection: "s0_aws_subnets"}}, nil},
			{"compound", "How many scoped AWS assets have a matching scoped reference?", "", 8, []collectionapi.QuestionScope{{Collection: scopedLeft}, {Collection: scopedRight}}, []string{byName["site-0-scoped-local-partial"].ID, byName["site-0-scoped-region-partial"].ID}},
		}
		newSelected := map[string]map[string]bool{}
		for _, tc := range newCases {
			expectedID := compoundRecord.ID
			if tc.preferred != "" {
				expectedID = byName[tc.preferred].ID
			}
			b = h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: tc.question, Scope: tc.scope, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
			var got collectionapi.QuestionResult
			if json.Unmarshal(b, &got) != nil {
				t.Fatal("new provider answer decode", tc.name, string(b))
			}
			selectedIDs := map[string]bool{}
			for _, relationship := range got.SelectedRelationships {
				selectedIDs[relationship.ID] = true
			}
			newSelected[tc.name] = selectedIDs
			for _, forbidden := range tc.forbidden {
				if selectedIDs[forbidden] {
					t.Fatal("partial compound component selected", tc.name, forbidden, string(b))
				}
			}
			if got.Status != "answered" || got.Result == nil || got.Result.Count != tc.count || len(got.SelectedRelationships) != 1 || !selectedIDs[expectedID] || len(got.ExecutedQueries) != 1 {
				t.Fatalf("%s provider selected-edge answer=%s scripted_error=%s proposal=%s", tc.name, b, lastScriptError, lastProposal)
			}
			assertQuestionReplay(t, h, got)
		}
		newEvaluation, evaluationErr := schemacatalog.EvaluateRelationshipPipeline("acceptance-primary", policy, []schemacatalog.RelationshipEvaluationCase{
			{ID: "provider-array", Family: "provider-array", Candidate: true, Useful: true, Evidence: byName["site-0-group-member"].Evidence},
			{ID: "provider-non-id", Family: "provider-non-id", Candidate: true, Useful: true, Evidence: byName["site-0-availability-zone"].Evidence},
			{ID: "provider-compound-complete", Family: "provider-compound", SelectionSet: "compound-question", Candidate: true, Useful: true, Preferred: true, Selected: newSelected["compound"][compoundRecord.ID], Evidence: compoundRecord.Evidence},
			{ID: "provider-compound-local-only", Family: "provider-compound", SelectionSet: "compound-question", Candidate: true, Useful: false, Selected: newSelected["compound"][byName["site-0-scoped-local-partial"].ID], Evidence: byName["site-0-scoped-local-partial"].Evidence},
			{ID: "provider-compound-region-only", Family: "provider-compound", SelectionSet: "compound-question", Candidate: true, Useful: false, Selected: newSelected["compound"][byName["site-0-scoped-region-partial"].ID], Evidence: byName["site-0-scoped-region-partial"].Evidence},
		})
		if evaluationErr != nil || newEvaluation.Candidate.TruePositive != 3 || newEvaluation.Candidate.FalsePositive != 2 || newEvaluation.Authorization.TruePositive != 3 || newEvaluation.Authorization.FalsePositive != 2 || newEvaluation.Selection.TruePositive != 1 || newEvaluation.Selection.TrueNegative != 2 || newEvaluation.Selection.FalsePositive != 0 || newEvaluation.Selection.FalseNegative != 0 {
			t.Fatalf("new provider relationship stage evaluation=%+v err=%v", newEvaluation, evaluationErr)
		}
		compositeCases := []struct {
			provider, question, preferred, negative0, negative1 string
			scope                                               []collectionapi.QuestionScope
		}{
			{"aws", "How many AWS account-A assets have a matching reference?", "site-0-aws-local", "cross-account-aws-0-to-1", "cross-account-aws-1-to-0", []collectionapi.QuestionScope{{Collection: "s0_aws_assets"}, {Collection: "s0_aws_refs"}, {Collection: "s1_aws_assets"}, {Collection: "s1_aws_refs"}}},
			{"azure", "How many Azure subscription-A assets have a matching reference?", "site-0-azure-local", "cross-subscription-azure-0-to-1", "cross-subscription-azure-1-to-0", []collectionapi.QuestionScope{{Collection: "s0_azure_assets"}, {Collection: "s0_azure_refs"}, {Collection: "s1_azure_assets"}, {Collection: "s1_azure_refs"}}},
			{"gcp", "How many GCP project-A assets have a matching reference?", "site-0-gcp-local", "cross-project-gcp-0-to-1", "cross-project-gcp-1-to-0", []collectionapi.QuestionScope{{Collection: "s0_gcp_assets"}, {Collection: "s0_gcp_refs"}, {Collection: "s1_gcp_assets"}, {Collection: "s1_gcp_refs"}}},
		}
		for _, tc := range compositeCases {
			b = h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: tc.question, Scope: tc.scope, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
			var compositeAnswer collectionapi.QuestionResult
			if json.Unmarshal(b, &compositeAnswer) != nil {
				t.Fatal("composite provider answer decode", tc.provider, string(b))
			}
			compositeSelected := map[string]bool{}
			for _, relationship := range compositeAnswer.SelectedRelationships {
				compositeSelected[relationship.ID] = true
			}
			selectionSet := tc.provider + "-source-question"
			compositeEvaluation, evaluationErr := schemacatalog.EvaluateRelationshipPipeline("acceptance-primary", policy, []schemacatalog.RelationshipEvaluationCase{
				{ID: tc.provider + "-source-a", Family: "composite-provenance", SelectionSet: selectionSet, Candidate: true, Useful: true, Preferred: true, Selected: compositeSelected[byName[tc.preferred].ID], Evidence: byName[tc.preferred].Evidence},
				{ID: tc.provider + "-cross-0-to-1", Family: "composite-provenance", SelectionSet: selectionSet, Candidate: true, Useful: false, Evidence: byName[tc.negative0].Evidence},
				{ID: tc.provider + "-cross-1-to-0", Family: "composite-provenance", SelectionSet: selectionSet, Candidate: true, Useful: false, Evidence: byName[tc.negative1].Evidence},
			})
			if evaluationErr != nil || compositeEvaluation.Candidate.TruePositive != 1 || compositeEvaluation.Candidate.FalsePositive != 2 || compositeEvaluation.Authorization.TruePositive != 1 || compositeEvaluation.Authorization.TrueNegative != 2 || compositeEvaluation.Authorization.FalsePositive != 0 || compositeEvaluation.Selection.TruePositive != 1 || compositeEvaluation.Selection.TrueNegative != 2 || compositeEvaluation.Selection.FalsePositive != 0 || compositeEvaluation.Selection.FalseNegative != 0 {
				t.Fatalf("%s composite relationship stage evaluation=%+v err=%v answer=%s proposal=%s", tc.provider, compositeEvaluation, evaluationErr, b, lastProposal)
			}
			if compositeAnswer.Status != "answered" || compositeAnswer.Result == nil || compositeAnswer.Result.Count != 3 || len(compositeAnswer.SelectedRelationships) != 1 || compositeAnswer.SelectedRelationships[0].ID != byName[tc.preferred].ID || len(compositeAnswer.ExecutedQueries) != 1 {
				t.Fatalf("%s composite selected-edge answer=%s proposal=%s", tc.provider, b, lastProposal)
			}
			assertQuestionReplay(t, h, compositeAnswer)
		}
	}
	t.Log("provider-shaped raw JSON produced twenty-eight intended executable direct within-source relationships plus one autonomously inferred, exactly refined two-field scoped relationship and two executable unknown-provenance control associations; partial scoped components stayed measurable but were not selected; three prior and six composite-derived copied cross-source candidates were rejected; malformed Azure and partial GCP provenance remained unknown; owner, Entra array, AWS non-ID, scoped compound and AWS/Azure/GCP provenance questions returned exact answers and replayed every query")
}
