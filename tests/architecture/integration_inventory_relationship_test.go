package architecture

import (
	"encoding/json"
	"fmt"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type inventoryRelationshipProfile struct {
	summary jsonprofile.Summary
	sigs    []jsonprofile.DiscoverySignature
}

func inventoryRelationshipProfiles(t *testing.T) map[string]inventoryRelationshipProfile {
	t.Helper()
	inputs, _, err := inventoryRecords(2)
	if err != nil {
		t.Fatal(err)
	}
	profilers := map[string]*jsonprofile.Profiler{}
	for _, in := range inputs {
		var metadata map[string]string
		if err := json.Unmarshal(in.Metadata, &metadata); err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprintf("%s/%s/%s", metadata["site"], metadata["integration"], metadata["object_type"])
		p := profilers[key]
		if p == nil {
			p, err = jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: key}, Slice: "complete", Snapshot: "inventory-v1"}, jsonprofile.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			profilers[key] = p
		}
		if err := p.Observe(in.Data); err != nil {
			t.Fatal(err)
		}
	}
	out := map[string]inventoryRelationshipProfile{}
	for key, p := range profilers {
		out[key] = inventoryRelationshipProfile{summary: p.Summary(), sigs: p.DiscoverySignatures()}
	}
	return out
}

func inventoryRelationshipCandidate(profiles map[string]inventoryRelationshipProfile, left, leftPath, right, rightPath string) bool {
	find := func(collection, path string) (jsonprofile.DiscoverySignature, bool) {
		profile, ok := profiles[collection]
		if !ok {
			return jsonprofile.DiscoverySignature{}, false
		}
		fieldID := ""
		for _, field := range profile.summary.Fields {
			if field.Path == path {
				fieldID = field.ID
				break
			}
		}
		for _, sig := range profile.sigs {
			if sig.FieldID == fieldID {
				return sig, true
			}
		}
		return jsonprofile.DiscoverySignature{}, false
	}
	l, lok := find(left, leftPath)
	r, rok := find(right, rightPath)
	if !lok || !rok {
		return false
	}
	overlap, err := schemacatalog.CompareDiscovery(l, r)
	if err != nil || overlap.Matched == 0 {
		return false
	}
	return l.ProbeEligible() && r.GlobalEligible() || r.ProbeEligible() && l.GlobalEligible()
}

func inventoryCompoundField(t *testing.T, profile inventoryRelationshipProfile, path string) schemacatalog.CompoundField {
	t.Helper()
	var field jsonprofile.Field
	for _, candidate := range profile.summary.Fields {
		if candidate.Path == path {
			field = candidate
			break
		}
	}
	if field.ID == "" {
		t.Fatal("provider compound field missing", path)
	}
	for _, signature := range profile.sigs {
		if signature.FieldID == field.ID {
			return schemacatalog.CompoundField{Field: field, Signature: signature}
		}
	}
	t.Fatal("provider compound signature missing", path)
	return schemacatalog.CompoundField{}
}

// The fixture contains API/SDK-shaped records from several integration families,
// not pre-extracted relationship values. This gate measures the real profiler and
// v5 signature nomination primitive. It deliberately stops before exact
// validation/automatic-use policy, which have separate family holdouts.
func TestIntegrationInventoryRelationshipCandidateRecall(t *testing.T) {
	profiles := inventoryRelationshipProfiles(t)
	type relationshipCase struct {
		name, left, leftPath, right, rightPath string
		useful                                 bool
	}
	rows := []relationshipCase{
		{"intune-owner-to-entra-user", "000000/intune/managedDevices", `$["userId"]`, "000000/entra/users", `$["id"]`, true},
		{"intune-aad-to-entra-device", "000000/intune/managedDevices", `$["azureADDeviceId"]`, "000000/entra/devices", `$["deviceId"]`, true},
		{"intune-serial-to-crowdstrike", "000000/intune/managedDevices", `$["serialNumber"]`, "000000/crowdstrike/devices", `$["serial_number"]`, true},
		{"okta-login-to-entra-upn", "000000/okta/users", `$["profile"]["login"]`, "000000/entra/users", `$["userPrincipalName"]`, true},
		{"intune-aad-to-defender-machine", "000000/intune/managedDevices", `$["azureADDeviceId"]`, "000000/defender/machines", `$["aadDeviceId"]`, true},
		{"defender-machine-to-software", "000000/defender/machines", `$["id"]`, "000000/defender/softwareInventory", `$["deviceId"]`, true},
		{"intune-device-to-app-membership", "000000/intune/managedDevices", `$["id"]`, "000000/intune/detectedAppDevices", `$["id"]`, true},
		{"entra-group-member-array-to-user", "000000/entra/groups", `$["members"][]["id"]`, "000000/entra/users", `$["id"]`, true},
		{"aws-instance-to-subnet-availability-zone", "000000/aws/instances", `$["Placement"]["AvailabilityZone"]`, "000000/aws/subnets", `$["AvailabilityZone"]`, true},
		// This ambiguous scalar seed is useful only because bounded compound
		// discovery can extend it with the independently named scope field.
		{"aws-compound-local-key-seed", "000000/aws/scopedAssets", `$["LocalKey"]`, "000000/aws/scopedReferences", `$["ResourceRef"]`, true},
		{"aws-compound-region-component", "000000/aws/scopedAssets", `$["Region"]`, "000000/aws/scopedReferences", `$["Location"]`, true},

		// The raw value evidence is identical across copied integration accounts.
		// Nomination should retain these for recall; source/account context must
		// prevent them from becoming an unquestioned semantic choice.
		{"copied-entra-user-namespace", "000000/entra/users", `$["id"]`, "000001/entra/users", `$["id"]`, false},
		{"copied-intune-device-namespace", "000000/intune/managedDevices", `$["id"]`, "000001/intune/managedDevices", `$["id"]`, false},
		{"copied-aws-instance-namespace", "000000/aws/instances", `$["InstanceId"]`, "000001/aws/instances", `$["InstanceId"]`, false},

		{"native-boolean-domain", "000000/entra/users", `$["accountEnabled"]`, "000000/entra/devices", `$["accountEnabled"]`, false},
		{"temporal-domain", "000000/intune/managedDevices", `$["lastSyncDateTime"]`, "000000/defender/machines", `$["lastSeen"]`, false},
		{"unrelated-status-domain", "000000/intune/managedDevices", `$["complianceState"]`, "000000/crowdstrike/devices", `$["status"]`, false},
	}

	var got schemacatalog.AssociationEvaluation
	for _, row := range rows {
		candidate := inventoryRelationshipCandidate(profiles, row.left, row.leftPath, row.right, row.rightPath)
		switch {
		case candidate && row.useful:
			got.TruePositive++
		case candidate:
			got.FalsePositive++
		case row.useful:
			got.FalseNegative++
		default:
			got.TrueNegative++
		}
		t.Logf("case=%s useful=%v candidate=%v", row.name, row.useful, candidate)
	}
	if got != (schemacatalog.AssociationEvaluation{TruePositive: 11, FalsePositive: 3, TrueNegative: 3}) {
		t.Fatal("provider-shaped nomination changed", got)
	}
}

// The fixture repeats each local key in four regions. A scalar overlap therefore
// nominates the pair but cannot identify a record by itself. This gate exercises
// the production bounded compound suggester from raw provider-shaped JSON and
// proves it recovers the differently named Region -> Location component without
// field-name rules, examples, a model, or a corpus scan.
func TestIntegrationInventoryCompoundRelationshipHoldout(t *testing.T) {
	profiles := inventoryRelationshipProfiles(t)
	left := profiles["000000/aws/scopedAssets"]
	right := profiles["000000/aws/scopedReferences"]
	localKey := inventoryCompoundField(t, left, `$["LocalKey"]`)
	resourceRef := inventoryCompoundField(t, right, `$["ResourceRef"]`)
	region := inventoryCompoundField(t, left, `$["Region"]`)
	location := inventoryCompoundField(t, right, `$["Location"]`)
	if left.summary.RecordsProfiled != 8 || right.summary.RecordsProfiled != 8 || localKey.Field.DistinctEstimate != 2 || resourceRef.Field.DistinctEstimate != 2 {
		t.Fatal("compound holdout lost ambiguous base population", left.summary.RecordsProfiled, right.summary.RecordsProfiled, localKey.Field.DistinctEstimate, resourceRef.Field.DistinctEstimate)
	}
	base := schemacatalog.RelationDefinition{
		Left:  schemacatalog.RelationEndpoint{Collection: left.summary.Source.CollectionID, Generation: 1},
		Right: schemacatalog.RelationEndpoint{Collection: right.summary.Source.CollectionID, Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Left: localKey.Field.ID, Right: resourceRef.Field.ID, Type: "string"}},
	}
	out, err := schemacatalog.SuggestCompound("tenant", base,
		[]schemacatalog.CompoundField{localKey, region},
		[]schemacatalog.CompoundField{resourceRef, location},
		left.summary.RecordsProfiled, right.summary.RecordsProfiled)
	if err != nil || out.Truncated || out.EligibleComponents != 1 || len(out.Components) != 1 || len(out.Extensions) != 1 {
		t.Fatal("provider compound suggestion", out, err)
	}
	want := schemacatalog.RelationPair{Left: region.Field.ID, Right: location.Field.ID, Type: "string"}
	if out.Components[0].Pair != want || len(out.Extensions[0]) != 1 || out.Extensions[0][0] != want || out.Components[0].Evidence.Matched != 4 {
		t.Fatal("differently named provider scope component not recovered", out)
	}
}
