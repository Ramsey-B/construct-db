package schemacatalog

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestRelationshipSourceContextOfficialProviderContracts(t *testing.T) {
	raw, err := os.ReadFile("testdata/source-context-official-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct {
			Provider string `json:"provider"`
			Field    string `json:"field"`
			Value    string `json:"value"`
			Concept  string `json:"concept"`
		} `json:"cases"`
		Controls []struct {
			Provider string `json:"provider"`
			Field    string `json:"field"`
			Value    string `json:"value"`
		} `json:"controls"`
	}
	if err = json.Unmarshal(raw, &fixture); err != nil || len(fixture.Cases) < 6 || len(fixture.Controls) < 4 {
		t.Fatal("official source-context fixture", err, len(fixture.Cases), len(fixture.Controls))
	}
	for _, tc := range fixture.Cases {
		t.Run(tc.Provider+"/"+tc.Field, func(t *testing.T) {
			profile := sourceContextProfile(t, tc.Provider, tc.Field, tc.Value, 2)
			field := sourceContextField(t, profile, fmt.Sprintf(`$[%q]`, tc.Field))
			if got := RelationshipSourceContextKey(field); got != tc.Concept {
				t.Fatalf("official field concept=%q want=%q", got, tc.Concept)
			}
		})
	}
	for _, tc := range fixture.Controls {
		t.Run(tc.Provider+"/control/"+tc.Field, func(t *testing.T) {
			profile := sourceContextProfile(t, tc.Provider+"-control", tc.Field, tc.Value, 2)
			field := sourceContextField(t, profile, fmt.Sprintf(`$[%q]`, tc.Field))
			if got := RelationshipSourceContextKey(field); got != "" {
				t.Fatalf("official non-scope ID classified as %q", got)
			}
		})
	}
}

func sourceContextRawProfile(t *testing.T, collection string, records ...string) jsonprofile.Summary {
	t.Helper()
	p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: collection}, Slice: "slice", Snapshot: collection + "-snapshot"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if err = p.Observe([]byte(record)); err != nil {
			t.Fatal(err)
		}
	}
	return p.SummaryWithExamples()
}

func sourceContextField(t *testing.T, profile jsonprofile.Summary, path string) jsonprofile.Field {
	t.Helper()
	for _, field := range profile.Fields {
		if field.Path == path {
			return field
		}
	}
	t.Fatal("source context field not found", path)
	return jsonprofile.Field{}
}

func sourceContextProfile(t *testing.T, collection, field, value string, records int) jsonprofile.Summary {
	t.Helper()
	p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: collection}, Slice: "slice", Snapshot: collection + "-snapshot"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < records; i++ {
		if err = p.Observe([]byte(fmt.Sprintf(`{"%s":%q,"device_id":%q}`, field, value, fmt.Sprintf("device-%d", i)))); err != nil {
			t.Fatal(err)
		}
	}
	return p.SummaryWithExamples()
}

func TestProfiledRelationshipSourceContext(t *testing.T) {
	left := sourceContextProfile(t, "left", "cid", "customer-a", 3)
	same := sourceContextProfile(t, "same", "customer_id", "customer-a", 2)
	other := sourceContextProfile(t, "other", "customer", "customer-b", 2)
	unknown := sourceContextProfile(t, "unknown", "region", "us-west", 2)

	if got := AssessSourceContext(left, same); !got.Valid() || got.Status != "compatible" || len(got.CompatibleKeys) != 1 || got.CompatibleKeys[0] != "customer" {
		t.Fatal("compatible source context", got)
	}
	if got := AssessSourceContext(left, other); !got.Valid() || got.Status != "conflict" || len(got.ConflictKeys) != 1 || got.ConflictKeys[0] != "customer" {
		t.Fatal("conflicting source context", got)
	}
	if got := AssessSourceContext(left, unknown); !got.Valid() || got.Status != "unknown" {
		t.Fatal("unknown source context", got)
	}
}

func TestRelationshipSourceContextVocabularyAndFalseFriendBoundaries(t *testing.T) {
	cases := []struct {
		field string
		want  string
	}{
		{"entraTenantId", "tenant"},
		{"microsoftEntraTenantId", "tenant"},
		{"aadDirectoryId", "tenant"},
		{"ociTenancyId", "tenant"},
		{"amazonAccountId", "account"},
		{"integrationAccountId", "account"},
		{"snowflakeOrganizationId", "organization"},
		{"oktaOrgId", "organization"},
		{"falconCid", "customer"},
		{"azureSubscriptionId", "subscription"},
		{"googleProjectId", "project"},
		{"databricksWorkspaceId", "workspace"},
		{"keycloakRealmId", "realm"},
		{"googleBillingAccountId", "billing_account"},
		{"azureManagementGroupId", "management_group"},
		{"oracleCompartmentId", "compartment"},
		{"userAccountId", ""},
		{"serviceAccountId", ""},
		{"billingOwnerId", ""},
		{"projectName", ""},
		{"deviceId", ""},
		{"region", ""},
	}
	for _, tc := range cases {
		t.Run(tc.field, func(t *testing.T) {
			profile := sourceContextProfile(t, tc.field, tc.field, "scope-a", 2)
			field := sourceContextField(t, profile, fmt.Sprintf(`$[%q]`, tc.field))
			if got := RelationshipSourceContextKey(field); got != tc.want {
				t.Fatalf("source context key=%q want=%q", got, tc.want)
			}
		})
	}

	nested := sourceContextRawProfile(t, "nested", `{"source":{"account":{"id":"account-a"}}}`, `{"source":{"account":{"id":"account-a"}}}`)
	if got := RelationshipSourceContextKey(sourceContextField(t, nested, `$["source"]["account"]["id"]`)); got != "account" {
		t.Fatal("nested account id", got)
	}
}

func TestRelationshipSourceContextRejectsWeakOrIncompleteDiscriminators(t *testing.T) {
	cases := []struct {
		name    string
		profile jsonprofile.Summary
		path    string
	}{
		{"boolean", sourceContextRawProfile(t, "boolean", `{"tenantId":true}`, `{"tenantId":false}`), `$["tenantId"]`},
		{"boolean-like-string", sourceContextRawProfile(t, "boolean-string", `{"tenantId":"true"}`, `{"tenantId":"false"}`), `$["tenantId"]`},
		{"date", sourceContextRawProfile(t, "date", `{"tenantId":"2026-10-19"}`, `{"tenantId":"2026-10-20"}`), `$["tenantId"]`},
		{"placeholder", sourceContextRawProfile(t, "placeholder", `{"tenantId":"00000000-0000-0000-0000-000000000000"}`), `$["tenantId"]`},
		{"array", sourceContextRawProfile(t, "array", `{"tenantIds":["a"]}`, `{"tenantIds":["a"]}`), `$["tenantIds"][]`},
		{"too-many-values", sourceContextRawProfile(t, "wide", `{"tenantId":"a"}`, `{"tenantId":"b"}`, `{"tenantId":"c"}`, `{"tenantId":"d"}`, `{"tenantId":"e"}`), `$["tenantId"]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RelationshipSourceContextKey(sourceContextField(t, tc.profile, tc.path)); got != "" {
				t.Fatal("weak discriminator accepted", got)
			}
		})
	}

	partial := sourceContextRawProfile(t, "partial", `{"tenantId":"a"}`, `{"deviceId":"d"}`)
	complete := sourceContextRawProfile(t, "complete", `{"tenantId":"b"}`, `{"tenantId":"b"}`)
	if got := AssessSourceContext(partial, complete); got.Status != "unknown" || !got.Valid() {
		t.Fatal("partial field became source authority", got)
	}
	broken := complete
	broken.Complete = false
	if got := AssessSourceContext(broken, complete); got.Status != "unknown" || !got.Valid() {
		t.Fatal("incomplete profile became source authority", got)
	}
}

func TestRelationshipSourceContextQualifiedAliasesCompareByConcept(t *testing.T) {
	left := sourceContextRawProfile(t, "left-qualified", `{"entraTenantId":"tenant-a","amazonAccountId":123456789}`, `{"entraTenantId":"tenant-a","amazonAccountId":123456789}`)
	same := sourceContextRawProfile(t, "same-qualified", `{"tenant":{"id":"tenant-a"},"cloudAccountId":123456789}`, `{"tenant":{"id":"tenant-a"},"cloudAccountId":123456789}`)
	other := sourceContextRawProfile(t, "other-qualified", `{"azureTenantId":"tenant-b","awsAccountId":123456789}`, `{"azureTenantId":"tenant-b","awsAccountId":123456789}`)

	if got := AssessSourceContext(left, same); got.Status != "compatible" || len(got.CompatibleKeys) != 2 || got.CompatibleKeys[0] != "account" || got.CompatibleKeys[1] != "tenant" || !got.Valid() {
		t.Fatal("qualified compatibility", got)
	}
	if got := AssessSourceContext(left, other); got.Status != "conflict" || len(got.CompatibleKeys) != 1 || got.CompatibleKeys[0] != "account" || len(got.ConflictKeys) != 1 || got.ConflictKeys[0] != "tenant" || !got.Valid() {
		t.Fatal("conflict must win over compatible context", got)
	}
	differentConcept := sourceContextRawProfile(t, "different-concept", `{"googleProjectId":"tenant-a"}`, `{"googleProjectId":"tenant-a"}`)
	if got := AssessSourceContext(left, differentConcept); got.Status != "unknown" || !got.Valid() {
		t.Fatal("different concepts compared by raw value", got)
	}
}

func TestRelationshipSourceContextCompositeIdentifiers(t *testing.T) {
	awsARN := sourceContextRawProfile(t, "aws-arn",
		`{"resourceArn":"arn:aws:iam::123456789012:role/one"}`,
		`{"resourceArn":"arn:aws:lambda:us-west-2:123456789012:function:two"}`)
	awsAccount := sourceContextRawProfile(t, "aws-account", `{"Account":"123456789012"}`, `{"Account":"123456789012"}`)
	if got := AssessSourceContext(awsARN, awsAccount); got.Status != "compatible" || len(got.CompatibleKeys) != 1 || got.CompatibleKeys[0] != "account" || !got.Valid() {
		t.Fatal("ARN account compatibility", got)
	}

	azureID := sourceContextRawProfile(t, "azure-id",
		`{"id":"/subscriptions/12345678-abcd-9876-abcd-abcdef012345/resourceGroups/a/providers/Microsoft.Compute/virtualMachines/one"}`,
		`{"id":"/subscriptions/12345678-abcd-9876-abcd-abcdef012345/resourceGroups/a/providers/Microsoft.Compute/virtualMachines/two"}`)
	azureOther := sourceContextRawProfile(t, "azure-other", `{"subscriptionId":"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}`, `{"subscriptionId":"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}`)
	if got := AssessSourceContext(azureID, azureOther); got.Status != "conflict" || len(got.ConflictKeys) != 1 || got.ConflictKeys[0] != "subscription" || !got.Valid() {
		t.Fatal("Azure subscription conflict", got)
	}

	gcpName := sourceContextRawProfile(t, "gcp-name", `{"name":"projects/415104041262"}`, `{"name":"projects/415104041262"}`)
	gcpProject := sourceContextRawProfile(t, "gcp-project", `{"projectNumber":"415104041262"}`, `{"projectNumber":"415104041262"}`)
	if got := AssessSourceContext(gcpName, gcpProject); got.Status != "compatible" || len(got.CompatibleKeys) != 1 || got.CompatibleKeys[0] != "project" || !got.Valid() {
		t.Fatal("GCP project compatibility", got)
	}

	field := sourceContextField(t, awsARN, `$["resourceArn"]`)
	key, hashes := RelationshipSourceContextSignature(field)
	if key != "account" || len(hashes) != 1 || len(hashes[0]) != 64 || strings.Contains(hashes[0], "123456789012") {
		t.Fatal("private composite signature", key, hashes)
	}

	mixed := sourceContextRawProfile(t, "mixed-composite",
		`{"resourceArn":"arn:aws:iam::123456789012:role/one"}`,
		`{"resourceArn":"arn:aws:s3:::bucket-without-account"}`)
	if got := RelationshipSourceContextKey(sourceContextField(t, mixed, `$["resourceArn"]`)); got != "" {
		t.Fatal("partially derivable composite accepted", got)
	}
}

func TestProfiledSourceConflictVetoesFrequencyPolicy(t *testing.T) {
	evidence := inferenceFixture(t, []any{"a", "b", "c"}, []any{"a", "b", "c"}, false)
	conflict := AssessSourceContext(
		sourceContextProfile(t, "source-left", "tenant_id", "tenant-a", 3),
		sourceContextProfile(t, "source-right", "tenant", "tenant-b", 3),
	)
	evidence.Features.SourceContext = &conflict
	policy := InferredPolicy{ID: "source-context-test", Version: FrequencyInferredRelationshipVersion, Weights: [4]float64{0.25, 0.25, 0.25, 0.25}, MinimumScore: 0.1}
	decision, support := policy.Assess("tenant", evidence)
	if decision.Outcome != AutomaticInternal || len(decision.Reasons) != 1 || decision.Reasons[0] != "source_context_conflict" || support != nil {
		t.Fatal(decision, support)
	}
}
