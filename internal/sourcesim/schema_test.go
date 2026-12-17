package sourcesim

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// allowed is the documented property set for each resource we emit.
var allowed = map[string][]string{
	collectionUsers:            {"id", "displayName", "givenName", "surname", "userPrincipalName", "mail", "mobilePhone", "accountEnabled", "department", "jobTitle", "officeLocation", "preferredLanguage", "userType", "createdDateTime", "businessPhones"},
	collectionDevices:          {"id", "deviceId", "displayName", "accountEnabled", "operatingSystem", "operatingSystemVersion", "isManaged", "isCompliant", "trustType", "registrationDateTime", "approximateLastSignInDateTime"},
	collectionIntune:           {"id", "userId", "deviceName", "managedDeviceOwnerType", "enrolledDateTime", "lastSyncDateTime", "operatingSystem", "osVersion", "complianceState", "azureADDeviceId", "azureADRegistered", "deviceRegistrationState", "managementAgent", "jailBroken", "emailAddress", "userPrincipalName", "userDisplayName", "manufacturer", "model", "serialNumber", "isEncrypted", "deviceEnrollmentType", "deviceCategoryDisplayName", "totalStorageSpaceInBytes", "freeStorageSpaceInBytes", "easActivated", "easDeviceId", "isSupervised"},
	collectionDefender:         {"id", "computerDnsName", "firstSeen", "lastSeen", "osPlatform", "version", "osProcessor", "osBuild", "osArchitecture", "healthStatus", "rbacGroupId", "rbacGroupName", "riskScore", "exposureLevel", "deviceValue", "aadDeviceId", "isAadJoined", "machineTags", "ipAddresses", "lastIpAddress", "lastExternalIpAddress", "onboardingStatus"},
	collectionOkta:             {"id", "status", "created", "activated", "statusChanged", "lastLogin", "lastUpdated", "passwordChanged", "profile", "credentials", "type", "_links"},
	collectionWorkspace:        {"kind", "id", "primaryEmail", "name", "orgUnitPath", "suspended", "customerId", "isAdmin", "isDelegatedAdmin", "agreedToTerms", "changePasswordAtNextLogin", "creationTime", "lastLoginTime", "etag", "emails"},
	collectionChromeOS:         {"kind", "deviceId", "serialNumber", "status", "model", "osVersion", "platformVersion", "firmwareVersion", "bootMode", "macAddress", "orgUnitPath", "etag", "annotatedUser", "annotatedLocation", "lastSync"},
	collectionCrowdStrike:      {"device_id", "cid", "serial_number", "hostname", "platform_name", "os_version", "os_product_name", "os_build", "system_manufacturer", "system_product_name", "product_type_desc", "status", "agent_version", "external_ip", "local_ip", "mac_address", "first_seen", "last_seen"},
	collectionDetectedApps:     {"id", "displayName", "version", "publisher", "sizeInByte", "deviceCount", "platform"},
	collectionDefenderSoftware: {"id", "name", "vendor", "weaknesses", "publicExploit", "activeAlert", "exposedMachines", "impactScore"},
	collectionVulns:            {"id", "name", "description", "severity", "cvssV3", "exposedMachines", "publishedOn", "updatedOn", "publicExploit", "exploitVerified", "exploitInKit", "exploitTypes", "exploitUris"},
	collectionEC2:              {"InstanceId", "InstanceType", "ImageId", "VpcId", "SubnetId", "PrivateIpAddress", "State", "Placement", "Tags"},
	collectionVPC:              {"VpcId", "OwnerId", "CidrBlock", "State", "Tags"},
	collectionSubnets:          {"SubnetId", "VpcId", "CidrBlock", "AvailabilityZone", "State"},
	collectionIAMUsers:         {"UserName", "UserId", "Arn", "Path", "CreateDate"},
	collectionGCPInstances:     {"kind", "id", "name", "zone", "machineType", "status", "networkInterfaces"},
	collectionGCPNetworks:      {"kind", "id", "name", "autoCreateSubnetworks", "subnetworks"},
	collectionGroups:           {"id", "displayName", "description", "mailEnabled", "securityEnabled", "mail", "mailNickname", "groupTypes"},
}

var required = map[string][]string{
	collectionUsers:        {"id", "displayName", "userPrincipalName"},
	collectionDevices:      {"id", "deviceId"},
	collectionIntune:       {"id", "deviceName", "operatingSystem"},
	collectionDefender:     {"id", "computerDnsName", "healthStatus", "rbacGroupId"},
	collectionOkta:         {"id", "status", "profile"},
	collectionWorkspace:    {"kind", "id", "primaryEmail", "name"},
	collectionCrowdStrike:  {"device_id", "platform_name"},
	collectionEC2:          {"InstanceId", "State", "Placement"},
	collectionGCPInstances: {"kind", "id", "name", "machineType", "status"},
}

func TestResponseKeysMatchVendorSchemas(t *testing.T) {
	w := mustWorld(t, Scenario{Seed: 1, People: 40, Devices: 60})
	for collection, keys := range allowed {
		item := firstRecord(t, w, collection)
		doc := asMap(item)
		for key := range doc {
			if !slices.Contains(keys, key) {
				t.Errorf("%s emitted %q, which is not in the documented property set", collection, key)
			}
		}
		for _, key := range required[collection] {
			if _, ok := doc[key]; !ok {
				t.Errorf("%s is missing documented property %q", collection, key)
			}
		}
	}
	if _, ok := asMap(w.mustOne(t, collectionDefender))["rbacGroupId"].(float64); !ok {
		t.Fatal("Defender rbacGroupId must be a number, matching the list-machines example")
	}
}

func TestGraphUserDefaultProperties(t *testing.T) {
	w := mustWorld(t, Scenario{Seed: 1, People: 20, Devices: 10, Token: "sim"})
	server := httptest.NewServer(w.Handler())
	defer server.Close()
	page := getJSON(t, server, "/v1.0/users?$top=1", "sim", nil)
	user := page["value"].([]any)[0].(map[string]any)
	for key := range user {
		if !slices.Contains(graphUserDefaults, key) {
			t.Errorf("default user response included %q; Graph returns that only with $select", key)
		}
	}
	if _, ok := user["id"]; !ok || user["accountEnabled"] != nil {
		t.Fatal("default user response lost id or leaked accountEnabled")
	}
	selected := getJSON(t, server, "/v1.0/users?$top=1&$select=id,accountEnabled,department", "sim", nil)
	got := selected["value"].([]any)[0].(map[string]any)
	if _, ok := got["accountEnabled"]; !ok {
		raw, _ := json.Marshal(got)
		t.Fatalf("$select did not return accountEnabled: %s", raw)
	}
	if _, ok := got["displayName"]; ok {
		t.Fatal("$select still returned displayName")
	}
}

func TestVendorEnvelopes(t *testing.T) {
	w := mustWorld(t, Scenario{Seed: 1, People: 40, Devices: 80, Token: "sim"})
	server := httptest.NewServer(w.Handler())
	defer server.Close()

	machines := getJSON(t, server, "/api/machines?$top=2", "sim", nil)
	if machines["@odata.context"] != "https://api.security.microsoft.com/api/$metadata#Machines" {
		t.Fatalf("defender context: %v", machines["@odata.context"])
	}
	machine := machines["value"].([]any)[0].(map[string]any)
	if machine["onboardingStatus"] != "onboarded" || machine["rbacGroupId"].(float64) != 1 {
		t.Fatalf("defender machine shape: %v", machine["onboardingStatus"])
	}

	software := getJSON(t, server, "/api/software?$top=1", "sim", nil)
	row := software["value"].([]any)[0].(map[string]any)
	if _, ok := row["version"]; ok {
		t.Fatal("defender software inventory has no version property")
	}
	if !strings.Contains(row["id"].(string), "-_-") {
		t.Fatalf("software id %v", row["id"])
	}

	devices := getJSON(t, server, "/devices/combined/devices/v1?limit=2", "sim", nil)
	offset := devices["meta"].(map[string]any)["pagination"].(map[string]any)["offset"].(string)
	again := getJSON(t, server, "/devices/combined/devices/v1?limit=2&offset="+offset, "sim", nil)
	if again["resources"].([]any)[0].(map[string]any)["device_id"] == devices["resources"].([]any)[0].(map[string]any)["device_id"] {
		t.Fatal("combined devices offset did not advance")
	}
	spotlight := getJSON(t, server, "/spotlight/combined/vulnerabilities/v1?limit=1", "sim", nil)
	if _, ok := spotlight["meta"].(map[string]any)["pagination"].(map[string]any)["after"]; !ok && spotlight["meta"].(map[string]any)["pagination"].(map[string]any)["total"].(float64) > 1 {
		t.Fatal("spotlight pages with after")
	}

	reservations := getJSON(t, server, "/aws/ec2?Action=DescribeInstances&MaxResults=40", "sim", nil)["Reservations"].([]any)
	if len(reservations) < 2 {
		t.Fatalf("expected one reservation per account, got %d", len(reservations))
	}
	seenOwners := map[string]bool{}
	for _, item := range reservations {
		reservation := item.(map[string]any)
		owner := reservation["OwnerId"].(string)
		if seenOwners[owner] || !strings.HasPrefix(reservation["ReservationId"].(string), "r-") || len(owner) != 12 {
			t.Fatalf("reservation %v", reservation["ReservationId"])
		}
		seenOwners[owner] = true
	}

	user := getJSONArray(t, server, "/api/v1/users?limit=1", "sim")[0].(map[string]any)
	if user["_links"] == nil || user["credentials"] == nil || len(user["id"].(string)) != 20 {
		t.Fatal("okta user is missing credentials or _links")
	}
	iam := getJSON(t, server, "/aws/iam?Action=ListUsers&MaxItems=5", "sim", nil)["Users"].([]any)[0].(map[string]any)
	if len(iam["UserId"].(string)) != 21 {
		t.Fatalf("iam user id %q", iam["UserId"])
	}

	items := getJSON(t, server, "/compute/v1/projects/contoso-prod/aggregated/instances?maxResults=20", "sim", nil)["items"].(map[string]any)
	var zone string
	for key, value := range items {
		zone = key
		instance := value.(map[string]any)["instances"].([]any)[0].(map[string]any)
		if !strings.HasPrefix(instance["zone"].(string), "https://www.googleapis.com/compute/v1/projects/contoso-prod/zones/") {
			t.Fatalf("zone url %v", instance["zone"])
		}
		if !strings.HasPrefix(instance["machineType"].(string), "https://www.googleapis.com/compute/v1/") {
			t.Fatalf("machine type %v", instance["machineType"])
		}
	}
	if !strings.HasPrefix(zone, "zones/") {
		t.Fatalf("aggregated key %s", zone)
	}
	request, err := http.NewRequest(http.MethodPost, server.URL+"/v1/projects/contoso-prod:getIamPolicy", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer sim")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var policy map[string]any
	if err := json.NewDecoder(response.Body).Decode(&policy); err != nil || response.StatusCode != 200 || policy["bindings"] == nil || policy["etag"] == nil {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("iam policy %d %s %v", response.StatusCode, body, err)
	}
}

func firstRecord(t *testing.T, w *World, collection string) any {
	t.Helper()
	page, err := w.Page(collection, 0, 5)
	if err != nil || len(page.Value) == 0 {
		t.Fatalf("%s has no sample: %v", collection, err)
	}
	return page.Value[0]
}

func (w *World) mustOne(t *testing.T, collection string) any {
	t.Helper()
	return firstRecord(t, w, collection)
}
