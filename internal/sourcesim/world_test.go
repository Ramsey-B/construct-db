package sourcesim

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSharedIdentifiersAndDeterminism(t *testing.T) {
	w := mustWorld(t, Scenario{Seed: 7, People: 50, Devices: 80})
	again := mustWorld(t, Scenario{Seed: 7, People: 50, Devices: 80})
	const index int64 = 1
	entra, ok := w.Record(collectionDevices, index)
	if !ok {
		t.Fatal("device 1 is an Entra device")
	}
	intune, _ := w.Record(collectionIntune, index)
	defender, ok := w.Record(collectionDefender, index)
	if !ok {
		t.Fatal("device 1 is a Defender machine")
	}
	registration := entra.(GraphDevice).DeviceID
	if intune.(IntuneDevice).AzureADDeviceID != registration || *defender.(DefenderMachine).AADDeviceID != registration {
		t.Fatalf("registration id diverged: entra %s intune %s defender %s", registration, intune.(IntuneDevice).AzureADDeviceID, *defender.(DefenderMachine).AADDeviceID)
	}
	owner := intune.(IntuneDevice).UserID
	person, _ := w.Record(collectionUsers, index%50)
	if owner != person.(GraphUser).ID || intune.(IntuneDevice).UserPrincipalName != person.(GraphUser).UserPrincipalName {
		t.Fatal("intune owner does not match the entra user")
	}
	repeated, _ := again.Record(collectionIntune, index)
	if repeated.(IntuneDevice) != intune.(IntuneDevice) {
		t.Fatal("the same seed produced a different device")
	}
	if _, ok := w.Record(collectionDevices, 0); ok {
		t.Fatal("device 0 is excluded from Entra")
	}
	if _, ok := w.Record(collectionDefender, 0); ok {
		t.Fatal("device 0 is excluded from Defender")
	}
	if phone, ok := w.Record(collectionIntune, 9); !ok || phone.(IntuneDevice).AzureADDeviceID == "" {
		t.Fatal("device 9 is a phone enrolled in both Intune and Entra")
	}
	cs, ok := w.Record(collectionCrowdStrike, index)
	if !ok || cs.(CrowdStrikeDevice).SerialNumber != intune.(IntuneDevice).SerialNumber {
		t.Fatal("CrowdStrike and Intune do not share the serial")
	}
	okta, ok := w.Record(collectionOkta, index)
	workspace, wok := w.Record(collectionWorkspace, index)
	person, _ = w.Record(collectionUsers, index)
	if !ok || !wok || okta.(OktaUser).Profile.Login != person.(GraphUser).UserPrincipalName || workspace.(WorkspaceUser).PrimaryEmail != person.(GraphUser).UserPrincipalName {
		t.Fatal("Okta and Workspace do not share the Entra login")
	}
	only, ok := w.Record(collectionIntune, w.Scenario.Devices)
	if !ok || only.(IntuneDevice).AzureADDeviceID != "" || !strings.HasPrefix(only.(IntuneDevice).SerialNumber, "IO") {
		t.Fatal("Intune-only device should not join to Entra")
	}
}

func TestCountsMatchAFullScan(t *testing.T) {
	w := mustWorld(t, Scenario{Seed: 3, People: 20, Devices: 200})
	seen := map[string]int64{}
	for collection := range w.Counts() {
		for i := int64(0); i < w.span(collection); i++ {
			if _, ok := w.Record(collection, i); ok {
				seen[collection]++
			}
		}
	}
	for collection, want := range w.Counts() {
		if seen[collection] != want {
			t.Fatalf("%s count %d, scan %d", collection, want, seen[collection])
		}
	}
}

func TestLateDeviceIsAddressable(t *testing.T) {
	w := mustWorld(t, Scenario{Seed: 1, People: 20000, Devices: 24000})
	started := time.Now()
	item, ok := w.Record(collectionIntune, 23999)
	if !ok || time.Since(started) > time.Second {
		t.Fatalf("record 23999 ok=%v in %s", ok, time.Since(started))
	}
	if item.(IntuneDevice).SerialNumber == "" {
		t.Fatal("the last shared device lost its serial")
	}
	span := w.span(collectionIntune)
	page, err := w.Page(collectionIntune, span-1, 10)
	if err != nil || len(page.Value) != 1 || page.More {
		t.Fatalf("tail page %+v %v", page, err)
	}
	counts := w.Counts()
	for _, key := range []string{collectionUsers, collectionOkta, collectionWorkspace, collectionIntune, collectionDefender, collectionCrowdStrike} {
		if counts[key] < 10000 || counts[key] > 30000 {
			t.Fatalf("%s = %d, want 10000-30000", key, counts[key])
		}
	}
}

func TestHTTPPagesCountsAuthAndFaults(t *testing.T) {
	w := mustWorld(t, Scenario{Seed: 9, People: 25, Devices: 30, Token: "sim"})
	server := httptest.NewServer(w.Handler())
	defer server.Close()
	body := getJSON(t, server, "/v1.0/users?$top=10", "sim", nil)
	if _, ok := body["@odata.nextLink"].(string); !ok || len(body["value"].([]any)) != 10 {
		t.Fatalf("first page %#v", body)
	}
	seen := map[string]bool{}
	next := "/v1.0/deviceManagement/managedDevices?$top=7&$count=true"
	headers := map[string]string{"ConsistencyLevel": "eventual"}
	pages := 0
	for next != "" {
		pages++
		if pages > 10 {
			t.Fatal("pagination did not end")
		}
		page := getJSON(t, server, next, "sim", headers)
		if page["@odata.count"].(float64) != float64(w.Counts()[collectionIntune]) {
			t.Fatalf("count %v", page["@odata.count"])
		}
		for _, item := range page["value"].([]any) {
			id := item.(map[string]any)["id"].(string)
			if seen[id] {
				t.Fatal("duplicate id", id)
			}
			seen[id] = true
		}
		link, _ := page["@odata.nextLink"].(string)
		next = ""
		if link != "" {
			next = link[len(server.URL):]
		}
	}
	if int64(len(seen)) != w.Counts()[collectionIntune] {
		t.Fatalf("paged %d, oracle %d", len(seen), w.Counts()[collectionIntune])
	}
	if status := statusOf(server, "/v1.0/users?$count=true", "sim", nil); status != 400 {
		t.Fatal("$count without ConsistencyLevel:", status)
	}
	if status := statusOf(server, "/v1.0/users", "", nil); status != 401 {
		t.Fatal("missing token:", status)
	}
	if len(getJSONArray(t, server, "/api/v1/users?limit=2", "sim")) != 2 {
		t.Fatal("okta page")
	}
	if _, ok := getJSON(t, server, "/aws/ec2?Action=DescribeVpcs&MaxResults=5", "sim", nil)["Vpcs"]; !ok {
		t.Fatal("aws vpcs")
	}
	if _, ok := getJSON(t, server, "/compute/v1/projects/contoso-prod/aggregated/instances?maxResults=3", "sim", nil)["items"]; !ok {
		t.Fatal("gcp instances")
	}
	if getJSON(t, server, "/devices/queries/devices/v1?limit=5", "sim", nil)["resources"] == nil {
		t.Fatal("crowdstrike devices")
	}

	faulty := mustWorld(t, Scenario{Seed: 9, People: 5, Devices: 5, Token: "sim", Faults: Faults{RateLimitPercent: 100, RetryAfter: 3}})
	limited := httptest.NewServer(faulty.Handler())
	defer limited.Close()
	response := do(t, limited, "/v1.0/users", "sim", nil)
	defer response.Body.Close()
	if response.StatusCode != 429 || response.Header.Get("Retry-After") != "3" {
		t.Fatalf("throttle %d %q", response.StatusCode, response.Header.Get("Retry-After"))
	}
	again := do(t, limited, "/v1.0/users", "sim", nil)
	defer again.Body.Close()
	if again.StatusCode != 429 {
		t.Fatal("the same request changed its fault")
	}
}

func mustWorld(t *testing.T, s Scenario) *World {
	t.Helper()
	w, err := New(s)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func getJSONArray(t *testing.T, server *httptest.Server, path, token string) []any {
	t.Helper()
	response := do(t, server, path, token, nil)
	defer response.Body.Close()
	if response.StatusCode != 200 {
		b, _ := io.ReadAll(response.Body)
		t.Fatalf("%s: %d %s", path, response.StatusCode, b)
	}
	var body []any
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body
}

func getJSON(t *testing.T, server *httptest.Server, path, token string, headers map[string]string) map[string]any {
	t.Helper()
	response := do(t, server, path, token, headers)
	defer response.Body.Close()
	if response.StatusCode != 200 {
		b, _ := io.ReadAll(response.Body)
		t.Fatalf("%s: %d %s", path, response.StatusCode, b)
	}
	var body map[string]any
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body
}

func statusOf(server *httptest.Server, path, token string, headers map[string]string) int {
	response := do(nil, server, path, token, headers)
	defer response.Body.Close()
	return response.StatusCode
}

func do(t *testing.T, server *httptest.Server, path, token string, headers map[string]string) *http.Response {
	if t != nil {
		t.Helper()
	}
	req, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
	if err != nil {
		panic(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	response, err := server.Client().Do(req)
	if err != nil {
		panic(err)
	}
	return response
}
