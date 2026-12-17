package sourcesim

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestVendorAuthErrorsSelectAndEntities(t *testing.T) {
	world := mustWorld(t, Scenario{Seed: 1, People: 40, Devices: 80, Token: "sim"})
	server := httptest.NewServer(world.Handler())
	defer server.Close()

	token := postForm(t, server, "/oauth2/v2.0/token", url.Values{
		"grant_type": {"client_credentials"}, "client_id": {"construct"}, "client_secret": {"sim"},
	})
	if token["access_token"] != "sim" || token["token_type"] != "Bearer" {
		t.Fatalf("microsoft token: %v", token)
	}
	denied := postStatus(t, server, "/oauth2/token", url.Values{"grant_type": {"client_credentials"}, "client_secret": {"nope"}})
	if denied.status != 401 || denied.body["errors"] == nil {
		t.Fatalf("falcon token error: %d %v", denied.status, denied.body)
	}
	if statusOf(server, "/api/v1/users?limit=1", "", map[string]string{"Authorization": "SSWS sim"}) != 200 {
		t.Fatal("okta SSWS token was rejected")
	}
	awsAuth := "AWS4-HMAC-SHA256 Credential=sim/20261117/us-east-1/ec2/aws4_request, SignedHeaders=host, Signature=deadbeef"
	if _, ok := getJSON(t, server, "/aws/ec2?Action=DescribeVpcs&MaxResults=1", "", map[string]string{"Authorization": awsAuth})["Vpcs"]; !ok {
		t.Fatal("aws sigv4 credential was rejected")
	}

	selected := getJSON(t, server, "/v1.0/devices?$top=1&$select=id,deviceId", "sim", nil)
	device := selected["value"].([]any)[0].(map[string]any)
	if _, ok := device["deviceId"]; !ok || device["displayName"] != nil {
		t.Fatalf("$select on devices: %v", device)
	}
	managed := getJSON(t, server, "/v1.0/deviceManagement/managedDevices?$top=1&$select=id,serialNumber", "sim", nil)
	row := managed["value"].([]any)[0].(map[string]any)
	if _, ok := row["serialNumber"]; !ok || row["deviceName"] != nil {
		t.Fatalf("$select on intune: %v", row)
	}

	queried := getJSON(t, server, "/devices/queries/devices/v1?limit=1", "sim", nil)
	id := queried["resources"].([]any)[0].(string)
	entities := getJSON(t, server, "/devices/entities/devices/v2?ids="+id, "sim", nil)
	if entities["resources"].([]any)[0].(map[string]any)["device_id"] != id {
		t.Fatal("entities did not return the queried device")
	}

	okta := do(t, server, "/api/v1/users?limit=1", "sim", nil)
	defer okta.Body.Close()
	if okta.Header.Get("X-Rate-Limit-Limit") != "1000" {
		t.Fatal("okta rate-limit headers")
	}
	xml := do(t, server, "/aws/ec2?Action=DescribeVpcs&Version=2016-11-15&MaxResults=1", "sim", nil)
	defer xml.Body.Close()
	raw, _ := io.ReadAll(xml.Body)
	if xml.StatusCode != 200 || !strings.Contains(string(raw), "<vpcSet>") || !strings.Contains(string(raw), "<vpcId>") {
		t.Fatalf("ec2 xml: %d %s", xml.StatusCode, raw)
	}
}

func TestBatchDeltaGenerationAndExpiry(t *testing.T) {
	throttled := mustWorld(t, Scenario{Seed: 3, People: 10, Devices: 10, Token: "sim", Faults: Faults{RateLimitPercent: 100, RetryAfter: 2}})
	limited := httptest.NewServer(throttled.Handler())
	defer limited.Close()
	aws := do(t, limited, "/aws/ec2?Action=DescribeVpcs&MaxResults=1", "sim", nil)
	defer aws.Body.Close()
	awsBody := decodeObject(t, aws)
	if aws.StatusCode != 400 || awsBody["Error"].(map[string]any)["Code"] != "RequestLimitExceeded" {
		t.Fatalf("aws throttle: %d %v", aws.StatusCode, awsBody)
	}
	graph := do(t, limited, "/v1.0/users?$top=1", "sim", nil)
	defer graph.Body.Close()
	if graph.StatusCode != 429 || graph.Header.Get("Retry-After") != "2" {
		t.Fatalf("graph throttle: %d", graph.StatusCode)
	}

	world := mustWorld(t, Scenario{Seed: 1, People: 40, Devices: 80, Token: "sim"})
	server := httptest.NewServer(world.Handler())
	defer server.Close()
	batch := postJSON(t, server, "/v1.0/$batch", `{"requests":[
		{"id":"1","method":"GET","url":"/users?$top=1"},
		{"id":"2","method":"GET","url":"/users?$top=1"},
		{"id":"3","method":"GET","url":"/users?$top=1"},
		{"id":"4","method":"GET","url":"/users?$top=1"},
		{"id":"5","method":"GET","url":"/users?$top=1"}
	]}`)
	parts := batch["responses"].([]any)
	if len(parts) != 5 || parts[0].(map[string]any)["status"].(float64) != 200 || parts[4].(map[string]any)["status"].(float64) != 429 {
		t.Fatalf("batch parts: %#v", parts)
	}

	link := followDelta(t, server, "/v1.0/users/delta?$top=50")
	postJSON(t, server, "/_oracle/generation", `{"generation":1}`)
	changed := getJSON(t, server, "/v1.0/users/delta?$deltatoken="+deltaToken(link), "sim", nil)
	removed := 0
	for _, item := range changed["value"].([]any) {
		if item.(map[string]any)["@removed"] != nil {
			removed++
		}
	}
	if removed == 0 {
		t.Fatal("generation change produced no deleted users")
	}

	expiring := mustWorld(t, Scenario{Seed: 1, People: 20, Devices: 20, Token: "sim", CursorTTL: -time.Second})
	short := httptest.NewServer(expiring.Handler())
	defer short.Close()
	page := getJSON(t, short, "/v1.0/users?$top=1", "sim", nil)
	next := page["@odata.nextLink"].(string)
	expired := do(t, short, next[strings.Index(next, "/v1.0/"):], "sim", nil)
	defer expired.Body.Close()
	if expired.StatusCode != 410 {
		body, _ := io.ReadAll(expired.Body)
		t.Fatalf("expired skip token: %d %s", expired.StatusCode, body)
	}
}

func followDelta(t *testing.T, server *httptest.Server, path string) string {
	t.Helper()
	page := getJSON(t, server, path, "sim", nil)
	for page["@odata.deltaLink"] == nil {
		next := page["@odata.nextLink"].(string)
		page = getJSON(t, server, next[strings.Index(next, "/v1.0/"):], "sim", nil)
	}
	return page["@odata.deltaLink"].(string)
}

func deltaToken(link string) string {
	return link[strings.Index(link, "$deltatoken=")+len("$deltatoken="):]
}

func postForm(t *testing.T, server *httptest.Server, path string, form url.Values) map[string]any {
	t.Helper()
	got := postStatus(t, server, path, form)
	if got.status != 200 {
		t.Fatalf("%s: %d %v", path, got.status, got.body)
	}
	return got.body
}

type posted struct {
	status int
	body   map[string]any
}

func postStatus(t *testing.T, server *httptest.Server, path string, form url.Values) posted {
	t.Helper()
	response, err := http.PostForm(server.URL+path, form)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	return posted{status: response.StatusCode, body: decodeObject(t, response)}
}

func postJSON(t *testing.T, server *httptest.Server, path, payload string) map[string]any {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer sim")
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body := decodeObject(t, response)
	if response.StatusCode != 200 {
		t.Fatalf("%s: %d %v", path, response.StatusCode, body)
	}
	return body
}

func decodeObject(t *testing.T, response *http.Response) map[string]any {
	t.Helper()
	var body map[string]any
	raw, _ := io.ReadAll(response.Body)
	if len(raw) == 0 {
		return map[string]any{}
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return body
}
