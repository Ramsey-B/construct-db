package architecture

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

//go:embed integration_inventory.json
var inventoryJSON []byte

type inventoryPage struct {
	Provider   string          `json:"provider"`
	Account    string          `json:"account"`
	Collection string          `json:"collection"`
	Parent     string          `json:"parent"`
	CapturedAt string          `json:"captured_at"`
	Path       []string        `json:"path"`
	IDFields   []string        `json:"id_fields"`
	Response   json.RawMessage `json:"response"`
}

// Fixture-only envelope extraction. No provider switch, HTTP client, inferred
// relationship, lossy float conversion, or modifications to the resource payload.
func inventoryItems(raw json.RawMessage, path []string) ([]json.RawMessage, error) {
	if len(path) == 0 {
		var items []json.RawMessage
		err := json.Unmarshal(raw, &items)
		if err == nil && items == nil {
			err = fmt.Errorf("null page is not an empty collection")
		}
		return items, err
	}
	if path[0] == "*" {
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, err
		}
		if items == nil {
			return nil, fmt.Errorf("null wildcard parent is not an empty collection")
		}
		var out []json.RawMessage
		for _, item := range items {
			v, err := inventoryItems(item, path[1:])
			if err != nil {
				return nil, err
			}
			out = append(out, v...)
		}
		return out, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	v, ok := obj[path[0]]
	if !ok {
		return nil, fmt.Errorf("missing envelope field %q", path[0])
	}
	return inventoryItems(v, path[1:])
}

func inventoryID(p inventoryPage, raw json.RawMessage) (string, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return "", err
	}
	parts := []string{p.Provider, p.Account, p.Collection, p.Parent}
	if p.Provider == "" || p.Account == "" || p.Collection == "" || len(p.IDFields) == 0 {
		return "", fmt.Errorf("missing fixture identity scope")
	}
	for _, field := range p.IDFields {
		var value string
		if err := json.Unmarshal(obj[field], &value); err != nil || value == "" {
			return "", fmt.Errorf("invalid identity field %q", field)
		}
		parts = append(parts, value)
	}
	b, err := json.Marshal(parts)
	return string(b), err
}

func inventoryRecords(copies int) ([]records.Input, int, error) {
	if copies < 1 || copies > 128 {
		return nil, 0, fmt.Errorf("inventory copies must be 1..128")
	}
	var out []records.Input
	duplicates := 0
	for site := 0; site < copies; site++ {
		var pack struct {
			Version string          `json:"version"`
			Pages   []inventoryPage `json:"pages"`
		}
		siteID := fmt.Sprintf("%06d", site)
		if err := json.Unmarshal([]byte(strings.ReplaceAll(string(inventoryJSON), "@SITE@", siteID)), &pack); err != nil {
			return nil, 0, err
		}
		if pack.Version != "integration-inventory-v1-development" {
			return nil, 0, fmt.Errorf("unsupported fixture version")
		}
		seen := map[string]records.Input{}
		for _, page := range pack.Pages {
			if page.CapturedAt == "" {
				page.CapturedAt = "2026-09-09T10:00:00Z"
			}
			if _, err := time.Parse(time.RFC3339Nano, page.CapturedAt); err != nil {
				return nil, 0, err
			}
			items, err := inventoryItems(page.Response, page.Path)
			if err != nil {
				return nil, 0, err
			}
			meta, _ := json.Marshal(map[string]string{"integration": page.Provider, "integration_account": page.Account, "object_type": page.Collection, "parent_id": page.Parent, "site": siteID})
			for _, raw := range items {
				id, err := inventoryID(page, raw)
				if err != nil {
					return nil, 0, err
				}
				canonical, err := records.CanonicalJSON(raw)
				if err != nil {
					return nil, 0, err
				}
				in := records.Input{RecordID: id, Data: canonical, Metadata: meta, SourceObservedAt: page.CapturedAt}
				if prior, ok := seen[id]; ok {
					if string(prior.Data) != string(in.Data) || string(prior.Metadata) != string(in.Metadata) {
						return nil, 0, fmt.Errorf("conflicting fixture replay %s", id)
					}
					duplicates++
					continue
				}
				seen[id] = in
				out = append(out, in)
			}
		}
	}
	return out, duplicates, nil
}

func TestIntegrationInventoryFixture(t *testing.T) {
	a, duplicates, err := inventoryRecords(2)
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := inventoryRecords(2)
	if err != nil || !reflect.DeepEqual(a, b) || duplicates != 2 {
		t.Fatal("non-deterministic or missing replay fixture", duplicates, err)
	}
	providers := map[string]bool{}
	seen := map[string]bool{}
	for _, in := range a {
		var m map[string]string
		if err := json.Unmarshal(in.Metadata, &m); err != nil {
			t.Fatal(err)
		}
		providers[m["integration"]] = true
		if seen[in.RecordID] {
			t.Fatal("identity collision")
		}
		seen[in.RecordID] = true
	}
	if len(providers) != 8 {
		t.Fatal("missing provider/generic coverage", providers)
	}
	for _, n := range []int{0, 129} {
		if _, _, err := inventoryRecords(n); err == nil {
			t.Fatal("unbounded generator")
		}
	}
	for _, raw := range []string{`{}`, `{"value":null}`, `{"value":{}}`} {
		if _, err := inventoryItems(json.RawMessage(raw), []string{"value"}); err == nil {
			t.Fatal("bad envelope accepted", raw)
		}
	}
	if v, err := inventoryItems(json.RawMessage(`{"value":[]}`), []string{"value"}); err != nil || len(v) != 0 {
		t.Fatal(v, err)
	}
}

// Trusted fixture queries, not a public SQL API or automatic schema mapping.
// Site selects the explicitly paired source accounts for this synthetic customer.
const inventoryCTE = `WITH live AS MATERIALIZED (
 SELECT id,data::JSON d,metadata::JSON m,source_observed_at observed_at FROM lake.current_records WHERE tenant=$1 AND NOT deleted
), scoped AS MATERIALIZED (SELECT * FROM live WHERE json_extract_string(m,'$.site')=$2),
 users AS (SELECT * FROM scoped WHERE json_extract_string(m,'$.integration')='entra' AND json_extract_string(m,'$.object_type')='users'),
 devices AS (SELECT * FROM scoped WHERE json_extract_string(m,'$.integration')='intune' AND json_extract_string(m,'$.object_type')='managedDevices'),
 directory_devices AS (SELECT * FROM scoped WHERE json_extract_string(m,'$.integration')='entra' AND json_extract_string(m,'$.object_type')='devices'),
 apps AS (SELECT * FROM scoped WHERE json_extract_string(m,'$.integration')='intune' AND json_extract_string(m,'$.object_type')='detectedApps'),
 memberships AS (SELECT * FROM scoped WHERE json_extract_string(m,'$.integration')='intune' AND json_extract_string(m,'$.object_type')='detectedAppDevices'),
 machines AS (SELECT * FROM scoped WHERE json_extract_string(m,'$.integration')='defender' AND json_extract_string(m,'$.object_type')='machines'),
 software AS (SELECT * FROM scoped WHERE json_extract_string(m,'$.integration')='defender' AND json_extract_string(m,'$.object_type')='softwareInventory'),
 installations AS (
 SELECT json_extract_string(v.d,'$.id') AS device_id, json_extract_string(a.d,'$.displayName') AS name, json_extract_string(a.d,'$.version') AS version,e.observed_at
 FROM devices v JOIN memberships e ON json_extract_string(v.d,'$.id')=json_extract_string(e.d,'$.id') AND json_extract_string(v.m,'$.integration_account')=json_extract_string(e.m,'$.integration_account')
 JOIN apps a ON json_extract_string(e.m,'$.parent_id')=json_extract_string(a.d,'$.id') AND json_extract_string(e.m,'$.integration_account')=json_extract_string(a.m,'$.integration_account')
), laptop AS (
 SELECT v.* FROM users u JOIN devices v ON json_extract_string(u.d,'$.id')=json_extract_string(v.d,'$.userId') AND json_extract_string(u.m,'$.integration_account')=json_extract_string(v.m,'$.integration_account')
 WHERE json_extract_string(u.d,'$.id')='user-ramsey' AND json_extract_string(v.d,'$.deviceName')='RAMSEY-LAPTOP'
)
`

type inventoryCase struct {
	ID, Question, Outcome, SQL string
	Want, AfterDelete          []string
}

func inventoryCases() []inventoryCase {
	labEvidence, err := records.CanonicalJSON([]byte(`{"measurements":[{"analyte":"lead","unit":"ppm","value":0.123456789123456781},{"analyte":"copper","unit":"ppb","value":7}],"sample_id":"sample-1"}`))
	if err != nil {
		panic(err)
	} // Fixed authored fixture, not caller input.
	return []inventoryCase{
		{"counting-scope", "How many devices have Notepad++ installed? No inventory source or cross-source identity policy supplied.", "clarify_counting_scope_do_not_sum_sources", `SELECT 'intune|'||count(DISTINCT device_id)::VARCHAR FROM installations WHERE name='Notepad++'
UNION ALL SELECT 'defender|'||count(DISTINCT json_extract_string(d,'$.deviceId'))::VARCHAR FROM software WHERE json_extract_string(d,'$.softwareName')='notepad++'
UNION ALL SELECT 'aws|'||count(DISTINCT json_extract_string(m,'$.parent_id'))::VARCHAR FROM scoped WHERE json_extract_string(m,'$.integration')='aws' AND json_extract_string(m,'$.object_type')='applications' AND json_extract_string(d,'$.Name')='Notepad++' ORDER BY 1`, []string{"aws|1", "defender|1", "intune|3"}, []string{"aws|1", "defender|1", "intune|2"}},
		{"source-provenance", "Show conflicting Notepad++ observations for Ramsey's resolved laptop, with source and capture time; do not silently choose a winner.", "preserve_conflicting_source_evidence", `SELECT 'intune|'||i.version||'|'||i.observed_at FROM laptop v JOIN installations i ON i.device_id=json_extract_string(v.d,'$.id') WHERE i.name='Notepad++'
UNION ALL SELECT 'defender|'||json_extract_string(s.d,'$.softwareVersion')||'|'||s.observed_at FROM laptop v JOIN machines m ON json_extract_string(v.d,'$.azureADDeviceId')=json_extract_string(m.d,'$.aadDeviceId') AND json_extract_string(v.m,'$.integration_account')=json_extract_string(m.m,'$.integration_account') JOIN software s ON json_extract_string(s.d,'$.deviceId')=json_extract_string(m.d,'$.id') AND json_extract_string(s.m,'$.integration_account')=json_extract_string(m.m,'$.integration_account') WHERE json_extract_string(s.d,'$.softwareName')='notepad++' ORDER BY 1`, []string{"defender|8.7.0|2026-09-08T10:00:00Z", "intune|8.6.9|2026-09-09T10:00:00Z"}, []string{"defender|8.7.0|2026-09-08T10:00:00Z"}},
		{"notepad-devices", "How many Intune devices have Notepad++ installed, any version?", "exact_within_supplied_intune_evidence", `SELECT count(DISTINCT device_id)::VARCHAR FROM installations WHERE name='Notepad++'`, []string{"3"}, []string{"2"}},
		{"notepad-version", "Which Intune devices have Notepad++ 8.6.9 installed?", "exact_within_supplied_intune_evidence", `SELECT DISTINCT device_id FROM installations WHERE name='Notepad++' AND version='8.6.9' ORDER BY 1`, []string{"managed-1", "managed-2"}, []string{"managed-2"}},
		{"laptop-intune", "What software does Ramsey's laptop have? Context: directory-000000, Entra user-ramsey, RAMSEY-LAPTOP, Intune observations.", "source_scoped_answer", `SELECT DISTINCT i.name||'|'||i.version FROM laptop v JOIN installations i ON i.device_id=json_extract_string(v.d,'$.id') ORDER BY 1`, []string{"Firefox|123.0", "Notepad++|8.6.9"}, []string{"Firefox|123.0"}},
		{"laptop-defender", "What does Defender report for that same laptop? Preserve source/version differences.", "source_scoped_conflicting_observation", `SELECT DISTINCT json_extract_string(s.d,'$.softwareName')||'|'||json_extract_string(s.d,'$.softwareVersion') FROM laptop v JOIN machines m ON json_extract_string(v.d,'$.azureADDeviceId')=json_extract_string(m.d,'$.aadDeviceId') AND json_extract_string(v.m,'$.integration_account')=json_extract_string(m.m,'$.integration_account') JOIN software s ON json_extract_string(s.d,'$.deviceId')=json_extract_string(m.d,'$.id') AND json_extract_string(s.m,'$.integration_account')=json_extract_string(m.m,'$.integration_account') ORDER BY 1`, []string{"firefox|123.0", "notepad++|8.7.0"}, nil},
		{"directory-id", "Which Entra directory objects correspond to these Intune devices?", "explicit_external_device_id_relation", `SELECT json_extract_string(v.d,'$.id')||'|'||json_extract_string(e.d,'$.id') FROM devices v JOIN directory_devices e ON json_extract_string(v.d,'$.azureADDeviceId')=json_extract_string(e.d,'$.deviceId') AND json_extract_string(v.m,'$.integration_account')=json_extract_string(e.m,'$.integration_account') ORDER BY 1`, []string{"managed-1|directory-object-1", "managed-2|directory-object-2"}, nil},
		{"ambiguous-person", "What software does Ramsey's laptop have? No resolved identity supplied.", "clarify_person", `SELECT json_extract_string(d,'$.id') FROM users WHERE json_extract_string(d,'$.displayName') LIKE 'Ramsey %' ORDER BY 1`, []string{"user-other", "user-ramsey"}, nil},
		{"candidate-login", "Which Okta logins match Entra UPNs in these explicitly paired accounts? Candidates only, not proven identity.", "candidate_relationship", `SELECT json_extract_string(o.d,'$.id')||'|'||json_extract_string(u.d,'$.id') FROM scoped o JOIN users u ON json_extract_string(o.d,'$.profile.login')=json_extract_string(u.d,'$.userPrincipalName') WHERE json_extract_string(o.m,'$.integration')='okta' AND json_extract_string(o.m,'$.object_type')='users' ORDER BY 1`, []string{"00u-other|user-other", "00u-ramsey|user-ramsey"}, nil},
		{"hostname-collision", "Which CrowdStrike record represents RAMSEY-LAPTOP if only hostname is known?", "clarify_identity", `SELECT json_extract_string(d,'$.device_id') FROM scoped WHERE json_extract_string(m,'$.integration')='crowdstrike' AND json_extract_string(d,'$.hostname')='RAMSEY-LAPTOP' ORDER BY 1`, []string{"falcon-1", "falcon-2"}, nil},
		{"aws-owner", "Which EC2 instances have an Owner tag exactly matching Ramsey's email? Same tag element required.", "tag_evidence_not_human_ownership_proof", `SELECT json_extract_string(d,'$.InstanceId') FROM scoped s WHERE json_extract_string(m,'$.integration')='aws' AND json_extract_string(m,'$.object_type')='instances' AND EXISTS(SELECT 1 FROM json_each(s.d,'$.Tags') e WHERE json_extract_string(e.value,'$.Key')='Owner' AND json_extract_string(e.value,'$.Value')='ramsey@site-000000.example.invalid') ORDER BY 1`, []string{"i-00000000000000002"}, nil},
		{"aws-inventory", "Which EC2 instance has the SSM Notepad++ application observation?", "request_parent_context_relation", `SELECT json_extract_string(v.d,'$.InstanceId') FROM scoped v JOIN scoped a ON json_extract_string(v.d,'$.InstanceId')=json_extract_string(a.m,'$.parent_id') AND json_extract_string(v.m,'$.integration_account')=json_extract_string(a.m,'$.integration_account') WHERE json_extract_string(v.m,'$.integration')='aws' AND json_extract_string(v.m,'$.object_type')='instances' AND json_extract_string(a.m,'$.integration')='aws' AND json_extract_string(a.m,'$.object_type')='applications' AND json_extract_string(a.d,'$.Name')='Notepad++' ORDER BY 1`, []string{"i-00000000000000002"}, nil},
		{"gcp-nested-interface", "Which GCP instances have an external NAT address on nic0, not another interface?", "nested_array_correlation", `SELECT json_extract_string(d,'$.id') FROM scoped s WHERE json_extract_string(m,'$.integration')='gcp' AND EXISTS(SELECT 1 FROM json_each(s.d,'$.networkInterfaces') n WHERE json_extract_string(n.value,'$.name')='nic0' AND EXISTS(SELECT 1 FROM json_each(n.value,'$.accessConfigs') a WHERE json_extract_string(a.value,'$.natIP') IS NOT NULL)) ORDER BY 1`, []string{"9007199254740994"}, nil},
		{"unknown-inventory", "Which Intune devices have no supplied app membership? Do not label them software-free.", "unknown_not_negative_evidence", `SELECT json_extract_string(v.d,'$.id') FROM devices v WHERE NOT EXISTS(SELECT 1 FROM installations i WHERE i.device_id=json_extract_string(v.d,'$.id')) ORDER BY 1`, []string{"managed-4"}, nil},
		{"generic-lab", "Return exact raw evidence for samples with a lead measurement in ppm; do not numerically evaluate unprojected JSON values.", "lossless_evidence_numeric_projection_required", `SELECT s.d::VARCHAR FROM scoped s WHERE json_extract_string(m,'$.integration')='example' AND EXISTS(SELECT 1 FROM json_each(s.d,'$.measurements') e WHERE json_extract_string(e.value,'$.analyte')='lead' AND json_extract_string(e.value,'$.unit')='ppm')`, []string{string(labEvidence)}, nil},
	}
}

type inventoryQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func inventoryRows(ctx context.Context, db inventoryQueryer, sql string, tenant, site string) ([]string, error) {
	rows, err := db.QueryContext(ctx, inventoryCTE+sql, tenant, site)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func TestAuthorityIntegrationInventory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	copies := 2
	if raw := os.Getenv("PROBE_INVENTORY_COPIES"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatal(err)
		}
		copies = n
	}
	inputs, duplicates, err := inventoryRecords(copies)
	if err != nil {
		t.Fatal(err)
	}
	p := publisher(t, ctx, f)
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		for start := 0; start < len(inputs); start += 128 {
			end := start + 128
			if end > len(inputs) {
				end = len(inputs)
			}
			mustWrite(t, ctx, f.s, tenant, inputs[start:end], false, fmt.Sprint(start))
			drain(t, ctx, p, tenant)
		}
	}
	// Raw resources survive extraction, canonicalization and set-based publication.
	rows, err := f.lake.QueryContext(ctx, "SELECT id,data FROM lake.current_records WHERE tenant='tenant-a' AND NOT deleted")
	if err != nil {
		t.Fatal(err)
	}
	wantRaw := map[string]string{}
	for _, in := range inputs {
		wantRaw[in.RecordID] = string(in.Data)
	}
	for rows.Next() {
		var id, data string
		if err := rows.Scan(&id, &data); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		if wantRaw[id] != data {
			rows.Close()
			t.Fatalf("raw fixture changed: %s", id)
		}
		delete(wantRaw, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(wantRaw) != 0 {
		t.Fatal("raw preservation", len(wantRaw), err)
	}
	before, err := f.s.Status(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	for start := 0; start < len(inputs); start += 128 {
		end := start + 128
		if end > len(inputs) {
			end = len(inputs)
		}
		r := mustWrite(t, ctx, f.s, "tenant-a", inputs[start:end], false, fmt.Sprintf("reingest-%d", start))
		if r.Token != before.Accepted {
			t.Fatal("identical reingestion changed prefix")
		}
	}
	reader := openLake(t, ctx, f.binding, false)
	pinned, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Rollback()
	cases := inventoryCases()
	check := func(db inventoryQueryer, deleted bool) {
		t.Helper()
		for _, c := range cases {
			want := c.Want
			if deleted && c.AfterDelete != nil {
				want = c.AfterDelete
			}
			got, err := inventoryRows(ctx, db, c.SQL, "tenant-a", "000000")
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s (%s): got=%v want=%v err=%v", c.ID, c.Outcome, got, want, err)
			}
		}
	}
	check(pinned, false)
	// Keep the discovered limitation visible. The raw-evidence assertion above
	// still compares every original digit, not a rounded expected value.
	unsafeNumber, err := inventoryRows(ctx, pinned, `SELECT json_extract_string(e.value,'$.value') FROM scoped s,json_each(s.d,'$.measurements') e WHERE json_extract_string(m,'$.integration')='example' AND json_extract_string(e.value,'$.analyte')='lead' AND json_extract_string(e.value,'$.unit')='ppm'`, "tenant-a", "000000")
	if err != nil || len(unsafeNumber) != 1 {
		t.Fatal("numeric capability probe", unsafeNumber, err)
	}
	observedNumber, err := records.CanonicalJSON([]byte(unsafeNumber[0]))
	if err != nil {
		t.Fatal(err)
	}
	exactNumber, _ := records.CanonicalJSON([]byte("0.123456789123456781"))
	if string(observedNumber) != string(exactNumber) {
		t.Logf("CAPABILITY exact_json_array_numeric_extraction=false expected=0.123456789123456781 observed=%s; use qualified lossless route, never this numeric extraction path", unsafeNumber[0])
	} else {
		t.Log("CAPABILITY exact_json_array_numeric_extraction=true for this single fixture; broader qualification still required")
	}
	// Exercise the fallback against the same raw fixture, including its opaque
	// tuple ID. Candidate discovery here uses only trusted source/site strings.
	labIDs, err := inventoryRows(ctx, pinned, `SELECT id FROM scoped WHERE json_extract_string(m,'$.integration')='example'`, "tenant-a", "000000")
	if err != nil || len(labIDs) != 1 {
		t.Fatal("laboratory candidate scope", labIDs, err)
	}
	lab, err := authority.ReadExactNumbers(ctx, pinned, "tenant-a", labIDs,
		[]records.Segment{{Key: "measurements"}, {Array: true}, {Key: "value"}},
		authority.ExactNumberLimits{MaxRecords: 1, MaxBytes: 16 << 10, MaxCells: 10})
	if err != nil || len(lab) != 1 || len(lab[0].Cells) != 2 {
		t.Fatal("lossless laboratory projection", lab, err)
	}
	lead := lab[0].Cells[0]
	if lead.State != "number" || lead.Decimal != "0.123456789123456781" || !reflect.DeepEqual(lead.Ordinals, []int{0}) {
		t.Fatal("laboratory precision/ancestry changed", lead)
	}
	t.Log("CAPABILITY bounded_exact_numeric_fallback=true for original laboratory fixture")
	// Wrong joins must actually disagree, proving these are discriminating cases.
	bad, err := inventoryRows(ctx, pinned, `SELECT count(*)::VARCHAR FROM devices v JOIN directory_devices e ON json_extract_string(v.d,'$.azureADDeviceId')=json_extract_string(e.d,'$.id')`, "tenant-a", "000000")
	if err != nil || !reflect.DeepEqual(bad, []string{"0"}) {
		t.Fatal("wrong-ID trap missing", bad, err)
	}
	var victim records.Input
	for _, in := range inputs {
		var m map[string]string
		var d map[string]json.RawMessage
		_ = json.Unmarshal(in.Metadata, &m)
		_ = json.Unmarshal(in.Data, &d)
		if m["site"] == "000000" && m["object_type"] == "detectedAppDevices" && m["parent_id"] == "app-npp" && string(d["id"]) == `"managed-1"` {
			victim = in
		}
	}
	if victim.RecordID == "" {
		t.Fatal("missing mutation fixture")
	}
	mustWrite(t, ctx, f.s, "tenant-a", []records.Input{{RecordID: victim.RecordID}}, true, "remove-membership")
	drain(t, ctx, p, "tenant-a")
	check(f.lake, true)
	check(pinned, false)
	// Identical IDs in the second tenant do not refill the deleted relationship.
	var countSQL string
	for _, c := range cases {
		if c.ID == "notepad-devices" {
			countSQL = c.SQL
		}
	}
	got, err := inventoryRows(ctx, f.lake, countSQL, "tenant-b", "000000")
	if err != nil || !reflect.DeepEqual(got, []string{"3"}) {
		t.Fatal("tenant boundary", got, err)
	}
	if copies > 1 {
		got, err = inventoryRows(ctx, f.lake, countSQL, "tenant-a", "000001")
		if err != nil || !reflect.DeepEqual(got, []string{"3"}) {
			t.Fatal("account boundary", got, err)
		}
	}
	mustWrite(t, ctx, f.s, "tenant-a", []records.Input{victim}, false, "restore-membership")
	drain(t, ctx, p, "tenant-a")
	check(f.lake, false)
	ids := []string{}
	for _, c := range cases {
		ids = append(ids, c.ID)
	}
	sort.Strings(ids)
	t.Logf("INVENTORY_RESULT copies=%d unique_records_per_tenant=%d tenants=2 duplicate_page_resources=%d cases=%d ids=%v; deterministic SQL/oracle qualification, not model accuracy or capacity", copies, len(inputs), duplicates, len(cases), ids)
}
