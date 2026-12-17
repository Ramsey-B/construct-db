package fieldvalue

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestSelectedStreamPreservesCorrelationAndCoverage(t *testing.T) {
	const shape = `{"payload":"small","tail":[{"n":9007199254740993,"owner":"red"},{"n":17,"owner":"blue"}]}`
	catalog := testCatalog(t, "default", "tenant-a", "devices", "schema-1", shape)
	payloadPath := `$["payload"]`
	payload := catalog.Fields[payloadPath]
	delete(catalog.Fields, payloadPath)
	raw := strings.Replace(shape, "small", strings.Repeat("x", 30000), 1)
	record := Record{Scope: catalog.Scope, ID: "id", Revision: 1, ContentProof: proof(raw), Source: SourceCut{TableUUID: "table", Snapshot: "cut"}, JSON: []byte(raw)}
	extractor := testExtractor(true)
	want, err := extractor.ExtractSelected(catalog, record)
	if err != nil || len(want) != 4 {
		t.Fatal("buffered oracle", len(want), err)
	}
	var streamed []Occurrence
	err = extractor.ExtractSelectedReader(context.Background(), catalog, record, strings.NewReader(raw), func(o Occurrence) error {
		streamed = append(streamed, o)
		return nil
	})
	if err != nil || len(streamed) != len(want) {
		t.Fatal("streamed occurrence count", len(streamed), err)
	}
	for _, expected := range want {
		found := false
		for _, actual := range streamed {
			found = found || reflect.DeepEqual(expected, actual)
		}
		if !found {
			t.Fatal("streamed occurrence lost exact value or member ordinal", expected.FieldID, expected.MemberLineage)
		}
	}
	catalog.Fields[payloadPath] = payload
	if err := extractor.ExtractSelectedReader(context.Background(), catalog, record, strings.NewReader(raw), func(Occurrence) error { return nil }); !errors.Is(err, ErrIncompleteCoverage) {
		t.Fatal("selected oversized payload was silently dropped", err)
	}
}

func testCatalog(t *testing.T, namespace, tenant, collection, snapshot string, documents ...string) Catalog {
	t.Helper()
	p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: collection}, Slice: "live", Snapshot: snapshot}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, document := range documents {
		if err := p.Observe([]byte(document)); err != nil {
			t.Fatal(err)
		}
	}
	catalog, err := CatalogFromSummary(namespace, p.Summary())
	if err != nil {
		t.Fatal(err)
	}
	return catalog
}

func fieldID(t *testing.T, catalog Catalog, path string) string {
	t.Helper()
	field, ok := catalog.Fields[path]
	if !ok {
		t.Fatalf("missing catalog path %s", path)
	}
	return field.ID
}

func testExtractor(retain bool) Extractor {
	return Extractor{DigestKeyID: "test-key-v1", DigestKey: []byte("0123456789abcdef0123456789abcdef"), RetainValues: retain}
}

func proof(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return stringHex(sum[:])
}

func stringHex(in []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(in)*2)
	for i, value := range in {
		out[i*2], out[i*2+1] = digits[value>>4], digits[value&15]
	}
	return string(out)
}

func TestExtractTypedOccurrencesAndCompleteArrayLineage(t *testing.T) {
	raw := `{"literal":"é","escaped":"\u00e9","decomposed":"e\u0301","users":[{"id":"u1","roles":["admin","admin"]},{"id":"u2","roles":["reader"]}],"nested":[[{"n":9007199254740993},{"n":null}]],"decimal":1.00,"enabled":true,"empty":"","nil":null}`
	catalog := testCatalog(t, "default", "tenant-a", "devices", "schema-1", raw)
	record := Record{Scope: catalog.Scope, ID: "device-1", Revision: 7, ContentProof: proof(raw), Source: SourceCut{TableUUID: "devices-table", Snapshot: "snapshot-1"}, JSON: []byte(raw)}
	occurrences, err := testExtractor(true).Extract(catalog, record)
	if err != nil {
		t.Fatal(err)
	}
	if len(occurrences) != 14 {
		t.Fatalf("occurrences=%d, want 14", len(occurrences))
	}
	byPath := map[string][]Occurrence{}
	for path, field := range catalog.Fields {
		for _, occurrence := range occurrences {
			if occurrence.FieldID == field.ID {
				byPath[path] = append(byPath[path], occurrence)
			}
		}
	}
	roles := byPath[`$["users"][]["roles"][]`]
	if len(roles) != 3 || len(roles[0].MemberLineage) != 2 || len(roles[1].MemberLineage) != 2 {
		t.Fatal("role lineage", roles)
	}
	wantArrays := []string{fieldID(t, catalog, `$["users"]`), fieldID(t, catalog, `$["users"][]["roles"]`)}
	for _, occurrence := range roles {
		if got := []string{occurrence.MemberLineage[0].ArrayFieldID, occurrence.MemberLineage[1].ArrayFieldID}; !reflect.DeepEqual(got, wantArrays) {
			t.Fatalf("array lineage=%v, want %v", got, wantArrays)
		}
	}
	if roles[0].MemberLineage[0].Ordinal != 0 || roles[0].MemberLineage[1].Ordinal != 0 || roles[1].MemberLineage[1].Ordinal != 1 {
		t.Fatal("duplicate members lost their positions", roles)
	}
	numbers := byPath[`$["nested"][][]["n"]`]
	if len(numbers) != 2 || numbers[0].Canonical == nil || *numbers[0].Canonical != "9007199254740993" || numbers[0].Type != TypeInteger || numbers[1].Type != TypeNull || len(numbers[0].MemberLineage) != 2 {
		t.Fatal("exact nested numeric/null extraction", numbers)
	}
	decimal := byPath[`$["decimal"]`]
	if len(decimal) != 1 || decimal[0].Type != TypeDecimal || decimal[0].Canonical == nil || *decimal[0].Canonical != "1" {
		t.Fatal("decimal classification", decimal)
	}
	literal, escaped := byPath[`$["literal"]`][0], byPath[`$["escaped"]`][0]
	if literal.ValueDigest != escaped.ValueDigest || literal.Canonical == nil || escaped.Canonical == nil || *literal.Canonical != *escaped.Canonical {
		t.Fatal("equivalent JSON strings did not normalize equally")
	}
	decomposed := byPath[`$["decomposed"]`][0]
	if literal.ValueDigest == decomposed.ValueDigest {
		t.Fatal("distinct Unicode strings were silently normalized")
	}

	other := record
	other.Tenant = "tenant-b"
	other.Collection = "devices"
	otherCatalog := testCatalog(t, "default", "tenant-b", "devices", "schema-1", raw)
	other.Scope = otherCatalog.Scope
	otherOccurrences, err := testExtractor(true).Extract(otherCatalog, other)
	if err != nil {
		t.Fatal(err)
	}
	var otherLiteral Occurrence
	for _, occurrence := range otherOccurrences {
		if occurrence.FieldID == fieldID(t, otherCatalog, `$["literal"]`) {
			otherLiteral = occurrence
		}
	}
	if otherLiteral.ValueDigest == literal.ValueDigest {
		t.Fatal("tenant-scoped digests matched across tenants")
	}
}

func TestDynamicExtractionMatchesPublishedSchemaIdentities(t *testing.T) {
	raw := `{"device":{"id":"d1"},"users":[{"id":"u1","roles":["admin"]}],"large":9007199254740993}`
	catalog := testCatalog(t, "default", "tenant", "assets", "schema-1", raw)
	record := Record{Scope: catalog.Scope, ID: "asset-1", Revision: 1, ContentProof: proof(raw),
		Source: SourceCut{TableUUID: "assets-table", Snapshot: "snapshot-1"}, JSON: []byte(raw)}
	bound, err := testExtractor(true).Extract(catalog, record)
	if err != nil {
		t.Fatal(err)
	}
	dynamic, err := testExtractor(true).ExtractDynamic(record)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(bound, dynamic) {
		t.Fatalf("dynamic extraction differs from schema-bound extraction\nbound=%+v\ndynamic=%+v", bound, dynamic)
	}
	for path, spec := range catalog.Fields {
		want := jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: record.Tenant, CollectionID: record.Collection}, path)
		if spec.ID != want {
			t.Fatalf("field identity drift path=%s catalog=%s dynamic=%s", path, spec.ID, want)
		}
	}
}

func TestDiscoveryCatalogAndSelectedExtraction(t *testing.T) {
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	profiler, err := jsonprofile.New(jsonprofile.Source{Collection: collection, Slice: "live", Snapshot: "schema-1"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	var documents []string
	for i := 0; i < 8; i++ {
		document := fmt.Sprintf(`{"owners":[{"id":"user-%d"},{"id":"delegate-%d"}],"account_id":%d,"created":"2026-10-%02dT12:00:00Z","tiny":%d,"enabled":true}`, i, i, 1000+i, i+1, i%2)
		documents = append(documents, document)
		if err := profiler.Observe([]byte(document)); err != nil {
			t.Fatal(err)
		}
	}

	catalog, err := CatalogFromDiscovery("default", profiler.Summary(), profiler.DiscoverySignatures())
	if err != nil {
		t.Fatal(err)
	}
	ownerPath, accountPath := `$["owners"][]["id"]`, `$["account_id"]`
	if len(catalog.Fields) != 3 || catalog.Fields[`$["tiny"]`].ID == "" || catalog.Fields[ownerPath].ID == "" || catalog.Fields[accountPath].ID == "" {
		t.Fatalf("selected fields=%v, want owner and both exact integer fields", catalog.Fields)
	}
	for _, excluded := range []string{`$["created"]`, `$["enabled"]`} {
		if _, exists := catalog.Fields[excluded]; exists {
			t.Fatalf("ineligible field enrolled: %s", excluded)
		}
	}

	raw := documents[3]
	record := Record{Scope: catalog.Scope, ID: "device-3", Revision: 1, ContentProof: proof(raw),
		Source: SourceCut{TableUUID: "devices-table", Snapshot: "snapshot-1"}, JSON: []byte(raw)}
	selected, err := testExtractor(true).ExtractSelected(catalog, record)
	if err != nil {
		t.Fatal(err)
	}
	if len(selected) != 4 {
		t.Fatalf("selected occurrences=%d, want two owners plus both integers", len(selected))
	}
	all, err := testExtractor(true).ExtractDynamic(record)
	if err != nil {
		t.Fatal(err)
	}
	wantedIDs := map[string]bool{}
	for _, spec := range catalog.Fields {
		wantedIDs[spec.ID] = true
	}
	filtered := make([]Occurrence, 0, len(selected))
	for _, occurrence := range all {
		if wantedIDs[occurrence.FieldID] {
			filtered = append(filtered, occurrence)
		}
	}
	if !reflect.DeepEqual(selected, filtered) {
		t.Fatalf("selected extraction differs from filtered full extraction\nselected=%+v\nfiltered=%+v", selected, filtered)
	}
	ownerArrayID := jsonprofile.StableFieldID(collection, `$["owners"]`)
	for _, occurrence := range selected {
		if occurrence.FieldID != catalog.Fields[ownerPath].ID {
			continue
		}
		if len(occurrence.MemberLineage) != 1 || occurrence.MemberLineage[0].ArrayFieldID != ownerArrayID {
			t.Fatalf("owner lineage=%v, want array %s", occurrence.MemberLineage, ownerArrayID)
		}
	}
}

func TestExtractSelectedValidatesUnselectedJSONInOnePass(t *testing.T) {
	valid := `{"id":"x"}`
	catalog := testCatalog(t, "default", "tenant", "objects", "schema-1", valid)
	record := Record{Scope: catalog.Scope, ID: "1", Revision: 1, ContentProof: proof(valid),
		Source: SourceCut{TableUUID: "objects-table", Snapshot: "snapshot-1"}}
	invalid := [][]byte{
		[]byte(`{"id":"x","id":"y"}`),
		[]byte(`{"id":"x","ignored":1e99999999}`),
		[]byte(`{"id":"x","ignored":"\ud800"}`),
		[]byte(`{"id":"x"} {}`),
		[]byte(strings.Repeat("[", 70) + strings.Repeat("]", 70)),
		{'"', 0xff, '"'},
	}
	for _, raw := range invalid {
		record.JSON = raw
		if values, err := testExtractor(false).ExtractSelected(catalog, record); err == nil || values != nil {
			t.Fatalf("selected extractor accepted invalid JSON %q: values=%v err=%v", raw, values, err)
		}
	}
}

func TestKnownNoiseNormalization(t *testing.T) {
	for _, value := range []string{"active", " Active ", "\tUNKNOWN\r", "00000000-0000-0000-0000-000000000000"} {
		if !KnownNoiseCanonical(value) {
			t.Fatalf("known placeholder not classified: %q", value)
		}
	}
	for _, value := range []string{"device-active", "true-id", "user-0000"} {
		if KnownNoiseCanonical(value) {
			t.Fatalf("ordinary value classified as placeholder: %q", value)
		}
	}
}

func TestExtractIsAtomicOnSchemaOrJSONFailure(t *testing.T) {
	valid := `{"id":"x"}`
	catalog := testCatalog(t, "default", "tenant", "objects", "schema-1", valid)
	record := Record{Scope: catalog.Scope, ID: "1", Revision: 1, ContentProof: proof(valid), Source: SourceCut{TableUUID: "objects-table", Snapshot: "snapshot-1"}, JSON: []byte(`{"id":"x","new":1}`)}
	if values, err := testExtractor(false).Extract(catalog, record); !errors.Is(err, ErrFieldNotFound) || values != nil {
		t.Fatalf("unknown field: values=%v err=%v", values, err)
	}
	record.JSON = []byte(`{"id":"x","id":"y"}`)
	if values, err := testExtractor(false).Extract(catalog, record); err == nil || values != nil {
		t.Fatalf("duplicate key: values=%v err=%v", values, err)
	}
}
