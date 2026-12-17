package fieldvalue

import "testing"

func TestPostingsRecoverDifferentlyNamedFieldsAndBoundCommonFanout(t *testing.T) {
	extractor := testExtractor(false)
	left := testCatalog(t, "default", "tenant", "devices", "schema-left", `{"owner":"user-7","status":"active"}`)
	right := testCatalog(t, "default", "tenant", "users", "schema-right", `{"id":"user-7","state":"active"}`)
	leftRecord := Record{Scope: left.Scope, ID: "d1", Revision: 1, ContentProof: "proof-left", Source: SourceCut{TableUUID: "left", Snapshot: "1"}, JSON: []byte(`{"owner":"user-7","status":"active"}`)}
	rightRecord := Record{Scope: right.Scope, ID: "u1", Revision: 1, ContentProof: "proof-right", Source: SourceCut{TableUUID: "right", Snapshot: "1"}, JSON: []byte(`{"id":"user-7","state":"active"}`)}
	leftValues, err := extractor.Extract(left, leftRecord)
	if err != nil {
		t.Fatal(err)
	}
	rightValues, err := extractor.Extract(right, rightRecord)
	if err != nil {
		t.Fatal(err)
	}
	postings, err := BuildPostings(append(leftValues, rightValues...))
	if err != nil {
		t.Fatal(err)
	}
	groups, err := GroupPostings(postings, 8)
	if err != nil {
		t.Fatal(err)
	}
	var ownerGroup bool
	for _, group := range groups {
		seen := map[string]bool{}
		for _, field := range group.Fields {
			seen[field.Collection+"/"+field.FieldID] = true
		}
		if seen["devices/"+fieldID(t, left, `$["owner"]`)] && seen["users/"+fieldID(t, right, `$["id"]`)] {
			ownerGroup = true
		}
	}
	if !ownerGroup {
		t.Fatal("differently named matching fields did not share a posting group", groups)
	}

	// Reuse one valid typed digest across many synthetic fields. The group keeps
	// the real fan-out but exposes only a bounded nomination window.
	base := postings[0]
	var common []ValuePosting
	for i := 0; i < 20; i++ {
		p := base
		p.Collection = "common"
		p.FieldID = string(rune('a' + i))
		common = append(common, p)
	}
	groups, err = GroupPostings(common, 4)
	if err != nil || len(groups) != 1 || !groups[0].Truncated || groups[0].TotalFields != 20 || len(groups[0].Fields) != 4 {
		t.Fatal("common posting did not remain explicitly truncated", groups, err)
	}
}

func TestPostingsPreserveOccurrenceAndParentCounts(t *testing.T) {
	catalog := testCatalog(t, "default", "tenant", "devices", "schema", `{"owners":["u1","u1","u2"]}`)
	values, err := testExtractor(false).Extract(catalog, Record{Scope: catalog.Scope, ID: "d1", Revision: 1, ContentProof: "proof", Source: SourceCut{TableUUID: "devices", Snapshot: "1"}, JSON: []byte(`{"owners":["u1","u1","u2"]}`)})
	if err != nil {
		t.Fatal(err)
	}
	postings, err := BuildPostings(values)
	if err != nil {
		t.Fatal(err)
	}
	field := fieldID(t, catalog, `$["owners"][]`)
	foundDuplicate := false
	for _, posting := range postings {
		if posting.FieldID == field && posting.Occurrences == 2 {
			foundDuplicate = posting.Records == 1
		}
	}
	if !foundDuplicate {
		t.Fatal("posting lost duplicate-occurrence versus parent distinction", postings)
	}
}
