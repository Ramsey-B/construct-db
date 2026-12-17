package lakerecords

import "testing"

func TestDecodeEnrichmentRejectsUntrustedShape(t *testing.T) {
	text, aliases, ok := decodeEnrichment([]byte(`{"version":"collection-enrichment-v1","decision":{"description":"Managed endpoints","aliases":["workstations"]}}`))
	if !ok || text != "Managed endpoints" || len(aliases) != 1 || aliases[0] != "workstations" {
		t.Fatal(text, aliases, ok)
	}
	for _, raw := range []string{
		`{"version":"other","decision":{"description":"Managed endpoints"}}`,
		`{"version":"collection-enrichment-v1","decision":{"description":""}}`,
		`{"version":"collection-enrichment-v1","decision":{"description":"ok","aliases":["a","a"]}}`,
		`{"decision":{"description":"Managed endpoints"}}`,
	} {
		if _, _, ok = decodeEnrichment([]byte(raw)); ok {
			t.Fatal("accepted", raw)
		}
	}
}
