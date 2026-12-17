package fieldvalue

import "testing"

func TestWriteBatchBindsEveryOccurrenceToOneSource(t *testing.T) {
	raw := `{"id":"user-1","owners":["a","b"]}`
	catalog := testCatalog(t, "default", "tenant", "devices", "schema-1", raw)
	record := Record{Scope: catalog.Scope, ID: "device-1", Revision: 2, ContentProof: proof(raw),
		Source: SourceCut{TableUUID: "devices-table", Snapshot: "snapshot-2"}, JSON: []byte(raw)}
	occurrences, err := testExtractor(true).Extract(catalog, record)
	if err != nil {
		t.Fatal(err)
	}
	batch := WriteBatch{Scope: record.Scope, Source: record.Source, Records: []RecordMutation{{
		RecordID: record.ID, Revision: record.Revision, ContentProof: record.ContentProof, Occurrences: occurrences,
	}}}
	if !batch.Valid() {
		t.Fatal("valid extracted batch rejected")
	}
	bad := batch
	bad.Records = append([]RecordMutation(nil), batch.Records...)
	bad.Records[0].Occurrences = append([]Occurrence(nil), occurrences...)
	bad.Records[0].Occurrences[0].Origin.Snapshot = "another-snapshot"
	if bad.Valid() {
		t.Fatal("mixed source cuts accepted")
	}
	bad = batch
	bad.Records = append(bad.Records, bad.Records[0])
	if bad.Valid() {
		t.Fatal("duplicate record mutation accepted")
	}
	deleted := WriteBatch{Scope: record.Scope, Source: record.Source, Records: []RecordMutation{{
		RecordID: record.ID, Revision: 3, ContentProof: proof(""), Deleted: true,
	}}}
	if !deleted.Valid() {
		t.Fatal("valid delete rejected")
	}
	deleted.Records[0].Occurrences = occurrences[:1]
	if deleted.Valid() {
		t.Fatal("delete with occurrences accepted")
	}
}
