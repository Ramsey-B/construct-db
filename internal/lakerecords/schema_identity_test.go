package lakerecords

import (
	"encoding/json"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestSchemaIdentityInvalidatesV2PagingCatalogs(t *testing.T) {
	id := jsonprofile.Collection{TenantID: "tenant", CollectionID: "collection"}
	snapshot := TableSnapshot{TableUUID: "table", SnapshotID: 42}
	legacy, _ := json.Marshal(struct {
		Collection jsonprofile.Collection
		Version    string
		TableUUID  string
		SnapshotID int64
	}{id, "iceberg-schema-source-v2", snapshot.TableUUID, snapshot.SnapshotID})
	if got := schemaSnapshotIdentity(id, snapshot); got.Snapshot == hashString(string(legacy)) {
		t.Fatal("V2 schema catalog was not invalidated")
	}
}

func TestSchemaIdentityUsesNativeSnapshotNotMetadataAddress(t *testing.T) {
	s := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 7, MetadataLocation: "s3://b/old.metadata.json"}
	c := QueryCut{reader: &QueryReader{}, tenant: "t", tables: map[string]TableSnapshot{"c": s}}
	before, e := c.SchemaIdentity("c")
	if e != nil {
		t.Fatal(e)
	}
	s.MetadataLocation = "s3://b/new.metadata.json"
	c.tables["c"] = s
	after, _ := c.SchemaIdentity("c")
	if before != after {
		t.Fatal("metadata-only commit invalidated evidence")
	}
	s.SnapshotID++
	c.tables["c"] = s
	after, _ = c.SchemaIdentity("c")
	if before == after {
		t.Fatal("new snapshot reused evidence")
	}
	s.SnapshotID--
	s.TableUUID = "00000000-0000-0000-0000-000000000002"
	c.tables["c"] = s
	after, _ = c.SchemaIdentity("c")
	if before == after {
		t.Fatal("recreated table reused evidence")
	}
	c.tenant = "other"
	after, _ = c.SchemaIdentity("c")
	if before == after {
		t.Fatal("tenant reused evidence")
	}
}
