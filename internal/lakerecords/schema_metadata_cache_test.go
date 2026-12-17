package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

// Miss/hit boundary only; actual persistence and eviction are tested against
// PostgreSQL in TestLakeSchemaMetadataCache. Any write in these cases is a bug.
type metadataReadConnector struct {
	claimConnector
	values []driver.Value
}

func (c *metadataReadConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *metadataReadConnector) Begin() (driver.Tx, error) {
	c.t.Error("unexpected cache write")
	return nil, errors.New("unexpected cache write")
}
func (c *metadataReadConnector) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if !strings.Contains(q, "namespace=$1 AND scope=$2 AND cache_key=$3") || len(args) != 3 {
		c.t.Error("cache read is not scope/key bound")
	}
	return &claimRows{columns: []string{"payload", "checksum"}, values: c.values}, nil
}

func TestSchemaMetadataCacheReadBoundaries(t *testing.T) {
	ctx := context.Background()
	key := hashString("key")
	payload := []byte(`[]`)
	checksum := hashString(key + ":" + string(payload))
	for _, mode := range []string{"hit", "large", "failed", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			connector := &metadataReadConnector{claimConnector: claimConnector{t: t}}
			if mode == "hit" {
				connector.values = []driver.Value{payload, checksum}
			}
			db := sql.OpenDB(connector)
			defer db.Close()
			s := &schemaSnapshot{reader: &QueryReader{admission: &Admission{control: db, namespace: "n"}}, collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			failure := errors.New("incomplete object read")
			called := false
			large := []byte(strings.Repeat("x", schemaMetadataCacheBytes+1))
			got, err := s.cachedMetadata(ctx, key, func() ([]byte, error) {
				called = true
				if mode == "failed" {
					return payload, failure
				}
				return large, nil
			})
			switch mode {
			case "hit":
				if err != nil || called || string(got) != string(payload) {
					t.Fatal("hit performed I/O", called, err)
				}
			case "large":
				if err != nil || !called || string(got) != string(large) {
					t.Fatal("cache capacity changed source support", err)
				}
			case "failed":
				if !called || !errors.Is(err, failure) {
					t.Fatal("incomplete object accepted", err)
				}
			case "canceled":
				if called || !errors.Is(err, context.Canceled) {
					t.Fatal("canceled cache continued", called, err)
				}
			}
		})
	}
}

func TestSchemaMetadataCacheIdentity(t *testing.T) {
	s := &schemaSnapshot{collection: jsonprofile.Collection{TenantID: "a", CollectionID: "b"}}
	snap := TableSnapshot{TableUUID: "table", MetadataLocation: "s3://bucket/table/metadata/1.json", SnapshotID: 1}
	key := s.metadataCacheKey(snap, "manifest", "s3://bucket/table/metadata/m.avro", nil)
	next := snap
	next.MetadataLocation = "s3://bucket/table/metadata/2.json"
	next.SnapshotID = 2
	if key != s.metadataCacheKey(next, "manifest", "s3://bucket/table/metadata/m.avro", nil) {
		t.Fatal("immutable manifest cannot survive a snapshot change")
	}
	for _, change := range []func() string{
		func() string {
			next.TableUUID = "replacement"
			return s.metadataCacheKey(next, "manifest", "s3://bucket/table/metadata/m.avro", nil)
		},
		func() string {
			return s.metadataCacheKey(snap, "position-delete-targets", "s3://bucket/table/metadata/m.avro", nil)
		},
		func() string { return s.metadataCacheKey(snap, "manifest", "s3://other/table/metadata/m.avro", nil) },
		func() string {
			return s.metadataCacheKey(snap, "manifest", "s3://bucket/table/metadata/m.avro", "s3://bucket/table/data/after.parquet")
		},
		func() string {
			copy := *s
			copy.collection.TenantID = "other"
			return copy.metadataCacheKey(snap, "manifest", "s3://bucket/table/metadata/m.avro", nil)
		},
		func() string {
			copy := *s
			copy.collection.CollectionID = "other"
			return copy.metadataCacheKey(snap, "manifest", "s3://bucket/table/metadata/m.avro", nil)
		},
	} {
		if key == change() {
			t.Fatal("cache identity lost a scope boundary")
		}
	}
	b := []byte(`[{"Status":1}]`)
	h := hashString(key + ":" + string(b))
	if !metadataCacheValid(key, b, h) || metadataCacheValid("other", b, h) || metadataCacheValid(key, append(b, ' '), h) {
		t.Fatal("cache checksum is not key/payload bound")
	}
	large := []byte(strings.Repeat("x", schemaMetadataCacheBytes+1))
	if metadataCacheValid(key, large, hashString(key+":"+string(large))) || metadataCacheValid(key, nil, hashString(key+":")) {
		t.Fatal("cache payload budget")
	}
}
