package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
)

type schemaPageConnector struct {
	claimConnector
	count, width      int
	duplicate, failed bool
	duplicateAt       int
}

func (c *schemaPageConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *schemaPageConnector) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) != 3 || args[2].Value != int64(129) || !strings.Contains(q, "NULLS FIRST LIMIT ?") {
		c.t.Fatal("unbounded or unsafe page query")
	}
	after := args[1].Value.(string)
	r := &manifestRows{columns: []string{"status", "seq", "content", "path", "format", "records", "bytes", "partition"}}
	for i := 0; i < c.count; i++ {
		path := fmt.Sprintf("s3://bucket/table/data/%05d-%s.parquet", i, strings.Repeat("x", c.width))
		if path <= after {
			continue
		}
		v := []driver.Value{int64(1), nil, int64(0), path, "PARQUET", int64(1), int64(4096 + i), "{}"}
		r.values = append(r.values, v)
		if c.duplicate && i == c.duplicateAt {
			r.values = append(r.values, v)
			break
		}
		if len(r.values) == 129 {
			break
		}
	}
	if c.failed {
		r.fail = errors.New("partial scan")
	}
	return r, nil
}

func TestSchemaManifestMetadataPages(t *testing.T) {
	ctx := context.Background()
	snap := TableSnapshot{MetadataLocation: "s3://bucket/table/metadata/s.json"}
	for _, width := range []int{0, 3000} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			after := ""
			seen, pages := 0, 0
			for {
				// No per-reader list/cursor state survives between calls.
				c := &schemaPageConnector{claimConnector: claimConnector{t: t}, count: 4097, width: width}
				db := sql.OpenDB(c)
				p, err := readSchemaManifestPage(ctx, db, snap, "s3://bucket/table/metadata/m.avro", after)
				db.Close()
				if err != nil || p.validate(snap, after, func(v schemaManifestEntry) string { return v.Path }) != nil {
					t.Fatal(err)
				}
				for _, v := range p.Entries {
					want := fmt.Sprintf("s3://bucket/table/data/%05d-%s.parquet", seen, strings.Repeat("x", width))
					if v.Path != want || v.Sequence.Valid || v.Bytes != int64(4096+seen) {
						t.Fatal("coverage/sequence changed", seen)
					}
					seen++
				}
				pages++
				if p.Done {
					break
				}
				if p.Next <= after || pages > 100 {
					t.Fatal("nonprogress")
				}
				after = p.Next
			}
			if seen != 4097 || pages < 33 || width > 0 && pages <= 33 {
				t.Fatal("wrong coverage/page bounds", seen, pages)
			}
		})
	}
	for _, mode := range []string{"duplicate", "boundary-duplicate", "partial", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			c := &schemaPageConnector{claimConnector: claimConnector{t: t}, count: 3, duplicate: mode == "duplicate", failed: mode == "partial"}
			if mode == "boundary-duplicate" {
				c.count, c.duplicate, c.duplicateAt = 129, true, 127
			}
			db := sql.OpenDB(c)
			defer db.Close()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if mode == "cancel" {
				cancel()
			}
			p, err := readSchemaManifestPage(ctx, db, snap, "s3://bucket/table/metadata/m.avro", "")
			if err == nil || len(p.Entries) > 0 || p.Done {
				t.Fatal("failed scan became a page", err)
			}
		})
	}
	p := schemaMetadataPage[schemaManifestEntry]{Next: "", Done: false}
	if p.validate(snap, "", func(v schemaManifestEntry) string { return v.Path }) == nil {
		t.Fatal("empty nonterminal page accepted")
	}
	if _, err := readSchemaManifestPage(ctx, nil, snap, "s3://other/table/metadata/m.avro", ""); err == nil {
		t.Fatal("foreign object opened")
	}
}

func TestSchemaMetadataPageValidation(t *testing.T) {
	snap := TableSnapshot{MetadataLocation: "s3://bucket/table/metadata/s.json"}
	path := "s3://bucket/table/data/a.parquet"
	key := func(v schemaManifestEntry) string { return v.Path }
	valid := schemaMetadataPage[schemaManifestEntry]{Entries: []schemaManifestEntry{{Path: path}}, Next: path, Done: true}
	if err := valid.validate(snap, "", key); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"cursor", "repeated", "foreign", "byte-budget", "entry-budget"} {
		t.Run(mode, func(t *testing.T) {
			p := valid
			p.Entries = append([]schemaManifestEntry(nil), valid.Entries...)
			switch mode {
			case "cursor":
				p.Next = "s3://bucket/table/data/z.parquet"
			case "repeated":
				p.Entries = append(p.Entries, p.Entries[0])
			case "foreign":
				p.Entries[0].Path = "s3://other/table/data/a.parquet"
				p.Next = p.Entries[0].Path
			case "byte-budget":
				p.Entries[0].Partition = strings.Repeat("x", schemaMetadataPageBytes)
			case "entry-budget":
				p.Entries = make([]schemaManifestEntry, schemaMetadataPageEntries+1)
			}
			if p.validate(snap, "", key) == nil {
				t.Fatal("invalid cached page accepted")
			}
		})
	}
	if valid.validate(snap, path, key) == nil {
		t.Fatal("nonprogress accepted")
	}
}
