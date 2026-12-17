package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"sort"
	"testing"
	"time"
)

// Read-only retained-fixture inventory. No bootstrap, writes, compaction or
// object deletion. Footers are a labeled sample, not a whole-corpus estimate.
func TestLakeScaleoutInventory(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SCALEOUT_INVENTORY") != "1" {
		t.Skip("explicit retained inventory")
	}
	warehouse := os.Getenv("LAKE_SCALEOUT_WAREHOUSE")
	if warehouse != "preflight_1792189264997283105" {
		t.Fatal("unexpected retained fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	code, b := management(t, "GET", "/catalog/v1/config?warehouse="+warehouse, nil)
	var cfg struct{ Defaults map[string]string }
	if code != 200 || json.Unmarshal(b, &cfg) != nil {
		t.Fatal("catalog config")
	}
	path := "/catalog/v1/" + cfg.Defaults["prefix"] + "/namespaces/generic/tables"
	code, b = management(t, "GET", path, nil)
	var list struct{ Identifiers []struct{ Name string } }
	if code != 200 || json.Unmarshal(b, &list) != nil || len(list.Identifiers) > 32 {
		t.Fatal("bounded retained table listing", code)
	}
	wanted := map[string]string{}
	for _, collection := range []string{"exhibitions", "artifacts", "venues", "sponsors"} {
		wire, _ := json.Marshal([]string{"acceptance-primary", collection})
		digest := sha256.Sum256(wire)
		wanted["c_"+hex.EncodeToString(digest[:28])] = collection
	}
	found := 0
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, id := range list.Identifiers {
		want, ok := wanted[id.Name]
		if !ok {
			t.Logf("inventory_skip unrelated_table=%s", id.Name)
			continue
		}
		found++
		code, b = management(t, "GET", path+"/"+id.Name, nil)
		var meta struct {
			Location string `json:"metadata-location"`
			Metadata struct {
				Snapshot  int64 `json:"current-snapshot-id"`
				Snapshots []struct {
					ID      int64             `json:"snapshot-id"`
					Summary map[string]string `json:"summary"`
				} `json:"snapshots"`
			} `json:"metadata"`
		}
		if code != 200 || json.Unmarshal(b, &meta) != nil {
			t.Fatal("table metadata")
		}
		var collection string
		var records int64
		if err = db.QueryRowContext(ctx, `SELECT min(collection_id),count(*) FROM iceberg_scan(?,snapshot_from_id:=?)`, meta.Location, meta.Metadata.Snapshot).Scan(&collection, &records); err != nil {
			t.Fatal(err)
		}
		if collection != want {
			t.Fatal("physical collection mismatch")
		}
		for _, snap := range meta.Metadata.Snapshots {
			if snap.ID == meta.Metadata.Snapshot {
				wire, _ := json.Marshal(snap.Summary)
				t.Logf("inventory_table collection=%s table=%s snapshot=%d records=%d retained_snapshots=%d metadata=%s summary=%s", collection, id.Name, snap.ID, records, len(meta.Metadata.Snapshots), meta.Location, wire)
			}
		}
		rows, err := db.QueryContext(ctx, `SELECT file_path,content,record_count FROM iceberg_metadata(?) WHERE status!='DELETED'`, meta.Location)
		if err != nil {
			t.Fatal(err)
		}
		type file struct {
			Path, Content string
			Records       int64
		}
		var files []file
		seen := map[string]bool{}
		for rows.Next() {
			var f file
			if err = rows.Scan(&f.Path, &f.Content, &f.Records); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			if seen[f.Path] || len(files) >= 2048 {
				rows.Close()
				t.Fatal("duplicate file or inventory diagnostic budget")
			}
			seen[f.Path] = true
			files = append(files, f)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		type group struct {
			Files             int
			Records, Min, Max int64
			AtMost64          int
		}
		groups := map[string]group{}
		for _, f := range files {
			g := groups[f.Content]
			if g.Files == 0 {
				g.Min = f.Records
			}
			g.Files++
			g.Records += f.Records
			g.Min = min(g.Min, f.Records)
			g.Max = max(g.Max, f.Records)
			if f.Records <= 64 {
				g.AtMost64++
			}
			groups[f.Content] = g
		}
		wire, _ := json.Marshal(groups)
		t.Logf("inventory_files collection=%s by_content=%s", collection, wire)
		sort.Slice(files, func(i, j int) bool {
			if files[i].Records == files[j].Records {
				return files[i].Path < files[j].Path
			}
			return files[i].Records < files[j].Records
		})
		samples := map[string]bool{}
		for _, index := range []int{0, len(files) / 2, len(files) - 1} {
			if index < 0 || index >= len(files) {
				continue
			}
			f := files[index]
			if samples[f.Path] {
				continue
			}
			samples[f.Path] = true
			rows, err := db.QueryContext(ctx, `SELECT to_json(x)::VARCHAR FROM (SELECT path_in_schema,compression,count(*) row_groups,sum(total_compressed_size) compressed_bytes,sum(total_uncompressed_size) uncompressed_bytes,min(row_group_num_rows) min_group_rows,max(row_group_num_rows) max_group_rows FROM parquet_metadata(?) GROUP BY path_in_schema,compression ORDER BY compressed_bytes DESC LIMIT 12) x`, f.Path)
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var s string
				if err = rows.Scan(&s); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				t.Logf("inventory_footer collection=%s file_records=%d path=%s column=%s", collection, f.Records, f.Path, s)
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if found != 4 {
		t.Fatal("missing intended collection", found)
	}
}
