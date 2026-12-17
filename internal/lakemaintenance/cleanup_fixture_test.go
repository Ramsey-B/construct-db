package lakemaintenance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
)

// Explicit finite metadata-only fixture for the independent DuckDB/control
// planner. Payload paths are synthetic, not a write/query accuracy benchmark.
func TestCleanupManifestFixture(t *testing.T) {
	dir, root := os.Getenv("LAKE_MANIFEST_FIXTURE_DIR"), os.Getenv("LAKE_MANIFEST_FIXTURE_ROOT")
	if dir == "" || root == "" {
		t.Skip("explicit Avro fixture generation")
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "value", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	spec := iceberg.NewPartitionSpec()
	var entries []iceberg.ManifestEntry
	id := int64(1)
	for i := 0; i < 9001; i++ {
		file := fmt.Sprintf("%sdata/%05d-%s.parquet", root, i, strings.Repeat("x", 480))
		builder, e := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, file, iceberg.ParquetFile, nil, nil, nil, 1, 100)
		if e != nil {
			t.Fatal(e)
		}
		df := builder.Build()
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &id, nil, nil, df))
	}
	for _, kind := range []string{"candidate", "retained"} {
		selected := entries
		if kind == "retained" {
			selected = entries[1:]
		}
		var manifest, list bytes.Buffer
		mf, e := iceberg.WriteManifest(root+"metadata/"+kind+".avro", &manifest, 2, spec, schema, id, selected)
		if e != nil {
			t.Fatal(e)
		}
		seq := int64(1)
		if e = iceberg.WriteManifestList(2, &list, id, nil, &seq, 0, []iceberg.ManifestFile{mf}); e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(filepath.Join(dir, kind+".avro"), manifest.Bytes(), 0600); e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(filepath.Join(dir, kind+"-list.avro"), list.Bytes(), 0600); e != nil {
			t.Fatal(e)
		}
		t.Logf("MANIFEST_FIXTURE kind=%s entries=%d manifest_bytes=%d list_bytes=%d", kind, len(selected), manifest.Len(), list.Len())
	}
	wire, _ := json.Marshal(struct{ Root string }{root})
	if e := os.WriteFile(filepath.Join(dir, "fixture.json"), wire, 0600); e != nil {
		t.Fatal(e)
	}
}
