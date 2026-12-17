package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// Native Avro/list-reader component probe, not a catalog publication or payload
// correctness test. FastAppend's parentDependentManifests calls Snapshot.Manifests
// through this same boundedIO. Generate descriptors incrementally outside the
// measured read so fixture construction does not hide a whole-list allocation.
// Passing these finite rungs is NOT passing the construction-scale acceptance
// gate: one full list is still read, decoded and rewritten per append.
func TestCountExistingManifestListGrowth(t *testing.T) {
	if os.Getenv("COUNT_MANIFEST_GROWTH_TEST") != "1" {
		t.Skip("explicit finite native manifest-list growth probe")
	}
	for _, count := range []int{1024, 8192, 65536, 524288} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "snap-1-0-probe.avro")
			out, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			writer, err := iceberg.NewManifestListWriterV2(out, int64(count+1), int64(count+1), nil)
			if err != nil {
				out.Close()
				t.Fatal(err)
			}
			prefix := "s3://fixture/" + strings.Repeat("a", 192) + "/metadata/"
			manifestPath := func(i int) string {
				// Independent UUID-shaped names, not compressible sequential IDs.
				digest := sha256.Sum256([]byte(fmt.Sprint(i)))
				return fmt.Sprintf("%s%x-m0.avro", prefix, digest[:16])
			}
			for i := 0; i < count; i++ {
				m := iceberg.NewManifestFile(2, manifestPath(i), 4096, 0, int64(i+1)).
					SequenceNum(int64(i+1), int64(i+1)).AddedFiles(1).AddedRows(1).Build()
				if err = writer.AddManifests([]iceberg.ManifestFile{m}); err != nil {
					writer.Close()
					out.Close()
					t.Fatal(err)
				}
			}
			if err = errors.Join(writer.Close(), out.Close()); err != nil {
				t.Fatal(err)
			}
			stat, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			b := &budget{limits: DefaultBudgets(), manifestList: path}
			fs := boundedIO{IO: icebergio.LocalFS{}, ctx: context.Background(), b: b, metadataOnly: true, readOnly: true}
			started := time.Now()
			got, err := (table.Snapshot{SnapshotID: 1, ManifestList: path}).Manifests(fs)
			elapsed := time.Since(started)
			if count == 524288 {
				// Explicit ceiling probe, NOT a successful construction rung.
				// Require the budget error without partial descriptors. OOM or
				// timeout remains an unexpected regression, even on this rung.
				if stat.Size() <= b.limits.MetadataBytes || !errors.Is(err, ErrBudget) || len(got) != 0 {
					t.Fatal("expected resource refusal without partial descriptors", stat.Size(), len(got), err)
				}
				t.Logf("construction_ceiling_observed=true manifest_entries=%d list_bytes=%d read_bytes=%d metadata_cap=%d budget_rejected=true", count, stat.Size(), b.snapshot().MetadataBytes, b.limits.MetadataBytes)
				return
			}
			if err != nil || len(got) != count {
				t.Fatal(len(got), err)
			}
			for i, m := range got {
				if m.FilePath() != manifestPath(i) || m.AddedDataFiles() != 1 || m.AddedRows() != 1 || m.SnapshotID() != int64(i+1) {
					t.Fatal("descriptor changed", i)
				}
			}
			// The append producer serializes the full retained list again. Use
			// its actual writer under the same cumulative IO budget; no payload
			// objects or catalog entries are created by this component probe.
			fs.readOnly = false
			rewritten, err := fs.Create(filepath.Join(filepath.Dir(path), "rewritten.avro"))
			if err != nil {
				t.Fatal(err)
			}
			writer, err = iceberg.NewManifestListWriterV2(rewritten, int64(count+2), int64(count+2), nil)
			if err != nil {
				rewritten.Close()
				t.Fatal(err)
			}
			if err = errors.Join(writer.AddManifests(got), writer.Close(), rewritten.Close()); err != nil {
				t.Fatal(err)
			}
			stats := b.snapshot()
			if stats.Opens != 1 || stats.ManifestListBytes != stats.MetadataBytes || stats.MetadataBytes > b.limits.MetadataBytes || stats.WriteBytes <= 0 || stats.WriteBytes > b.limits.WriteBytes {
				t.Fatal("list accounting escaped budget", stats)
			}
			t.Logf("manifest_entries=%d list_bytes=%d read_bytes=%d rewrite_bytes=%d metadata_cap=%d decode_ms=%d total_read_rewrite_ms=%d", count, stat.Size(), stats.ManifestListBytes, stats.WriteBytes, b.limits.MetadataBytes, elapsed.Milliseconds(), time.Since(started).Milliseconds())
		})
	}
}
