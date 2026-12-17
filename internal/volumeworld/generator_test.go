package volumeworld

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func TestReferenceProfileMatchesDeclaredObjectScale(t *testing.T) {
	c, err := Profile("reference-1.2tb")
	if err != nil {
		t.Fatal(err)
	}
	objects := c.ObjectCount()
	if objects < 748_000_000 || objects > 754_000_000 {
		t.Fatalf("reference profile objects=%d, want approximately 751M", objects)
	}
}

func TestEverySourceRoundTripsCanonicalAnchor(t *testing.T) {
	c, err := Profile("tiny")
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range c.Sources {
		record, renderErr := Render(c, source, 0, 0)
		if renderErr != nil {
			t.Fatalf("%s: %v", source, renderErr)
		}
		if err := RoundTripCheck(c, source, 0, record.Raw); err != nil {
			t.Fatalf("%s: %v", source, err)
		}
		again, renderErr := Render(c, source, 0, 0)
		if renderErr != nil {
			t.Fatal(renderErr)
		}
		if record.RecordID != again.RecordID || string(record.Raw) != string(again.Raw) {
			t.Fatalf("%s render is not deterministic", source)
		}
	}
}

func TestEveryBaseSourceRecordIDIsUniqueAcrossCopiedNamespaces(t *testing.T) {
	c, err := Profile("smoke")
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range c.Sources {
		seen := map[string]int64{}
		for index := int64(0); index < c.SourceCount(source); index++ {
			record, renderErr := Render(c, source, index, 0)
			if renderErr != nil {
				t.Fatalf("%s[%d]: %v", source, index, renderErr)
			}
			if prior, exists := seen[record.RecordID]; exists {
				t.Fatalf("%s records %d and %d share caller ID %q", source, prior, index, record.RecordID)
			}
			seen[record.RecordID] = index
		}
	}
}

func TestChangeRenderingIncludesSemanticDriftAndKeyOrderNoise(t *testing.T) {
	c, err := Profile("tiny")
	if err != nil {
		t.Fatal(err)
	}
	base, err := Render(c, "entra_devices", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := Render(c, "entra_devices", 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(base.Raw, changed.Raw) || !bytes.Contains(changed.Raw, []byte(`"riskLevel"`)) {
		t.Fatal("change record did not contain deterministic drift")
	}
	if !bytes.HasPrefix(changed.Raw, []byte(`{"riskLevel"`)) {
		t.Fatalf("expected reverse top-level key order, got %.80s", changed.Raw)
	}
	var before, after any
	if json.Unmarshal(base.Raw, &before) != nil || json.Unmarshal(changed.Raw, &after) != nil {
		t.Fatal("key-order fixture is not valid JSON")
	}
}

func TestGenerateIsByteStableCachedAndOracleExact(t *testing.T) {
	c, err := Profile("tiny")
	if err != nil {
		t.Fatal(err)
	}
	// Keep this regular test fast while exercising cross-source joins, arrays,
	// changes, zstd shards and all independent oracle tables.
	c.Sources = []string{"entra_users", "entra_devices", "intune_devices", "defender_machines", "intune_detected_apps", "entra_groups", "aws_ec2_instances", "aws_vpcs", "aws_subnets"}
	c.ChangeSteps = 1
	c.ShardRecords = 64
	first, err := Generate(context.Background(), c, RunOptions{Root: filepath.Join(t.TempDir(), "one"), Workers: 2, VerifyCache: true})
	if err != nil {
		t.Fatal(err)
	}
	if first.Cached {
		t.Fatal("first generation unexpectedly used cache")
	}
	if first.Manifest.Summary.SourceObjects != c.ObjectCount() {
		t.Fatalf("source objects=%d want=%d", first.Manifest.Summary.SourceObjects, c.ObjectCount())
	}
	if len(first.Manifest.SourceSplits) != len(c.Sources) {
		t.Fatalf("source splits=%d want=%d", len(first.Manifest.SourceSplits), len(c.Sources))
	}
	var sourcePath string
	for _, file := range first.Manifest.Files {
		if file.Kind == "source" {
			sourcePath = filepath.Join(first.Directory, filepath.FromSlash(file.Path))
			break
		}
	}
	f, err := os.Open(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zstd.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		ID, Op string
		Raw    json.RawMessage
	}
	if err = json.NewDecoder(bufio.NewReader(zr)).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	zr.Close()
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if envelope.ID == "" || envelope.Op != "put" || len(envelope.Raw) == 0 {
		t.Fatalf("invalid import envelope: %+v", envelope)
	}
	manifestInfo, err := os.Stat(filepath.Join(first.Directory, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	second, err := Generate(context.Background(), c, RunOptions{Root: filepath.Dir(first.Directory), Workers: 1, VerifyCache: true})
	if err != nil {
		t.Fatal(err)
	}
	if !second.Cached {
		t.Fatal("second generation did not reuse cache")
	}
	manifestInfo2, err := os.Stat(filepath.Join(second.Directory, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !manifestInfo.ModTime().Equal(manifestInfo2.ModTime()) {
		t.Fatal("cache hit rewrote manifest")
	}

	third, err := Generate(context.Background(), c, RunOptions{Root: filepath.Join(t.TempDir(), "two"), Workers: 4, VerifyCache: true})
	if err != nil {
		t.Fatal(err)
	}
	checksums := func(m Manifest) map[string]string {
		r := map[string]string{}
		for _, f := range m.Files {
			r[f.Path] = f.SHA256
		}
		return r
	}
	if !reflect.DeepEqual(checksums(first.Manifest), checksums(third.Manifest)) {
		t.Fatal("worker count or output root changed generated shard bytes")
	}
	checks, err := VerifyOracle(context.Background(), first.Directory, first.Manifest.Questions)
	if err != nil {
		t.Fatal(err)
	}
	if len(checks) < 3 {
		t.Fatalf("only %d independently checkable oracle questions", len(checks))
	}
	for _, check := range checks {
		if !check.Passed {
			t.Fatalf("oracle check %+v", check)
		}
	}
}
