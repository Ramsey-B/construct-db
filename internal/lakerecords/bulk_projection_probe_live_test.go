package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"encoding/json"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/jsonprofile"
)

func TestBulkProjectionUnitProbe(t *testing.T) {
	warehouse := os.Getenv("BULK_TYPED_UNIT_WAREHOUSE")
	if !strings.HasPrefix(warehouse, "large_mutation_") || !identifier.MatchString(warehouse) {
		t.Skip("explicit synthetic bulk warehouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const endpoint = "http://catalog:8181/catalog/v1/"
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(endpoint + "config?warehouse=" + url.QueryEscape(warehouse))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var config struct{ Defaults map[string]string }
	if err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&config); err != nil {
		t.Fatal(err)
	}
	load, err := RESTSnapshotLoader(client, endpoint+url.PathEscape(config.Defaults["prefix"])+"/namespaces/generic/tables")
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: warehouse, CollectionID: "assets"}
	table, err := tableName(c)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := load(ctx, table)
	if err != nil || len(snap.projections) == 0 {
		t.Fatalf("bulk cut layout: %d %v", len(snap.projections), err)
	}
	db, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "SET threads=2; SET memory_limit='256MB'; SET max_temp_directory_size='512MB'"); err != nil {
		t.Fatal(err)
	}
	manifestList := snap.manifestList
	if target := os.Getenv("BULK_TYPED_UNIT_SNAPSHOT"); target != "" {
		id, parseErr := strconv.ParseInt(target, 10, 64)
		if parseErr != nil || id < 1 {
			t.Fatal("invalid synthetic probe snapshot")
		}
		budget := maxRetentionMetadataBytes
		meta, err := readRetentionMetadata(ctx, db, snap, &budget)
		if err != nil {
			t.Fatal(err)
		}
		manifestList = ""
		for _, entry := range meta.Snapshots {
			if entry.ID == id {
				manifestList = entry.ManifestList
				break
			}
		}
		if manifestList == "" {
			t.Fatal("synthetic probe snapshot is no longer retained")
		}
	}
	manifests, err := readManifestListPage(ctx, db, snap, manifestList, "")
	if err != nil || len(manifests.Entries) == 0 {
		t.Fatal("manifest list", err)
	}
	entries, err := readSchemaManifestPage(ctx, db, snap, manifests.Entries[0].Path, "")
	if err != nil || len(entries.Entries) == 0 {
		t.Fatal("manifest entries", err)
	}
	member := entries.Entries[0]
	if member.Content != 0 || member.Status == 2 {
		t.Fatal("probe requires a live data file on a delete-free synthetic cut")
	}
	file := schemaFile{Path: member.Path, Records: member.Records}
	if file.Records > schemaSourceRangeRows {
		file.RangeEnd = schemaSourceRangeRows
	}
	err = withSourceUnit(ctx, db, &file, inlineUnitDeletes(nil), func(unit nativeSourceUnit) error {
		want, err := unit.projectionRows(ctx, db, &file)
		if err != nil {
			return fmt.Errorf("population: %w", err)
		}
		projected, params, clean, err := projectionUnitSource(ctx, db, unit.sql, unit.args, snap.projections)
		if err != nil {
			return fmt.Errorf("projection source: %w", err)
		}
		if clean != nil {
			defer clean()
		}
		var identity projectionIdentityRange
		var evidence projectionFieldEvidence
		got, err := writeTypedArtifact(ctx, db, projected, params, filepath.Join(t.TempDir(), "unit.parquet"), snap.projections, projectionSourceBinding{Collection: c, Rows: &want, Identity: &identity, Fields: &evidence})
		if err != nil {
			return fmt.Errorf("write typed artifact: %w", err)
		}
		if got != want {
			return fmt.Errorf("projected population %d want %d", got, want)
		}
		t.Logf("verified exact %d-row typed range from a %d-row source file %s", got, file.Records, hashString(file.Path))
		return nil
	})
	if err != nil {
		var staged interface{ BackgroundStage() string }
		var engine *duckdb.Error
		if errors.As(err, &staged) && errors.As(err, &engine) {
			t.Fatalf("%s: %s", staged.BackgroundStage(), engine.Msg)
		}
		t.Fatal(err)
	}
}
