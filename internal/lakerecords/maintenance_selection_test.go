package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestMaintenanceSelectionDecision(t *testing.T) {
	base := MaintenanceBase{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", 10}
	s := maintenanceSelection{available: true, due: true}
	for _, files := range []int64{0, 7, 8, 1000} {
		next, spec, err := selectionDecision(s, MaintenanceJob{}, MaintenanceLayout{base, files})
		if err != nil || (spec != nil) != (files >= 8) || next.observed != base {
			t.Fatal(files, next, spec, err)
		}
		if spec != nil && *spec != (MaintenanceSpec{Version: 2, Kind: "manifests"}) {
			t.Fatal("prerequisite bypassed", spec)
		}
	}
	s.observed = base
	if _, spec, err := selectionDecision(s, MaintenanceJob{}, MaintenanceLayout{base, 100}); err != nil || spec != nil {
		t.Fatal("unchanged cut churn", spec, err)
	}
	s.phase, s.generation, s.beforeFiles = "manifests", 5, 40
	j := MaintenanceJob{Generation: 5, Complete: true, Spec: MaintenanceSpec{Version: 2, Kind: "manifests"}}
	if next, spec, err := selectionDecision(s, j, MaintenanceLayout{}); err != nil || spec == nil || *spec != (MaintenanceSpec{Version: 3, Kind: "data", DataLayout: "larger-v2"}) || next.phase != "data" {
		t.Fatal("manifest continuation", next, spec, err)
	}
	j.Complete = false
	if _, _, err := selectionDecision(s, j, MaintenanceLayout{base, 100}); !errors.Is(err, ErrBackpressure) {
		t.Fatal("unresolved job replaced", err)
	}
	j.Complete = true
	j.Generation++
	if next, spec, err := selectionDecision(s, j, MaintenanceLayout{base, 100}); err != nil || spec != nil || next.phase != "" {
		t.Fatal("foreign job treated as prerequisite", next, spec, err)
	}
	s.phase = "data"
	j.Generation, j.Spec = 5, MaintenanceSpec{Version: 3, Kind: "data", DataLayout: "larger-v2"}
	base.Snapshot++
	for _, tc := range []struct {
		files          int64
		noop, selected bool
	}{{7, false, false}, {8, false, true}, {39, false, true}, {40, false, false}, {41, false, false}, {8, true, false}} {
		j.Result.Noop = tc.noop
		next, spec, err := selectionDecision(s, j, MaintenanceLayout{base, tc.files})
		if err != nil || (spec != nil) != tc.selected || next.observed != base {
			t.Fatal("progress hysteresis", tc, next, spec, err)
		}
	}
	for _, layout := range []MaintenanceLayout{{}, {Base: base, DataFiles: -1}} {
		if _, _, err := selectionDecision(s, j, layout); !errors.Is(err, ErrEvidence) {
			t.Fatal("invalid metadata accepted", err)
		}
	}
}

func TestMaintenanceSelectionEligibility(t *testing.T) {
	for _, tc := range []struct {
		available, due bool
		batch          int64
		phase          string
		pending, want  bool
	}{
		{true, false, 7, "", false, false}, {true, false, 8, "", false, true},
		{true, true, 0, "", false, true}, {false, true, 100, "", false, false},
		{true, true, 100, "data", true, false}, {true, false, 100, "data", false, false},
		{true, true, 100, "data", false, true},
	} {
		s := maintenanceSelection{available: tc.available, due: tc.due, batch: tc.batch, phase: tc.phase}
		j := MaintenanceJob{}
		if tc.pending {
			j.Generation = 1
		}
		if s.eligible(j) != tc.want {
			t.Fatal(tc)
		}
	}
}

func TestMaintenanceCatalogHints(t *testing.T) {
	for _, count := range []string{"", "-1", "8", "9223372036854775808", "bad"} {
		client := &http.Client{Transport: queryTestTransport(func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprintf(w, `{"metadata-location":"s3://bucket/table/metadata/v1.metadata.json","metadata":{"format-version":2,"table-uuid":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","current-snapshot-id":30,"snapshots":[{"snapshot-id":20,"summary":{"total-data-files":"999"}},{"snapshot-id":30,"summary":{"total-data-files":%q}}]}}`, count)
			return w.Result(), nil
		})}
		load, err := RESTSnapshotLoader(client, "http://catalog.invalid/tables")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = load(context.Background(), "c_table"); err != nil {
			t.Fatal("optional scheduling hints broke queries", err)
		}
		cmd, err := NewMaintenanceCommand(MaintenanceCommandConfig{Binary: "unused", Catalog: "unused", Warehouse: "w", Namespace: "generic"}, load)
		if err != nil {
			t.Fatal(err)
		}
		layout, err := cmd.InspectMaintenance(context.Background(), jsonprofile.Collection{TenantID: "t", CollectionID: "c"})
		if (err == nil) != (count == "8") || err == nil && (layout.Base.Snapshot != 30 || layout.DataFiles != 8) {
			t.Fatal(count, layout, err)
		}
	}
}
