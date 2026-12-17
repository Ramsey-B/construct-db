package fileplane

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func profilePageRow(collection, id string, body any) []json.RawMessage {
	var out []json.RawMessage
	for _, v := range []any{collection, id, body, profilePageRows} {
		b, _ := json.Marshal(v)
		out = append(out, b)
	}
	return out
}

func TestProfileStreamBeyondOldTotals(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "a", Slice: "slice", Prefix: "a", Generation: 3, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 5}, RouteVersion: 2}}
	progress, profiles, err := restoreProfileProgress(a)
	if err != nil {
		t.Fatal(err)
	}
	limits := profileLimits()
	limits.Records = 4097 // independent, uninterrupted test oracle only
	baseline, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "a", CollectionID: "c"}, Slice: a.Slice, Snapshot: "fp_1@5"}, limits)
	if err != nil {
		t.Fatal(err)
	}
	maxCheckpoint := 0
	for start := 0; start < 4097; start += profilePageRows {
		var result trino.Result
		for i := start; i < min(start+profilePageRows, 4097); i++ {
			late := ""
			if i == 4096 {
				late = `,"late_only":{"items":[{"name":"last"}]}`
			}
			body := fmt.Sprintf(`{"key":%d,"padding":%q%s}`, i, strings.Repeat("x", 1100), late)
			result.Rows = append(result.Rows, profilePageRow("c", fmt.Sprintf("%05d", i), body))
			if err = baseline.Observe([]byte(body)); err != nil {
				t.Fatal(err)
			}
		}
		if err = consumeProfilePage(a, progress, profiles, result); err != nil {
			t.Fatal(err)
		}
		s, e := profileEvidenceSummary(a, profiles)
		if e != nil {
			t.Fatal(e)
		}
		progress.Summary, progress.Private = s, s.mergeState
		a.Checkpoint, e = encodeProfileProgress(progress)
		if e != nil {
			t.Fatal(e)
		}
		maxCheckpoint = max(maxCheckpoint, len(a.Checkpoint))
		progress, profiles, e = restoreProfileProgress(a)
		if e != nil {
			t.Fatal(e)
		}
		before, _ := encodeProfileProgress(progress)
		if consumeProfilePage(a, progress, profiles, result) == nil {
			t.Fatal("replayed committed page accepted")
		}
		after, _ := encodeProfileProgress(progress)
		if string(before) != string(after) {
			t.Fatal("refused replay changed cursor/evidence")
		}
	}
	got := profiles["c"].Summary()
	want := baseline.Summary()
	want.Limits = profileLimits()
	if !reflect.DeepEqual(got, want) || progress.Rows != 4097 || progress.Bytes <= 4<<20 || maxCheckpoint > 64<<10 {
		t.Fatal("stream coverage, evidence or bounded checkpoint", progress.Rows, progress.Bytes, maxCheckpoint)
	}
	// Binding checks still apply after crossing the old per-job cutoff.
	a.Source.RawSnapshot++
	if _, _, err = restoreProfileProgress(a); err == nil {
		t.Fatal("cross-snapshot checkpoint accepted")
	}
}

func TestProfileLegacyCheckpointUpgrade(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "a", Slice: "slice", Generation: 1, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 1}, RouteVersion: 1}}
	p, profiles, _ := restoreProfileProgress(a)
	if err := consumeProfilePage(a, p, profiles, trino.Result{Rows: [][]json.RawMessage{profilePageRow("c", "id", "null")}}); err != nil {
		t.Fatal(err)
	}
	s, _ := profileEvidenceSummary(a, profiles)
	p.Summary, p.Private, p.Version = s, s.mergeState, "profile-progress-v1"
	a.Checkpoint, _ = encodeProfileProgress(p)
	p, _, err := restoreProfileProgress(a)
	if err != nil || p.Version != "profile-progress-v2" || p.Rows != 1 || p.ID != "id" {
		t.Fatal("legacy checkpoint did not upgrade", err)
	}
}

func TestProfileCheckpointRejectsRoutingAggregate(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "a", Slice: "slice", Generation: 1, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 1}, RouteVersion: 1}}
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "a", CollectionID: "c"}, Slice: "slice", Snapshot: "fp_1@1"}
	var children []*jsonprofile.Evidence
	for i := 0; i < 16; i++ {
		prof, err := jsonprofile.New(source, profileLimits())
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err = prof.Observe([]byte(`null`)); err != nil {
				t.Fatal(err)
			}
		}
		e, err := prof.Evidence(fmt.Sprintf("%x", i))
		if err != nil {
			t.Fatal(err)
		}
		children = append(children, e)
	}
	union, err := jsonprofile.Aggregate(source, "", children)
	if err != nil {
		t.Fatal(err)
	}
	s, err := profileEvidenceSummary(a, map[string]*jsonprofile.Evidence{"c": union})
	if err != nil {
		t.Fatal(err)
	}
	a.Checkpoint, err = encodeProfileProgress(&profileProgress{Version: "profile-progress-v2", Collection: "c", ID: "id", Rows: 1, Bytes: 5, Summary: s, Private: s.mergeState})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = restoreProfileProgress(a); err == nil {
		t.Fatal("routing union accepted as an appendable stream checkpoint")
	}
}

func TestProfilePagesCheckpoint(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "a", Slice: "slice", Prefix: "a", Generation: 3, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 5}, RouteVersion: 2}}
	progress, profiles, err := restoreProfileProgress(a)
	if err != nil {
		t.Fatal(err)
	}
	var baseline trino.Result
	for page := 0; page < 3; page++ {
		var rows [][]json.RawMessage
		for i := 0; i < 5; i++ {
			body := fmt.Sprintf(`{"key":%d,"items":[{"name":"one"},{"name":"two"}]}`, page*5+i)
			rows = append(rows, profilePageRow("c", fmt.Sprintf("%03d", page*5+i), body))
			c, _ := json.Marshal("c")
			b, _ := json.Marshal(body)
			baseline.Rows = append(baseline.Rows, []json.RawMessage{c, b})
		}
		if err = consumeProfilePage(a, progress, profiles, trino.Result{Rows: rows}); err != nil {
			t.Fatal(err)
		}
		s, e := profileEvidenceSummary(a, profiles)
		if e != nil {
			t.Fatal(e)
		}
		progress.Summary, progress.Private = s, s.mergeState
		a.Checkpoint, e = encodeProfileProgress(progress)
		if e != nil {
			t.Fatal(e)
		}
		progress, profiles, e = restoreProfileProgress(a)
		if e != nil {
			t.Fatal(e)
		}
	}
	got, e := profileEvidenceSummary(a, profiles)
	if e != nil {
		t.Fatal(e)
	}
	want, e := profileResult(a, baseline)
	if e != nil {
		t.Fatal(e)
	}
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if string(g) != string(w) || string(got.mergeState) != string(want.mergeState) {
		t.Fatal("resumed evidence differs from uninterrupted stream")
	}
	if !strings.Contains(profilePageSQL(a, progress), "id>'014'") {
		t.Fatal("missing cursor")
	}
	a.Generation++
	if _, _, e := restoreProfileProgress(a); e == nil {
		t.Fatal("cross-generation checkpoint")
	}
	a.Generation--
	a.Checkpoint[len(a.Checkpoint)/2] ^= 1
	if _, _, e := restoreProfileProgress(a); e == nil {
		t.Fatal("corrupt checkpoint")
	}
}

func TestProfilePageRefusals(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "a", Slice: "slice", Generation: 1, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 1}, RouteVersion: 1}}
	for name, rows := range map[string][][]json.RawMessage{
		"oversize-sentinel": {profilePageRow("c", "1", nil)},
		"oversize-body":     {profilePageRow("c", "1", strings.Repeat("x", profilePageBytes))},
		"duplicate":         {profilePageRow("c", "1", "null"), profilePageRow("c", "1", "null")},
		"backwards":         {profilePageRow("c", "2", "null"), profilePageRow("c", "1", "null")},
		"too-many":          make([][]json.RawMessage, 65),
	} {
		t.Run(name, func(t *testing.T) {
			p, profiles, _ := restoreProfileProgress(a)
			if consumeProfilePage(a, p, profiles, trino.Result{Rows: rows}) == nil {
				t.Fatal("accepted")
			}
		})
	}
	p, profiles, _ := restoreProfileProgress(a)
	p.Rows = math.MaxInt64
	p.Collection = "c"
	p.ID = "0"
	if consumeProfilePage(a, p, profiles, trino.Result{Rows: [][]json.RawMessage{profilePageRow("c", "1", "null")}}) == nil {
		t.Fatal("cumulative row overflow accepted")
	}
	p, profiles, _ = restoreProfileProgress(a)
	p.Bytes = math.MaxInt64
	if consumeProfilePage(a, p, profiles, trino.Result{Rows: [][]json.RawMessage{profilePageRow("c", "1", "null")}}) == nil {
		t.Fatal("cumulative byte overflow accepted")
	}
	sql := profilePageSQL(a, &profileProgress{Rows: 1, Collection: "c'", ID: "i'"})
	if !strings.Contains(sql, "collection='c'''") || !strings.Contains(sql, "id>'i'''") || !strings.Contains(sql, "ELSE NULL") {
		t.Fatal("unsafe cursor or missing sentinel", sql)
	}
}

func TestProfilePageEndOfStream(t *testing.T) {
	if !profilePageComplete(trino.Result{}) {
		t.Fatal("empty terminal page")
	}
	row := profilePageRow("c", "id", "null")
	row[3] = json.RawMessage(`2`)
	if profilePageComplete(trino.Result{Rows: [][]json.RawMessage{row}}) {
		t.Fatal("byte-packed short page mistaken for EOF")
	}
	row[3] = json.RawMessage(`1`)
	if !profilePageComplete(trino.Result{Rows: [][]json.RawMessage{row}}) {
		t.Fatal("complete short candidate set")
	}
	rows := make([][]json.RawMessage, profilePageRows)
	for i := range rows {
		rows[i] = profilePageRow("c", fmt.Sprint(i), "null")
	}
	if profilePageComplete(trino.Result{Rows: rows}) {
		t.Fatal("full candidate window mistaken for EOF")
	}
}
