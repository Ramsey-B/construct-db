package architecture

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func TestAuthorityBatchPublicationFiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	inputs := make([]records.Input, 64)
	for generation := 1; generation <= 2; generation++ {
		for i := range inputs {
			inputs[i] = put(fmt.Sprint(i), fmt.Sprintf(`{"number":9007199254740993,"decimal":0.123456789123456781,"text":"quote:\" slash:\\ newline:\n","array":[null,{"id":%d}],"generation":%d}`, i, generation))
			inputs[i].Metadata = json.RawMessage(`{"scope":"custom","note":"\u0000"}`)
			inputs[i].SourceObservedAt = "2026-09-09T00:00:00Z"
		}
		mustWrite(t, ctx, f.s, "a", inputs, false, fmt.Sprint(generation))
		drain(t, ctx, p, "a")
		rows, err := f.lake.QueryContext(ctx, "SELECT id,revision,data,metadata,source_observed_at FROM lake.current_records WHERE tenant='a' AND NOT deleted")
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]records.Input{}
		for _, in := range inputs {
			want[in.RecordID] = in
		}
		for rows.Next() {
			var id, data, metadata, observed string
			var revision int
			if err := rows.Scan(&id, &revision, &data, &metadata, &observed); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			in, ok := want[id]
			raw, _ := records.CanonicalJSON(in.Data)
			meta, _ := records.CanonicalJSON(in.Metadata)
			if !ok || revision != generation || data != string(raw) || metadata != string(meta) || observed != in.SourceObservedAt {
				rows.Close()
				t.Fatalf("batch envelope changed record %s", id)
			}
			delete(want, id)
		}
		err = rows.Err()
		rows.Close()
		if err != nil || len(want) != 0 {
			t.Fatal("incomplete batch", len(want), err)
		}
		checkBatchFileCount(t, ctx, f, int64(generation))
	}
	for i := range inputs {
		inputs[i] = records.Input{RecordID: inputs[i].RecordID}
	}
	mustWrite(t, ctx, f.s, "a", inputs, true, "delete")
	drain(t, ctx, p, "a")
	var live, tombstones int
	if err := f.lake.QueryRowContext(ctx, "SELECT count(*) FILTER (WHERE NOT deleted),count(*) FILTER (WHERE deleted AND revision=3) FROM lake.current_records WHERE tenant='a'").Scan(&live, &tombstones); err != nil || live != 0 || tombstones != 64 {
		t.Fatal(live, tombstones, err)
	}
	checkBatchFileCount(t, ctx, f, 3)
}

func checkBatchFileCount(t *testing.T, ctx context.Context, f fixture, batches int64) {
	t.Helper()
	var files int64
	err := postgres(t).QueryRowContext(ctx, "SELECT count(*) FROM "+f.binding+".ducklake_data_file f JOIN "+f.binding+".ducklake_table t ON t.table_id=f.table_id WHERE t.table_name='current_records'").Scan(&files)
	// This exact fixture is only tens of KiB per batch. Permit two files per
	// batch, including retained history, but never one file per record. This is
	// a pinned-image regression guard, not a universal file-size guarantee.
	if err != nil || files < 1 || files > 2*batches {
		t.Fatalf("small batch file amplification: batches=%d files=%d err=%v", batches, files, err)
	}
}
