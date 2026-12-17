package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"jsonstorage/internal/authority"
)

// The hot file contains several segment generations. Retiring one must not
// discard another's versions, or later versions needed by a pinned hot head.
func segmentSharedExercise(t *testing.T, ctx context.Context, s segmentStore, packed func(int), merge func()) {
	t.Helper()
	seed, target := segmentSeed()
	if err := s.init(ctx, seed); err != nil {
		t.Fatal(err)
	}
	segmentTargets(t, ctx, s)
	runSQL(t, ctx, s.db, "CREATE TABLE lake.segment_epoch AS SELECT 'a' AS tenant,1::BIGINT AS revision")
	want := map[string]string{}
	ids := make([]string, s.partCount())
	for _, r := range seed {
		want[r.ID] = string(r.Data)
		ids[s.partFor(r.ID)] = r.ID
	}
	check := func(lease string, expected map[string]string) {
		t.Helper()
		got, err := s.view(ctx, lease)
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatal("shared hot view", lease, err, got, expected)
		}
		for v, n := range segmentQueryOracle(t, expected) {
			if got, err := s.query(ctx, lease, skewPlan(v)); err != nil || got != n {
				t.Fatal("shared hot query", lease, v, got, n, err)
			}
		}
	}
	var pinned map[string]string
	for batch := 0; batch < 2; batch++ {
		var changes []selectiveDelta
		for part, id := range ids {
			if id == "" {
				t.Fatal("missing segment fixture", part)
			}
			body := json.RawMessage(fmt.Sprintf(`{"account":"a0","owner":"u7","payload":"batch-%d","items":[{"label":"active","state":"ready"},{"label":"active","state":"ready"}]}`, batch))
			changes = append(changes, selectiveDelta{ID: id, Data: body})
			want[id] = string(body)
		}
		if _, err := s.publishBatch(ctx, fmt.Sprintf("packed-%d", batch), changes, ""); err != nil {
			t.Fatal(err)
		}
		if packed != nil {
			packed(batch + 1)
		}
		if batch == 0 {
			pinned = map[string]string{}
			for k, v := range want {
				pinned[k] = v
			}
			if err := s.pin(ctx, "hot-head"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if merge != nil {
		merge()
	}
	check("hot-head", pinned)
	for i := 0; i < 20; i++ {
		r := segmentRecord{ID: target[i%len(target)], Data: json.RawMessage(`{"account":"a1","owner":"u8","items":[]}`)}
		if i%3 == 0 {
			r.Deleted, r.Data = true, json.RawMessage(`{}`)
		} else if i%3 == 1 {
			r.Data = json.RawMessage(`{"account":"a1","owner":"u8","items":[{"label":"active","state":"other"},{"label":"decoy","state":"ready"}]}`)
		}
		if _, err := s.put(ctx, fmt.Sprintf("shared-%d", i), r, ""); err != nil {
			t.Fatal(err)
		}
		if r.Deleted {
			delete(want, r.ID)
		} else {
			want[r.ID] = string(r.Data)
		}
		if i == 11 {
			check("hot-head", pinned)
			if err := s.release(ctx, "hot-head"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.pin(ctx, "current"); err != nil {
		t.Fatal(err)
	}
	check("current", want)
	var other, retired int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FILTER(WHERE segment<>0),count(*) FILTER(WHERE segment=0 AND generation=1) FROM lake.segment_hot_raw").Scan(&other, &retired); err != nil || other != 2*(s.partCount()-1) || retired != 0 {
		t.Fatal("shared buffer retirement crossed segment boundary", other, retired, err)
	}
}

func TestSegmentSharedHotLocal(t *testing.T) {
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	runSQL(t, ctx, db, "ATTACH ':memory:' AS lake")
	c, x := segmentDefinition(t)
	segmentSharedExercise(t, ctx, segmentStore{db: db, tenant: "a", catalog: c, index: x}, nil, nil)
}

func segmentPackedFiles(t *testing.T, ctx context.Context, pg *sql.DB, binding string, batches int) {
	t.Helper()
	for _, table := range []string{"segment_hot_raw", "segment_hot_members"} {
		var files, keys int
		var records int64
		if err := pg.QueryRowContext(ctx, `SELECT count(DISTINCT f.data_file_id),count(DISTINCT p.partition_key_index),coalesce(sum(f.record_count),0)
 FROM `+scaleIdentifier(binding)+`.ducklake_data_file f JOIN `+scaleIdentifier(binding)+`.ducklake_table t USING(table_id)
 JOIN `+scaleIdentifier(binding)+`.ducklake_file_partition_value p USING(table_id,data_file_id)
 WHERE t.table_name=$1 AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL`, table).Scan(&files, &keys, &records); err != nil || files != batches || keys != 1 || records != int64(8*batches) {
			t.Fatal("hot batches were not packed across segments", table, files, keys, records, err)
		}
	}
	scaleLog(t, "SEGMENT_SHARED_HOT_PACKED", map[string]any{"batches": batches, "segments_per_batch": 8, "files_per_table": batches})
}
