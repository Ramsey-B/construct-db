package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// Single-shard fixture adapter; production writes acquire their pair atomically.
func (a *Admission) beginFieldValueWrite(ctx context.Context, table string) (string, error) {
	tokens, err := a.beginFieldValueWrites(ctx, []string{table})
	if err != nil {
		return "", err
	}
	return tokens[0], nil
}

func TestFieldValueWriteHandoff(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("write_handoff_%d", time.Now().UnixNano())}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(a.Init(ctx))
	tables := []string{"occurrences_v2_s0000", "occurrences_v2_s0000_p"}
	for _, table := range tables {
		_, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot,commits_since_reclaim,compaction_due)
VALUES($1,$2,'00000000-0000-0000-0000-000000000009','11',32,true)`, a.namespace, table)
		must(err)
	}
	cut, active, err := a.beginFieldValueCompaction(ctx, tables[1], false)
	must(err)
	if !active {
		t.Fatal("initial compaction not admitted")
	}
	if _, err = a.beginFieldValueWrites(ctx, tables); !errors.Is(err, ErrBackpressure) {
		t.Fatal("writer entered active maintenance", err)
	}
	var writes, waiting int
	must(db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_writes WHERE namespace=$1`, a.namespace).Scan(&writes))
	must(db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_shards WHERE namespace=$1 AND writer_wait_until>clock_timestamp()`, a.namespace).Scan(&waiting))
	if writes != 0 || waiting != 2 {
		t.Fatal("partial pair or lost waiter", writes, waiting)
	}
	if _, _, err = a.freezeFieldValueReclaim(ctx, tables[0], false); !errors.Is(err, ErrBackpressure) {
		t.Fatal("other maintenance split waiting writer", err)
	}
	resumed, active, err := a.beginFieldValueCompaction(ctx, tables[1], false)
	must(err)
	if !active || resumed.operation != cut.operation {
		t.Fatal("waiter interrupted replay", resumed, active)
	}
	// Model verified completion of the held operation, without granting a writer
	// or changing either table's identity. The idle handoff must survive a restart.
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='idle' WHERE namespace=$1`, a.namespace)
	must(err)
	a = &Admission{control: db, store: &Store{}, namespace: a.namespace}
	if _, active, err = a.beginFieldValueCompaction(ctx, tables[1], false); err != nil || active {
		t.Fatal("compaction overtook waiting writer", active, err)
	}
	tokens, err := a.beginFieldValueWrites(ctx, tables)
	must(err)
	if len(tokens) != 2 {
		t.Fatal("pair incomplete", tokens)
	}
	if _, _, err = a.freezeFieldValueReclaim(ctx, tables[0], false); !errors.Is(err, ErrBackpressure) {
		t.Fatal("cleanup entered active writer", err)
	}
	if _, active, err = a.beginFieldValueCompaction(ctx, tables[1], false); err != nil || active {
		t.Fatal("compaction entered active writer", active, err)
	}
	for i, table := range tables {
		must(a.finishFieldValueWrite(table, tokens[i]))
	}
	if _, active, err = a.beginFieldValueCompaction(ctx, tables[1], false); err != nil || !active {
		t.Fatal("writer starved subsequent maintenance", active, err)
	}
	// A vanished waiter does not permanently disable maintenance.
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='idle',writer_wait_until=clock_timestamp()-interval '1 second' WHERE namespace=$1`, a.namespace)
	must(err)
	if _, _, err = a.freezeFieldValueReclaim(ctx, tables[0], false); err != nil {
		t.Fatal("expired waiter blocked cleanup", err)
	}
}
