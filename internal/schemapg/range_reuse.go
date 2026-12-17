package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/schemacatalog"
)

// These are cache budgets, not collection/field/record limits. A miss or declined
// admission leaves the durable build checkpoint and exact recomputation intact.
const RangeAggregateCacheEntries = 128
const RangeAggregateCacheBytes = 16 << 20

func (r *Repository) cacheRangeAggregate(ctx context.Context, tx *sql.Tx, b schemacatalog.RangeBuild, w schemacatalog.RangeWork) error {
	key, err := rangeAggregateKey(b, w)
	if err != nil {
		return err
	}
	scope := checkpointScope(b.Source.Collection)
	var count, size int64
	var exists bool
	// lockBuild already serializes admissions/restores for this collection. TTL
	// pruning may delete concurrently, which can only make this estimate stricter.
	err = tx.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(octet_length(evidence)),0),coalesce(bool_or(cache_key=$3),false) FROM json_schema.range_aggregates WHERE namespace=$1 AND scope=$2`, r.namespace, scope, key).Scan(&count, &size, &exists)
	if err != nil || exists {
		return err
	}
	if count >= RangeAggregateCacheEntries || size+int64(len(w.Evidence)) > RangeAggregateCacheBytes {
		var victim string
		var victimBytes int64
		err = tx.QueryRowContext(ctx, `SELECT cache_key,octet_length(evidence) FROM json_schema.range_aggregates WHERE namespace=$1 AND scope=$2 ORDER BY touched,cache_key LIMIT 1`, r.namespace, scope).Scan(&victim, &victimBytes)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		// At most one eviction per checkpoint. If it cannot make enough space,
		// decline admission rather than doing unbounded cleanup in a worker turn.
		if count-1 >= RangeAggregateCacheEntries || size-victimBytes+int64(len(w.Evidence)) > RangeAggregateCacheBytes {
			return nil
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.range_aggregates WHERE namespace=$1 AND scope=$2 AND cache_key=$3`, r.namespace, scope, victim); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.range_aggregates(namespace,scope,cache_key,units,evidence) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, r.namespace, scope, key, w.Unit, w.Evidence)
	return err
}

func rangeAggregateKey(b schemacatalog.RangeBuild, w schemacatalog.RangeWork) (string, error) {
	if w.Contributions == nil {
		return "", schemacatalog.ErrNotReady
	}
	source, err := schemacatalog.RangeAggregateSource(b, w)
	if err != nil {
		return "", err
	}
	wire, _ := json.Marshal([]any{source, b.Limits, w.Range})
	return schemacatalog.UnitDigest(string(wire)), nil
}

func (r *Repository) RestoreRange(ctx context.Context, b schemacatalog.RangeBuild, w schemacatalog.RangeWork) (schemacatalog.RangeWork, bool, error) {
	if w.Unit != 0 || len(w.Evidence) != 0 || !w.Contributions.Matches(b) {
		return w, false, schemacatalog.ErrNotReady
	}
	// Search the bounded cache, not every unit in a potentially huge inventory.
	// Only one selected payload is decoded; candidate prefix lookups are indexed.
	rows, err := r.db.QueryContext(ctx, `SELECT cache_key,units FROM json_schema.range_aggregates WHERE namespace=$1 AND scope=$2 AND units<=$3 ORDER BY units DESC,cache_key LIMIT $4`, r.namespace, checkpointScope(b.Source.Collection), b.Units, RangeAggregateCacheEntries)
	if err != nil {
		return w, false, err
	}
	type candidate struct {
		key   string
		units int
	}
	var candidates []candidate
	for rows.Next() {
		var v candidate
		if err = rows.Scan(&v.key, &v.units); err != nil {
			rows.Close()
			return w, false, err
		}
		candidates = append(candidates, v)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return w, false, err
	}
	var evidence []byte
	var units int
	var key string
	for _, v := range candidates {
		probe := w
		probe.Unit = v.units
		expected, e := rangeAggregateKey(b, probe)
		if e != nil {
			return w, false, e
		}
		if expected == v.key {
			key, units = v.key, v.units
			break
		}
	}
	if key == "" {
		return w, false, nil
	}
	err = r.db.QueryRowContext(ctx, `SELECT evidence FROM json_schema.range_aggregates WHERE namespace=$1 AND scope=$2 AND cache_key=$3 AND units=$4`, r.namespace, checkpointScope(b.Source.Collection), key, units).Scan(&evidence)
	if errors.Is(err, sql.ErrNoRows) {
		return w, false, nil
	}
	if err != nil {
		return w, false, err
	}
	restored := w
	restored.Unit, restored.Evidence = units, evidence
	expectedKey, err := rangeAggregateKey(b, restored)
	if err != nil || expectedKey != key {
		return w, false, schemacatalog.ErrNotReady
	}
	restored.Checkpoint, err = r.checkpoints.Decode(evidence)
	if err != nil {
		return w, false, schemacatalog.ErrNotReady
	}
	if _, err = rangeAggregate(b, restored); err != nil {
		return w, false, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return w, false, err
	}
	defer tx.Rollback()
	if err = r.lockBuild(ctx, tx, b); err != nil {
		return w, false, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE json_schema.range_work SET revision=revision+1,unit_index=$4,evidence=$5 WHERE build=$1 AND id=$2 AND revision=$3 AND NOT done AND unit_index=0 AND octet_length(evidence)=0 AND after_path=$6 AND through_path=$7`, b.ID, w.ID, w.Revision, units, evidence, w.Range.After, w.Range.Through)
	if err = changedOne(res, err); err != nil {
		return w, false, err
	}
	// An entry removed by concurrent TTL pruning is harmless; this turn already
	// copied and fully validated its evidence before acquiring the build lock.
	if _, err = tx.ExecContext(ctx, `UPDATE json_schema.range_aggregates SET touched=clock_timestamp() WHERE namespace=$1 AND scope=$2 AND cache_key=$3`, r.namespace, checkpointScope(b.Source.Collection), key); err != nil {
		return w, false, err
	}
	if err = tx.Commit(); err != nil {
		return w, false, err
	}
	restored.Revision++
	return restored, true, nil
}

var _ schemacatalog.RangeReuse = (*Repository)(nil)
