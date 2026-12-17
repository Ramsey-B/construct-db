package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"jsonstorage/internal/fieldvalue"
)

func followsDigestBase(prior, source fieldvalue.CountSummarySource, t *countTransition) bool {
	a, b := prior.Coverage, source.Coverage
	return t != nil && prior.Valid() && source.Valid() && a.Scope == b.Scope && a.Source.TableUUID == b.Source.TableUUID &&
		a.Extraction == b.Extraction && a.Normalization == b.Normalization && a.DigestKeyID == b.DigestKeyID &&
		t.UUID == prior.Occurrences.TableUUID && t.From == prior.Occurrences.Snapshot &&
		t.UUID == source.Occurrences.TableUUID && t.To == source.Occurrences.Snapshot && t.AfterOrigin == b.Source.Snapshot &&
		t.From != t.To && len(t.IDs) > 0 && len(t.IDs) <= maxFieldValueChangesPerTurn
}

func (w *CountSummaryProjectionWorker) buildDigestFragments(ctx context.Context, heads [3]TableSnapshot, input CountSummaryInputCut, source fieldvalue.CountSummarySource, prior digestCollection) (digestCollection, error) {
	var out digestCollection
	name := source.Coverage.Collection
	proof, err := fieldvalue.CountSummarySourceProof([]fieldvalue.CountSummarySource{source})
	if err != nil {
		return out, err
	}
	if old, e := fieldvalue.CountSummarySourceProof([]fieldvalue.CountSummarySource{prior.Source}); e == nil && old == proof {
		prior.Source = source
		return prior, nil
	}
	t := input.transitions[name]
	if !prior.needsExpansion() && followsDigestBase(prior.Source, source, t) {
		err = timeCountSummaryPhase(ctx, "count_ranges_delta", func() error {
			var e error
			out, e = w.reduceRanges(ctx, heads, input, source, prior, t)
			return e
		})
		if err == nil || ctx.Err() != nil {
			return out, err
		}
	}
	// A skipped cut, unavailable predecessor, or invalid auxiliary data can
	// never be repaired by applying just the most recent list of record IDs.
	fullErr := timeCountSummaryPhase(ctx, "count_ranges_full", func() error {
		var e error
		out, e = w.reduceRanges(ctx, heads, input, source, digestCollection{}, nil)
		return e
	})
	if fullErr != nil {
		return digestCollection{}, errors.Join(err, fullErr)
	}
	return out, nil
}

func (w *CountSummaryProjectionWorker) reduceRanges(ctx context.Context, heads [3]TableSnapshot, input CountSummaryInputCut, source fieldvalue.CountSummarySource, prior digestCollection, t *countTransition) (digestCollection, error) {
	var empty digestCollection
	dir, err := os.MkdirTemp(w.tempRoot, "digest-")
	if err != nil {
		return empty, err
	}
	defer os.RemoveAll(dir)
	db, err := w.reader.open(ctx)
	if err != nil {
		return empty, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	options := w.options
	options.TempDir = filepath.Join(dir, "spill")
	options.Threads = 1
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return empty, err
	}
	b := rangeBuild{ctx: ctx, db: db, dir: dir, source: source}
	var touched map[int]bool
	values, fields := filepath.Join(dir, "values.parquet"), filepath.Join(dir, "fields.parquet")
	if t == nil {
		wire, e := json.Marshal(source)
		if e != nil {
			return empty, e
		}
		task := countTask{Source: source, Input: hashString(string(wire)), Table: input.table, Widths: true}
		if err = input.spark.prepareCounts(ctx, task, values, fields, int64(options.SpillMiB)<<20); err != nil {
			return empty, err
		}
		if err = b.baseline(values, fields); err != nil {
			return empty, err
		}
		if err = db.QueryRowContext(ctx, "SELECT count(*)<=? FROM refreshed", compactDigestRows).Scan(&b.compact); err != nil {
			return empty, err
		}
	} else {
		b.compact = prior.Compact
		if err = b.changes(input.Snapshot, *t); err != nil {
			return empty, err
		}
		if touched, err = b.delta(prior); err != nil {
			return empty, err
		}
	}
	if err = b.rollup(touched); err != nil {
		return empty, err
	}
	if t == nil {
		if err = b.check(`WITH a AS (SELECT * EXCLUDE(width_total) FROM totals), b AS (FROM read_parquet(?))
 SELECT count(*) FROM ((FROM a EXCEPT ALL FROM b) UNION ALL (FROM b EXCEPT ALL FROM a))`, fields); err != nil {
			return empty, err
		}
	}
	return b.fragments(heads, w.admission.store.projectionPublisher, prior, touched)
}

func (b rangeBuild) fragments(heads [3]TableSnapshot, p *projectionPublisher, prior digestCollection, touched map[int]bool) (digestCollection, error) {
	next := digestCollection{Source: b.source, Compact: b.compact, Ranges: map[int]digestPair{}}
	for i, pair := range prior.Ranges {
		if !touched[i] && pair.Values.Rows > 0 {
			next.Ranges[i] = pair
		}
	}
	parts, err := b.split()
	if err != nil {
		return next, err
	}
	// An empty collection still has typed, readable Iceberg snapshots.
	if len(parts)+len(next.Ranges) == 0 {
		parts[0] = ""
	}
	owner := hashString(b.source.Coverage.Collection)
	write := func(table int, part, query, order string) (BulkRegistrationFile, error) {
		var empty BulkRegistrationFile
		path := filepath.Join(b.dir, fmt.Sprintf("part-%d-%s.parquet", table, part))
		if e := b.output(path, query); e != nil {
			return empty, e
		}
		defer os.Remove(path)
		var a CountSummaryArtifact
		var e error
		prefix := "/data/digest/"
		if part == "stats" {
			var rows int64
			if e = b.db.QueryRowContext(b.ctx, "SELECT count(*) FROM stats").Scan(&rows); e != nil {
				return empty, e
			}
			a, e = countFileReceipt(path, rows)
			prefix = "/digest-stats/"
		} else {
			a, e = inspectCountSummaryOrderedArtifact(b.ctx, path, order)
			if e == nil {
				e = verifyMembershipFragmentScope(path, fieldvalue.MembershipSource{Coverage: b.source.Coverage})
			}
		}
		if e != nil {
			return empty, e
		}
		location := strings.TrimRight(heads[table].registrationLocation, "/") + prefix + owner + "/" + part + "/" + a.SHA256 + ".parquet"
		return p.uploadOwned(b.ctx, location, path, a.SHA256, a.FileBytes, a.Rows)
	}
	for id, file := range parts {
		from := "refreshed"
		if file != "" {
			from = "read_parquet('" + membershipSQLString(file) + "',hive_partitioning=false)"
		}
		part := strconv.Itoa(id)
		values, e := write(0, part, "SELECT "+digestScope+",memberships,occurrences,known_noise FROM "+from+" ORDER BY "+digestKeys, digestScope)
		if e != nil {
			return next, e
		}
		const order = "value_digest,value_type,collection,field_id,tenant,namespace,digest_key_id"
		members, e := write(2, part, "SELECT "+digestScope+" FROM "+from+" ORDER BY "+order, order)
		if e != nil || members.Rows != values.Rows {
			return next, errors.Join(e, ErrEvidence)
		}
		next.Ranges[id] = digestPair{Values: values, Members: members}
	}
	next.Fields, err = write(1, "fields", "SELECT * EXCLUDE(width_total) FROM totals ORDER BY field_id,value_type", "tenant,namespace,collection,field_id,value_type,digest_key_id")
	if err != nil {
		return next, err
	}
	next.Stats, err = write(1, "stats", "FROM stats ORDER BY field_id,value_type,part,width", "")
	return next, err
}
