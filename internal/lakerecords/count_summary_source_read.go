package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/fieldvalue"
)

// Immutable v2 entry wire format. Keep it independent of executable generation code.
type countSummaryV2SourceEntry struct {
	ID, Root string
	Total    int64
	Source   fieldvalue.CountSummarySource
}

type countSourceSetState struct {
	ID, Generation, Root, LastCollection string
	Count, Expected                      int64
	Sealed                               bool
	Tenant, DigestKey                    string
	Epoch                                int64
	HasExports                           bool
}

func (s countSourceSetState) ref() fieldvalue.CountSummarySourceSet {
	return fieldvalue.CountSummarySourceSet{Version: 2, ID: s.ID, Count: s.Count, Root: s.Root}
}

func (a *Admission) countSourceSet(ctx context.Context, q countSourceRowQuery, id, lock string) (countSourceSetState, error) {
	var s countSourceSetState
	s.ID = id
	err := q.QueryRowContext(ctx, `SELECT generation,tenant,source_revision,expected,count,root,last_collection,digest_key_id,has_exports,sealed
FROM lake_admission.count_summary_source_sets WHERE namespace=$1 AND id=$2 `+lock, a.namespace, id).Scan(&s.Generation, &s.Tenant, &s.Epoch, &s.Expected, &s.Count, &s.Root, &s.LastCollection, &s.DigestKey, &s.HasExports, &s.Sealed)
	if err != nil {
		return s, err
	}
	if !countSummaryHexDigest(id) || !countSummaryHexDigest(s.Generation) || !countSummaryHexDigest(s.Root) || s.Tenant == "" || s.Epoch < 0 || s.Expected < 1 || s.Count < 0 || s.Count > s.Expected || s.Sealed && (s.Count != s.Expected || s.DigestKey == "") {
		return s, ErrEvidence
	}
	return s, nil
}

func (a *Admission) countSourceEntry(ctx context.Context, q countSourceRowQuery, id, predicate string, key any) (countSummaryV2SourceEntry, error) {
	var b countSummaryV2SourceEntry
	var wire []byte
	var checksum, collection, build string
	err := q.QueryRowContext(ctx, `SELECT definition,checksum,collection,build FROM lake_admission.count_summary_source_entries WHERE namespace=$1 AND set_id=$2 AND `+predicate, a.namespace, id, key).Scan(&wire, &checksum, &collection, &build)
	if err != nil {
		return b, err
	}
	if len(wire) > 65536 || hashString(string(wire)) != checksum || json.Unmarshal(wire, &b) != nil || b.ID != build || b.Source.Coverage.Collection != collection || !b.Source.Valid() {
		return b, ErrEvidence
	}
	return b, nil
}

func (a *Admission) checkCountSourceSet(ctx context.Context, q countSourceRowQuery, p fieldvalue.CountSummaryProjection, current bool, lock string) error {
	if p.SourceSet == nil || !p.Complete() {
		return ErrEvidence
	}
	if p.SourceSet.Version == fieldvalue.CountSummaryScopeSourceSetVersion {
		return a.checkTrinoCountSourceSet(ctx, q, p, current, lock)
	}
	s, err := a.countSourceSet(ctx, q, p.SourceSet.ID, "")
	if err != nil {
		return err
	}
	if !s.Sealed || s.ref() != *p.SourceSet || s.Tenant != p.Tenant || p.Namespace != a.namespace || s.DigestKey != p.DigestKeyID || p.Generation != "g_"+s.Generation {
		return ErrEvidence
	}
	if current {
		epoch, e := a.countSourceEpoch(ctx, q, p.Tenant, lock)
		if e != nil {
			return e
		}
		if epoch != s.Epoch {
			return fieldvalue.ErrIncompleteCoverage
		}
	}
	return nil
}

// Lookup is bound to the immutable pinned descriptor, not the current catalog.
// A replacement cannot silently switch an old query to a new source binding.
func (a *Admission) CountSummaryProjectionSource(ctx context.Context, cut CountSummaryProjectionCut, field fieldvalue.FieldRef) (fieldvalue.CountSummarySource, error) {
	var zero fieldvalue.CountSummarySource
	if !cut.Valid() || cut.owner != a || field.Tenant != cut.Published.Projection.Tenant || field.Namespace != a.namespace {
		return zero, ErrEvidence
	}
	p := cut.Published.Projection
	if p.SourceSet == nil {
		return countSummarySource(p, field)
	}
	if err := a.checkCountSummarySourcePin(ctx, cut); err != nil {
		return zero, err
	}
	if p.SourceSet.Version == fieldvalue.CountSummaryScopeSourceSetVersion {
		source, err := a.trinoCountSourceEntry(ctx, p.SourceSet.ID, field.Collection)
		if err != nil {
			return zero, err
		}
		if source.Coverage.Scope != field.Scope || source.Coverage.DigestKeyID != p.DigestKeyID {
			return zero, ErrEvidence
		}
		return source, nil
	}
	b, err := a.countSourceEntry(ctx, a.control, p.SourceSet.ID, "collection_hash=$3", hashString(field.Collection))
	if errors.Is(err, sql.ErrNoRows) {
		return zero, fieldvalue.ErrIncompleteCoverage
	}
	if err != nil {
		return zero, err
	}
	if b.Source.Coverage.Scope != field.Scope || b.Source.Coverage.DigestKeyID != p.DigestKeyID {
		return zero, ErrEvidence
	}
	return b.Source, nil
}

func (a *Admission) checkCountSummarySourcePin(ctx context.Context, cut CountSummaryProjectionCut) error {
	if !cut.Valid() || cut.owner != a || cut.Published.Projection.Namespace != a.namespace || cut.Published.Projection.SourceSet == nil {
		return ErrEvidence
	}
	p := cut.Published.Projection
	var pinned bool
	err := a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.count_summary_projection_pins p
WHERE p.namespace=$1 AND p.token=$2 AND p.tenant=$3 AND p.source_set_id=$4 AND p.source_set_version=$5
AND p.values_table_name=$6 AND p.values_table_uuid=$7 AND p.values_snapshot=$8
AND p.fields_table_name=$9 AND p.fields_table_uuid=$10 AND p.fields_snapshot=$11
AND (p.until_at>clock_timestamp() OR EXISTS(SELECT 1 FROM lake_admission.count_summary_projection_uses u WHERE u.namespace=p.namespace AND u.token=p.token)))`, a.namespace, cut.token, p.Tenant, p.SourceSet.ID, p.SourceSet.Version, cut.Published.ValuesTable, p.Values.TableUUID, p.Values.Snapshot, cut.Published.FieldsTable, p.Fields.TableUUID, p.Fields.Snapshot).Scan(&pinned)
	if err != nil {
		return err
	}
	if !pinned {
		return ErrQueryCut
	}
	return a.checkCountSourceSet(ctx, a.control, p, false, "")
}

// CountSummaryProjectionSourcePage resolves a pinned reference, not today's
// catalog. Both supported reference versions use ordinal keysets, at most 128
// rows / 1 MiB. Advance by len(page); a short page is not an end-of-set signal.
func (a *Admission) CountSummaryProjectionSourcePage(ctx context.Context, cut CountSummaryProjectionCut, after int64, limit int) ([]fieldvalue.CountSummarySource, error) {
	if limit < 1 || limit > 128 || after < 0 {
		return nil, ErrEvidence
	}
	if err := a.checkCountSummarySourcePin(ctx, cut); err != nil {
		return nil, err
	}
	p := cut.Published.Projection
	if after > p.SourceSet.Count {
		return nil, ErrEvidence
	}
	if after == p.SourceSet.Count {
		return nil, nil
	}
	var out []fieldvalue.CountSummarySource
	if p.SourceSet.Version == fieldvalue.CountSummaryScopeSourceSetVersion {
		plan, err := a.TrinoSummaryPlan(ctx, p.SourceSet.ID)
		if err != nil {
			return nil, err
		}
		entries, err := a.TrinoSummaryAdmissionPage(ctx, plan.Admission, after, limit)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			out = append(out, entry.Source)
		}
	} else {
		rows, err := a.control.QueryContext(ctx, `SELECT ordinal,definition,checksum,collection,build FROM (
 SELECT *,sum(octet_length(definition)) OVER(ORDER BY ordinal) page_bytes FROM (
 SELECT ordinal,definition,checksum,collection,build FROM lake_admission.count_summary_source_entries WHERE namespace=$1 AND set_id=$2 AND ordinal>$3 ORDER BY ordinal LIMIT $4
 ) candidates) bounded WHERE page_bytes<=1048576 ORDER BY ordinal`, a.namespace, p.SourceSet.ID, after, limit)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var ordinal int64
			var wire []byte
			var checksum, collection, build string
			var entry countSummaryV2SourceEntry
			if err = rows.Scan(&ordinal, &wire, &checksum, &collection, &build); err != nil {
				return nil, err
			}
			if ordinal != after+int64(len(out))+1 || len(wire) > 65536 || hashString(string(wire)) != checksum || json.Unmarshal(wire, &entry) != nil || entry.ID != build || entry.Source.Coverage.Collection != collection || !entry.Source.Valid() {
				return nil, ErrEvidence
			}
			out = append(out, entry.Source)
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
	}
	if len(out) == 0 || int64(len(out)) > p.SourceSet.Count-after {
		return nil, ErrEvidence
	}
	for _, source := range out {
		c := source.Coverage
		if c.Tenant != p.Tenant || c.Namespace != p.Namespace || c.DigestKeyID != p.DigestKeyID || c.Extraction != p.Extraction || c.Normalization != p.Normalization {
			return nil, ErrEvidence
		}
	}
	return out, nil
}
