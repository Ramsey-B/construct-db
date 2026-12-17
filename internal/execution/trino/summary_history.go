package trino

import (
	"context"
	"errors"
)

// Maintenance is batched to amortize native expiration, not timed relative to
// ingestion. Only private append-only assembly tables are in scope. The first
// 31 snapshots stay; at 32 they shrink to two before the next assembly checkpoint.
const SummaryAssemblyHistoryLimit = 32
const summaryAssemblyHistoryRetain = 2

func summaryHistoryStatement(table TableName) (string, error) {
	name, err := table.sql()
	if err != nil {
		return "", err
	}
	return "ALTER TABLE " + name + " EXECUTE expire_snapshots(retention_threshold => '0s', retain_last => 2)", nil
}

// MaintainSummaryAssemblyHistory runs after both writes have durable receipts,
// before the assembly checkpoint permits a successor. Existing two-write jobs
// remain readable. Maintenance, when needed, uses journal ordinals 2/3, so job
// fencing/qualified registration/retirement also cover its native queries.
//
// No user-visible historical snapshot is expired: serving generations use unique
// tables and expose only their final head. Private intermediate heads have no
// public readers; the newest two are retained anyway. Recovery uses the current
// head's parent ID and durable receipts, not a retained ancestor metadata entry.
// Exclusive service ownership and never-reused table names remain required.
func MaintainSummaryAssemblyHistory(ctx context.Context, client *Client, journal *SummaryJournal, in SummaryAssemblyInput, receipts []Result, catalog SummaryAssemblyCatalog) error {
	if client == nil || catalog == nil {
		return ErrSummaryFence
	}
	outputs, err := SummaryAssemblyOutputs(in, journal, receipts)
	if err != nil {
		return err
	}
	var enrolled bool
	if err = journal.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND ordinal>=2)`, journal.namespace, journal.id).Scan(&enrolled); err != nil {
		return err
	}
	needed := enrolled
	for _, out := range outputs {
		proof, e := catalog(ctx, out.Table, out.Marker)
		if e != nil {
			return e
		}
		if !historyHeadMatches(out, proof) {
			return ErrSummaryFence
		}
		needed = needed || proof.Snapshots >= SummaryAssemblyHistoryLimit
	}
	if !needed {
		return nil
	}
	// The catalog's normal seven-day retention guard stays unchanged. Only this
	// short-lived, owned-table command gets the zero-age session override.
	maintenance := *client
	maintenance.summaryHistoryCatalog = outputs[0].Table.Catalog
	for i, out := range outputs {
		statement, err := summaryHistoryStatement(out.Table)
		if err != nil {
			return err
		}
		op, err := journal.beginForClient(ctx, i+2, statement, &maintenance)
		if err != nil {
			return err
		}
		if op.Result != nil {
			if op.Result.CatalogCommit == nil || *op.Result.CatalogCommit != out.Commit || op.Result.UpdateCount == nil || *op.Result.UpdateCount != 0 {
				return ErrSummaryFence
			}
			continue
		}
		proof, err := catalog(ctx, out.Table, out.Marker)
		if err != nil || !historyHeadMatches(out, proof) {
			return errors.Join(ErrSummaryFence, err)
		}
		if proof.Snapshots > summaryAssemblyHistoryRetain {
			if !op.Fresh {
				// An unknown native mutation is never resubmitted blindly. The
				// host can reconcile a committed trim or retire this private job.
				return ErrSummaryUnknown
			}
			result, err := maintenance.QueryObserved(ctx, statement, func(id string) error { return journal.observe(ctx, i+2, id) })
			if err != nil {
				return err
			}
			op.QueryID = result.ID
			proof, err = catalog(ctx, out.Table, out.Marker)
			if err != nil {
				return err
			}
		}
		if !historyHeadMatches(out, proof) || proof.Snapshots > summaryAssemblyHistoryRetain {
			return ErrSummaryUnknown
		}
		zero := int64(0)
		if err = journal.complete(ctx, i+2, Result{ID: op.QueryID, CatalogCommit: &proof.Commit, UpdateCount: &zero, Reconciled: true}); err != nil {
			return err
		}
	}
	return nil
}

func historyHeadMatches(out SummaryAssemblyCut, proof SummaryCatalogState) bool {
	return proof.Commit == out.Commit && proof.Rows == out.Rows && proof.Snapshots > 0
}
