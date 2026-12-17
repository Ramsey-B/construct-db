package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
)

// readAfterReceipts checks retained receipts afresh, in one bounded statement.
// It does not cache completion: a pending receipt can become complete between
// polls, and a retired receipt must still pass the ordinary token-expiry check.
func (a *Admission) readAfterReceipts(ctx context.Context, after []ReadAfter) ([]Receipt, error) {
	if len(after) > MaxBatchRecords {
		return nil, ErrBatchLimit
	}
	if len(after) == 0 {
		return nil, nil
	}
	type lookup struct {
		Index     int    `json:"idx"`
		Scope     string `json:"scope"`
		Record    string `json:"record_hash"`
		Operation string `json:"operation_hash"`
	}
	input := make([]lookup, len(after))
	for i, ref := range after {
		if err := a.store.validate(Mutation{Key: ref.Key, OperationID: ref.OperationID, Delete: true}); err != nil {
			return nil, err
		}
		input[i] = lookup{i, scopeKey(ref.Key.Collection), hashString(ref.Key.RecordID), hashString(ref.OperationID)}
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	rows, err := a.control.QueryContext(ctx, `SELECT i.idx,c.tenant,c.collection,h.record_id,r.operation_id,
r.revision,r.complete,r.expires_at,coalesce(r.payload_revision,0),coalesce(r.unchanged,false)
FROM jsonb_to_recordset($2::jsonb) AS i(idx INTEGER,scope TEXT,record_hash TEXT,operation_hash TEXT)
JOIN lake_admission.receipts r ON r.namespace=$1 AND r.scope=i.scope AND r.record_hash=i.record_hash AND r.operation_hash=i.operation_hash
JOIN lake_admission.collections c ON c.namespace=r.namespace AND c.scope=r.scope
JOIN lake_admission.heads h ON h.namespace=r.namespace AND h.scope=r.scope AND h.record_hash=r.record_hash`, a.namespace, string(encoded))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Receipt, len(after))
	seen := make([]bool, len(after))
	for rows.Next() {
		var i int
		var tenant, collection, record, operation string
		var expiry sql.NullTime
		var receipt Receipt
		if err = rows.Scan(&i, &tenant, &collection, &record, &operation, &receipt.Revision, &receipt.Complete, &expiry, &receipt.PayloadRevision, &receipt.Unchanged); err != nil {
			return nil, err
		}
		if i < 0 || i >= len(after) || seen[i] {
			return nil, ErrEvidence
		}
		ref := after[i]
		if tenant != ref.Key.TenantID || collection != ref.Key.CollectionID || record != ref.Key.RecordID || operation != ref.OperationID {
			return nil, ErrEvidence
		}
		receipt.ExpiresAt = expiry.Time
		out[i], seen[i] = receipt, true
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	for i, found := range seen {
		if !found {
			// Preserve missing/expired/invalid classification, including a receipt
			// that completed concurrently with the batch statement.
			out[i], err = a.Receipt(ctx, after[i].Key, after[i].OperationID)
			if err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}
