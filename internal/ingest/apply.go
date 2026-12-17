package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
)

// Submit ceilings. Admission rejects a larger batch. A single record above the
// byte ceiling is still submitted alone. Keep these equal to
// lakerecords.MaxBatchRecords and lakerecords.MaxBatchInputBytes.
const (
	MaxSubmitRecords = 128
	MaxSubmitBytes   = 8 << 20
)

// Records is the collection admission port. Issue returns one record-bound
// token. Submit admits that token. A retry must submit the same token and bytes.
type Records interface {
	Issue(ctx context.Context, key jsonprofile.RecordKey) (string, error)
	Submit(ctx context.Context, batch []RecordWrite) error
}

// RecordWrite is one admitted mutation. A deletion carries no raw body.
type RecordWrite struct {
	Key         jsonprofile.RecordKey
	OperationID string
	Raw         []byte
	Deleted     bool
}

// TokenKey identifies the bytes a token was issued for.
type TokenKey struct {
	Integration string
	Tenant      string
	Collection  string
	Partition   string
	RecordID    string
	Digest      string
	Deleted     bool
}

// Tokens remember an issued operation token. Put happens before Submit, so a
// crash in between retries the same token instead of minting another receipt.
type Tokens interface {
	Get(ctx context.Context, key TokenKey) (operationID string, ok bool, err error)
	Put(ctx context.Context, key TokenKey, operationID string) error
}

// Checkpoints remember opaque adapter state. Put is called only after every
// message the checkpoint covers has been accepted.
type Checkpoints interface {
	Put(ctx context.Context, partition, state string) error
	Get(ctx context.Context, partition string) (string, bool, error)
}

// Spec names the collection and how a source item becomes a record id.
type Spec struct {
	IntegrationID string
	TenantID      string
	CollectionID  string
	IDField       string
}

// Result is what one apply did. Quarantined items were not written.
type Result struct {
	Written     int
	Deleted     int
	Quarantined int
	FullListing bool
	SourceTotal *int64
	Reconciled  int
	Held        int
	Incident    string
}

// Apply pulls one read and writes it. Each Submit stays within admission's
// batch ceiling. A checkpoint is stored only after the records it covers have
// been accepted. An expired token or an unknown commit is returned as-is; Apply
// does not mint a replacement.
func Apply(ctx context.Context, adapter Adapter, req ReadRequest, spec Spec, records Records, tokens Tokens, checkpoints Checkpoints, quarantine Quarantine) (Result, error) {
	if records == nil || tokens == nil {
		return Result{}, errors.New("admission and token store are required")
	}
	if spec.IDField == "" {
		spec.IDField = "id"
	}
	if checkpoints != nil && req.State == "" {
		state, ok, err := checkpoints.Get(ctx, req.Partition)
		if err != nil {
			return Result{}, err
		}
		if ok {
			req.State = state
		}
	}
	var result Result
	var pending []accepted
	var seen, idFailures int
	var delta listingDelta
	book, _ := checkpoints.(listingBook)
	err := adapter.Read(ctx, req, func(msg Message) error {
		switch {
		case msg.Record != nil:
			seen++
			return acceptOne(ctx, spec, msg.Record.Partition, msg.Record.Data, false, records, tokens, quarantine, &pending, &result, seen, &idFailures, &delta)
		case msg.Removed != nil:
			seen++
			raw := msg.Removed.Data
			if len(raw) == 0 {
				encoded, _ := json.Marshal(map[string]string{spec.IDField: msg.Removed.ID})
				raw = encoded
			}
			return acceptOne(ctx, spec, msg.Removed.Partition, raw, true, records, tokens, quarantine, &pending, &result, seen, &idFailures, &delta)
		case msg.Checkpoint != nil:
			if err := flush(ctx, spec, records, tokens, pending, &result, &delta); err != nil {
				return err
			}
			pending = nil
			if book != nil {
				if err := book.CommitListing(ctx, msg.Checkpoint.Partition, msg.Checkpoint.State, msg.Checkpoint.Discard, msg.Checkpoint.Restart, delta); err != nil {
					return err
				}
				delta = listingDelta{}
				return nil
			}
			if checkpoints != nil {
				return checkpoints.Put(ctx, msg.Checkpoint.Partition, msg.Checkpoint.State)
			}
		case msg.PartitionComplete != nil:
			if err := flush(ctx, spec, records, tokens, pending, &result, &delta); err != nil {
				return err
			}
			pending = nil
			if book != nil && delta.Seen != 0 {
				if err := book.CommitListing(ctx, msg.PartitionComplete.Partition, "", false, false, delta); err != nil {
					return err
				}
				delta = listingDelta{}
			}
			if book != nil {
				if err := book.FinishListing(ctx, msg.PartitionComplete.Partition, listingFinish{
					Full: msg.PartitionComplete.FullListing, SourceTotal: msg.PartitionComplete.SourceTotal,
				}); err != nil {
					return err
				}
			}
			if msg.PartitionComplete.FullListing {
				if err := reconcilePartition(ctx, spec, records, tokens, checkpoints, msg.PartitionComplete.Partition, &result); err != nil {
					return err
				}
			}
			result.FullListing = msg.PartitionComplete.FullListing
			result.SourceTotal = msg.PartitionComplete.SourceTotal
		}
		return nil
	})
	return result, err
}

type accepted struct {
	partition string
	id        string
	raw       []byte
	deleted   bool
}

func acceptOne(ctx context.Context, spec Spec, partition string, raw []byte, deleted bool, records Records, tokens Tokens, quarantine Quarantine, pending *[]accepted, result *Result, seen int, idFailures *int, delta *listingDelta) error {
	item, defect := classify(spec, partition, raw, deleted)
	if defect != nil {
		if err := hold(ctx, quarantine, defect, result, seen, idFailures); err != nil {
			return err
		}
		delta.Seen++
		delta.Quarantined++
		if defect.RecordID != "" {
			delta.SeenIDs = append(delta.SeenIDs, defect.RecordID)
		}
		return nil
	}
	delta.Seen++
	delta.SeenIDs = append(delta.SeenIDs, item.id)
	if deleted {
		delta.RemovedIDs = append(delta.RemovedIDs, item.id)
	} else {
		delta.TouchedIDs = append(delta.TouchedIDs, item.id)
	}
	next, err := enqueue(ctx, spec, records, tokens, *pending, item, result, delta)
	if err != nil {
		return err
	}
	*pending = next
	return nil
}

func classify(spec Spec, partition string, raw []byte, deleted bool) (accepted, *Defect) {
	if len(raw) > jsonprofile.MaxRecordBytes {
		return accepted{}, &Defect{Partition: partition, RecordID: recordID(spec, raw), Reason: reasonTooLarge, Body: append([]byte(nil), raw...)}
	}
	var doc map[string]json.RawMessage
	if json.Unmarshal(raw, &doc) != nil {
		return accepted{}, &Defect{Partition: partition, Reason: reasonNotJSON, Body: append([]byte(nil), raw...)}
	}
	id := recordID(spec, raw)
	if id == "" {
		return accepted{}, &Defect{Partition: partition, Reason: reasonNoID, Body: append([]byte(nil), raw...)}
	}
	body := append([]byte(nil), raw...)
	if deleted {
		body = nil
	}
	return accepted{partition: partition, id: id, raw: body, deleted: deleted}, nil
}

func recordID(spec Spec, raw []byte) string {
	var doc map[string]json.RawMessage
	if json.Unmarshal(raw, &doc) != nil {
		return ""
	}
	var id string
	if json.Unmarshal(doc[spec.IDField], &id) != nil {
		return ""
	}
	return id
}

func hold(ctx context.Context, quarantine Quarantine, defect *Defect, result *Result, seen int, idFailures *int) error {
	if quarantine == nil {
		result.Quarantined++
		if defect.Reason == reasonTooLarge {
			return ErrRecordTooLarge
		}
		return errors.New(defect.Reason)
	}
	if err := quarantine.Put(ctx, *defect); err != nil {
		return err
	}
	result.Quarantined++
	if defect.Reason == reasonNoID {
		*idFailures++
	}
	if tooManyDefects(seen, result.Quarantined, *idFailures) {
		return ErrDefectRate
	}
	return nil
}

func enqueue(ctx context.Context, spec Spec, records Records, tokens Tokens, pending []accepted, item accepted, result *Result, delta *listingDelta) ([]accepted, error) {
	if mustFlush(spec, pending, item) {
		if err := flush(ctx, spec, records, tokens, pending, result, delta); err != nil {
			return pending, err
		}
		pending = nil
	}
	return append(pending, item), nil
}

func mustFlush(spec Spec, pending []accepted, item accepted) bool {
	if len(pending) == 0 {
		return false
	}
	for _, have := range pending {
		if have.id == item.id {
			return true
		}
	}
	if len(pending)+1 > MaxSubmitRecords {
		return true
	}
	next := batchBytes(spec, pending) + recordBytes(spec, item) + tokenReserve
	return next > MaxSubmitBytes
}

const tokenReserve = 256

func recordBytes(spec Spec, item accepted) int {
	return len(item.raw) + len(spec.TenantID) + len(spec.CollectionID) + len(item.id)
}

func batchBytes(spec Spec, items []accepted) int {
	n := 0
	for _, item := range items {
		n += recordBytes(spec, item)
	}
	return n
}

func flush(ctx context.Context, spec Spec, records Records, tokens Tokens, items []accepted, result *Result, delta *listingDelta) error {
	if len(items) == 0 {
		return nil
	}
	prepared := make([]RecordWrite, len(items))
	for i, item := range items {
		write, err := prepare(ctx, spec, records, tokens, item)
		if err != nil {
			return err
		}
		prepared[i] = write
	}
	for _, batch := range splitBatch(prepared) {
		if err := records.Submit(ctx, batch); err != nil {
			return err
		}
		for _, item := range batch {
			if item.Deleted {
				result.Deleted++
				delta.Deleted++
			} else {
				result.Written++
				delta.Written++
			}
		}
	}
	return nil
}

func prepare(ctx context.Context, spec Spec, records Records, tokens Tokens, item accepted) (RecordWrite, error) {
	sum := sha256.Sum256(item.raw)
	key := TokenKey{
		Integration: spec.IntegrationID, Tenant: spec.TenantID, Collection: spec.CollectionID,
		Partition: item.partition, RecordID: item.id, Digest: hex.EncodeToString(sum[:]), Deleted: item.deleted,
	}
	recordKey := jsonprofile.RecordKey{
		Collection: jsonprofile.Collection{TenantID: spec.TenantID, CollectionID: spec.CollectionID},
		RecordID:   item.id,
	}
	op, ok, err := tokens.Get(ctx, key)
	if err != nil {
		return RecordWrite{}, err
	}
	if !ok {
		op, err = records.Issue(ctx, recordKey)
		if err != nil {
			return RecordWrite{}, err
		}
		if err = tokens.Put(ctx, key, op); err != nil {
			return RecordWrite{}, err
		}
	}
	return RecordWrite{Key: recordKey, OperationID: op, Raw: item.raw, Deleted: item.deleted}, nil
}

func splitBatch(items []RecordWrite) [][]RecordWrite {
	var out [][]RecordWrite
	var batch []RecordWrite
	size := 0
	for _, item := range items {
		weight := len(item.Raw) + len(item.Key.TenantID) + len(item.Key.CollectionID) + len(item.Key.RecordID) + len(item.OperationID)
		if len(batch) > 0 && (len(batch)+1 > MaxSubmitRecords || size+weight > MaxSubmitBytes) {
			out = append(out, batch)
			batch = nil
			size = 0
		}
		batch = append(batch, item)
		size += weight
	}
	if len(batch) > 0 {
		out = append(out, batch)
	}
	return out
}
