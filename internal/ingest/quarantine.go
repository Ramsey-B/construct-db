package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	reasonTooLarge   = "record exceeds core record limit"
	reasonNotJSON    = "record is not json"
	reasonNoID       = "record has no id"
	quarantineSample = 100
	idFailureSample  = 1000
)

// Defect is one source item that was not admitted. Body is the object bytes.
// The control row stores the digest and the object key, not the body.
type Defect struct {
	Partition string
	RecordID  string
	Reason    string
	Body      []byte
}

// ObjectStore is the bucket port for a quarantined body.
type ObjectStore interface {
	Put(ctx context.Context, key string, body []byte) error
}

// Quarantine records a defect after its body is in the object store.
type Quarantine interface {
	Put(ctx context.Context, item Defect) error
}

// Quarantine binds the bucket port to this collection's control rows.
func (p *Progress) Quarantine(objects ObjectStore) Quarantine {
	return quarantineStore{progress: p, objects: objects}
}

type quarantineStore struct {
	progress *Progress
	objects  ObjectStore
}

func (s quarantineStore) Put(ctx context.Context, item Defect) error {
	if s.progress == nil || s.objects == nil {
		return errors.New("quarantine bucket is required")
	}
	if !validReason(item.Reason) || !progressID(item.Partition) {
		return errors.New("invalid quarantine record")
	}
	sum := sha256.Sum256(item.Body)
	digest := hex.EncodeToString(sum[:])
	recordKey := item.RecordID
	if recordKey == "" {
		recordKey = "digest:" + digest
	}
	if !progressID(recordKey) {
		return errors.New("invalid quarantine record")
	}
	objectKey := fmt.Sprintf("ingest/quarantine/%s/%s/%s/%s", s.progress.namespace, s.progress.spec.TenantID, s.progress.spec.CollectionID, digest)
	if err := s.objects.Put(ctx, objectKey, append([]byte(nil), item.Body...)); err != nil {
		return errors.New("quarantine object was not stored")
	}
	_, err := s.progress.db.ExecContext(ctx, `INSERT INTO lake_ingest.quarantine
(namespace, integration, tenant, collection, partition, record_key, digest, reason, size, object_key)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING`,
		s.progress.namespace, s.progress.spec.IntegrationID, s.progress.spec.TenantID, s.progress.spec.CollectionID,
		item.Partition, recordKey, digest, item.Reason, len(item.Body), objectKey)
	return err
}

func validReason(reason string) bool {
	return reason == reasonTooLarge || reason == reasonNotJSON || reason == reasonNoID
}

// tooManyDefects is the systematic-failure stop. One defect does not stop a
// short run: the 1% rule starts at 100 items and the 0.1% missing-id rule
// starts at 1,000. Before that, the item is quarantined and the run continues.
func tooManyDefects(seen, quarantined, idFailures int) bool {
	if seen >= quarantineSample && quarantined*100 > seen {
		return true
	}
	return seen >= idFailureSample && idFailures*1000 > seen
}
