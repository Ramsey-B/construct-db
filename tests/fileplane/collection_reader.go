package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
)

const collectionReaderSQL = `CREATE TABLE IF NOT EXISTS qualification.file_collection_reader_heads (
 namespace TEXT NOT NULL, reader TEXT NOT NULL, head JSONB NOT NULL,
 PRIMARY KEY(namespace,reader),
 FOREIGN KEY(namespace,reader) REFERENCES qualification.file_reader_pins ON DELETE CASCADE
);`

// Capture one logical head with the analytical snapshot pair, under the same
// publication lock. Bounded reader metadata replaces an infinite SQL revision
// history. Ordinary table pins expose payload revisions, not logical revisions.
func (p *Plane) PinCollectionRecord(ctx context.Context, ns, reader string, key jsonprofile.RecordKey) (RoutedPublication, error) {
	hash, err := recordKeyHash(key)
	if err != nil {
		return RoutedPublication{}, err
	}
	return p.pinCurrentExtra(ctx, ns, reader, true, func(tx *sql.Tx) error {
		var generation int64
		if err := tx.QueryRowContext(ctx, `SELECT a.generation FROM qualification.file_collection_authority a JOIN qualification.file_collections c USING(namespace) WHERE a.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, ns, key.TenantID, key.CollectionID).Scan(&generation); err != nil {
			return err
		}
		heads, err := loadCollectionHeads(ctx, tx, ns, []CollectionMutation{{Tenant: key.TenantID, Collection: key.CollectionID, ID: key.RecordID}})
		if err != nil {
			return err
		}
		head, ok := heads[hash]
		if !ok {
			head = CollectionHead{Key: key, Deleted: true}
		} else if head.Key != key {
			return ErrCollectionAdmission
		}
		data, err := json.Marshal(head)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_collection_reader_heads VALUES($1,$2,$3)`, ns, reader, data)
		return err
	})
}

func (p *Plane) pinnedCollectionHead(ctx context.Context, ns, reader string, key jsonprofile.RecordKey) (*CollectionHead, error) {
	var data []byte
	err := p.DB.QueryRowContext(ctx, `SELECT head FROM qualification.file_collection_reader_heads WHERE namespace=$1 AND reader=$2`, ns, reader).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	head := new(CollectionHead)
	if err = json.Unmarshal(data, head); err != nil {
		return nil, err
	}
	if head.Key != key {
		return nil, errors.New("record-bound reader key mismatch")
	}
	return head, nil
}
