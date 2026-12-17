package schemapg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const checkpointDDL = `CREATE TABLE IF NOT EXISTS json_schema.checkpoints (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, partition TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), source BYTEA NOT NULL,
 cursor TEXT NOT NULL, digest BYTEA NOT NULL, evidence BYTEA NOT NULL, done BOOLEAN NOT NULL,
 PRIMARY KEY(namespace,scope,partition),
 CHECK(length(partition)=1 AND partition ~ '^[0-9a-f]$'),
 CHECK(octet_length(evidence)<=8388608), CHECK(octet_length(digest)<=256),
 CHECK(octet_length(source)<=32768), CHECK(octet_length(cursor)<=4096)
)`

func checkpointScope(c jsonprofile.Collection) string {
	b, _ := json.Marshal(c)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func (r *Repository) LoadCheckpoint(ctx context.Context, c jsonprofile.Collection, partition string) (schemacatalog.Checkpoint, error) {
	var out schemacatalog.Checkpoint
	if c.Validate() != nil || len(partition) != 1 || !strings.Contains("0123456789abcdef", partition) {
		return out, schemacatalog.ErrNotReady
	}
	var source []byte
	err := r.db.QueryRowContext(ctx, `SELECT revision,source,cursor,digest,evidence,done FROM json_schema.checkpoints WHERE namespace=$1 AND scope=$2 AND partition=$3`, r.namespace, checkpointScope(c), partition).Scan(&out.Revision, &source, &out.Cursor, &out.Digest, &out.Evidence, &out.Done)
	if errors.Is(err, sql.ErrNoRows) {
		return out, schemacatalog.ErrNotFound
	}
	if err != nil {
		return out, err
	}
	if json.Unmarshal(source, &out.Source) != nil || out.Source.Collection != c {
		return schemacatalog.Checkpoint{}, schemacatalog.ErrNotReady
	}
	out.Partition = partition
	return out, nil
}
func (r *Repository) SaveCheckpoint(ctx context.Context, expected int64, in schemacatalog.Checkpoint) (schemacatalog.Checkpoint, error) {
	if expected < 0 || in.Source.Collection.Validate() != nil || len(in.Partition) != 1 || !strings.Contains("0123456789abcdef", in.Partition) || len(in.Cursor) > 4096 || len(in.Digest) > 256 {
		return schemacatalog.Checkpoint{}, schemacatalog.ErrNotReady
	}
	e, err := jsonprofile.DecodeEvidence(in.Evidence)
	if err != nil || !e.IsLeaf() || e.Partition() != in.Partition || e.Summary().Source != in.Source {
		return schemacatalog.Checkpoint{}, schemacatalog.ErrNotReady
	}
	source, err := json.Marshal(in.Source)
	if err != nil {
		return schemacatalog.Checkpoint{}, err
	}
	var row *sql.Row
	if expected == 0 {
		row = r.db.QueryRowContext(ctx, `INSERT INTO json_schema.checkpoints(namespace,scope,partition,revision,source,cursor,digest,evidence,done) VALUES($1,$2,$3,1,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING RETURNING revision`, r.namespace, checkpointScope(in.Source.Collection), in.Partition, source, in.Cursor, in.Digest, in.Evidence, in.Done)
	} else {
		row = r.db.QueryRowContext(ctx, `UPDATE json_schema.checkpoints SET revision=revision+1,source=$5,cursor=$6,digest=$7,evidence=$8,done=$9 WHERE namespace=$1 AND scope=$2 AND partition=$3 AND revision=$4 RETURNING revision`, r.namespace, checkpointScope(in.Source.Collection), in.Partition, expected, source, in.Cursor, in.Digest, in.Evidence, in.Done)
	}
	if err = row.Scan(&in.Revision); errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.Checkpoint{}, schemacatalog.ErrConflict
	}
	if err != nil {
		return schemacatalog.Checkpoint{}, err
	}
	return in, nil
}

var _ schemacatalog.Checkpoints = (*Repository)(nil)
