package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/schemacatalog"
)

const automaticRelationshipDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.automatic_relationships (
 scope BYTEA NOT NULL, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 id TEXT NOT NULL, revision BIGINT NOT NULL CHECK(revision>0),
 state TEXT NOT NULL, input_revision TEXT NOT NULL, payload JSONB NOT NULL,
 left_collection TEXT GENERATED ALWAYS AS (payload#>>'{evidence,definition,left,collection}') STORED,
 right_collection TEXT GENERATED ALWAYS AS (payload#>>'{evidence,definition,right,collection}') STORED,
 policy_digest TEXT GENERATED ALWAYS AS (payload#>>'{evidence,inference,policy_digest}') STORED,
 inference_score DOUBLE PRECISION GENERATED ALWAYS AS (
  CASE WHEN jsonb_typeof(payload#>'{evidence,inference,score}')='number'
   THEN (payload#>>'{evidence,inference,score}')::double precision END
 ) STORED,
 relation_search_text TEXT GENERATED ALWAYS AS (lower(
  coalesce(payload#>>'{evidence,definition,left,collection}','') || ' ' ||
  coalesce(payload#>>'{evidence,definition,right,collection}','') || ' ' ||
  coalesce(payload#>>'{evidence,definition,description}','') || ' ' ||
  coalesce(payload#>>'{evidence,definition,pairs}','') || ' ' ||
  coalesce(payload#>>'{bindings}','')
 )) STORED,
	 pending_revision BIGINT,
	 pending_input_revision TEXT,
	 pending_payload JSONB,
	 pending_updated_at TIMESTAMPTZ,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(scope,id),
 CHECK(octet_length(id)<=128), CHECK(octet_length(input_revision)<=4096),
 CHECK(state IN ('candidate','system_verified','system_inferred','internal_only','clarify_when_queried')),
 CHECK(octet_length(payload::text)<=131072)
);
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='json_schema.automatic_relationships'::regclass AND conname='automatic_relationships_state_check' AND pg_get_constraintdef(oid) NOT LIKE '%system_inferred%') THEN
  ALTER TABLE json_schema.automatic_relationships DROP CONSTRAINT automatic_relationships_state_check;
  ALTER TABLE json_schema.automatic_relationships ADD CONSTRAINT automatic_relationships_state_check CHECK(state IN ('candidate','system_verified','system_inferred','internal_only','clarify_when_queried'));
 END IF;
END $$;
-- These generated projections keep endpoint navigation, policy filtering and
-- ranking out of the potentially 128-KiB JSON payload. The ALTERs upgrade
-- pre-production catalogs created before the columns were part of CREATE TABLE.
ALTER TABLE json_schema.automatic_relationships
 ADD COLUMN IF NOT EXISTS left_collection TEXT
  GENERATED ALWAYS AS (payload#>>'{evidence,definition,left,collection}') STORED,
 ADD COLUMN IF NOT EXISTS right_collection TEXT
  GENERATED ALWAYS AS (payload#>>'{evidence,definition,right,collection}') STORED,
 ADD COLUMN IF NOT EXISTS policy_digest TEXT
  GENERATED ALWAYS AS (payload#>>'{evidence,inference,policy_digest}') STORED,
 ADD COLUMN IF NOT EXISTS inference_score DOUBLE PRECISION
  GENERATED ALWAYS AS (CASE WHEN jsonb_typeof(payload#>'{evidence,inference,score}')='number'
   THEN (payload#>>'{evidence,inference,score}')::double precision END) STORED,
 ADD COLUMN IF NOT EXISTS relation_search_text TEXT
  GENERATED ALWAYS AS (lower(
   coalesce(payload#>>'{evidence,definition,left,collection}','') || ' ' ||
   coalesce(payload#>>'{evidence,definition,right,collection}','') || ' ' ||
   coalesce(payload#>>'{evidence,definition,description}','') || ' ' ||
   coalesce(payload#>>'{evidence,definition,pairs}','') || ' ' ||
   coalesce(payload#>>'{bindings}','')
	  )) STORED,
	 ADD COLUMN IF NOT EXISTS pending_revision BIGINT,
	 ADD COLUMN IF NOT EXISTS pending_input_revision TEXT,
	 ADD COLUMN IF NOT EXISTS pending_payload JSONB,
	 ADD COLUMN IF NOT EXISTS pending_updated_at TIMESTAMPTZ;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='json_schema.automatic_relationships'::regclass AND conname='automatic_relationships_pending_check') THEN
  ALTER TABLE json_schema.automatic_relationships ADD CONSTRAINT automatic_relationships_pending_check CHECK (
   (pending_revision IS NULL AND pending_input_revision IS NULL AND pending_payload IS NULL AND pending_updated_at IS NULL) OR
   (pending_revision>revision AND pending_input_revision IS NOT NULL AND pending_payload IS NOT NULL AND pending_updated_at IS NOT NULL)
  );
 END IF;
END $$;
CREATE INDEX IF NOT EXISTS automatic_relationships_left_rank_v4
 ON json_schema.automatic_relationships
 (left_collection,scope,id COLLATE "C")
 INCLUDE(namespace,tenant,state,policy_digest,inference_score)
 WHERE state IN ('system_verified','system_inferred') AND left_collection IS NOT NULL;
CREATE INDEX IF NOT EXISTS automatic_relationships_right_rank_v4
 ON json_schema.automatic_relationships
 (right_collection,scope,id COLLATE "C")
 INCLUDE(namespace,tenant,state,policy_digest,inference_score)
 WHERE state IN ('system_verified','system_inferred') AND right_collection IS NOT NULL;
`

func automaticRelationshipPayload(record schemacatalog.AutomaticRelationshipRecord) ([]byte, error) {
	record.Revision = 0
	record.UpdatedAt = record.UpdatedAt.UTC()
	raw, err := json.Marshal(record)
	if err != nil || len(raw) > 128<<10 {
		return nil, schemacatalog.ErrSearch
	}
	return raw, nil
}

func scanAutomaticRelationship(row interface {
	Scan(...any) error
}) (schemacatalog.AutomaticRelationshipRecord, error) {
	var record schemacatalog.AutomaticRelationshipRecord
	var raw []byte
	if err := row.Scan(&record.Revision, &record.State, &record.InputRevision, &raw, &record.UpdatedAt); err != nil {
		return record, err
	}
	return automaticRelationshipFromPayload(record.Revision, record.State, record.InputRevision, raw, record.UpdatedAt)
}

func automaticRelationshipFromPayload(revision int64, state, input string, raw []byte, updated time.Time) (schemacatalog.AutomaticRelationshipRecord, error) {
	var record schemacatalog.AutomaticRelationshipRecord
	if json.Unmarshal(raw, &record) != nil {
		return record, schemacatalog.ErrNotReady
	}
	record.Revision, record.State, record.InputRevision, record.UpdatedAt = revision, state, input, updated
	return record, nil
}

func (r *Repository) UpsertAutomaticCandidate(ctx context.Context, tenant string, record schemacatalog.AutomaticRelationshipRecord) (schemacatalog.AutomaticRelationshipRecord, bool, error) {
	record.Revision, record.State = 0, "candidate"
	record.Decision = schemacatalog.AutomaticRelationshipDecision{}
	record.Bindings = nil
	if record.Validate(tenant) != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, schemacatalog.ErrSearch
	}
	raw, err := automaticRelationshipPayload(record)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	defer tx.Rollback()
	scope := r.discoveryScope(tenant)
	var revision int64
	var state, input string
	var payload []byte
	var updated time.Time
	var pendingRevision sql.NullInt64
	var pendingInput sql.NullString
	var pendingPayload []byte
	var pendingUpdated sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT revision,state,input_revision,payload,updated_at,
 pending_revision,pending_input_revision,pending_payload,pending_updated_at
FROM json_schema.automatic_relationships
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4 FOR UPDATE`, scope, r.namespace, tenant, record.ID).
		Scan(&revision, &state, &input, &payload, &updated, &pendingRevision, &pendingInput, &pendingPayload, &pendingUpdated)
	if errors.Is(err, sql.ErrNoRows) {
		result, insertErr := tx.ExecContext(ctx, `INSERT INTO json_schema.automatic_relationships
(scope,namespace,tenant,id,revision,state,input_revision,payload)
VALUES($1,$2,$3,$4,1,'candidate',$5,$6)
		ON CONFLICT(scope,id) DO NOTHING`, scope, r.namespace, tenant, record.ID, record.InputRevision, raw)
		if insertErr != nil {
			return schemacatalog.AutomaticRelationshipRecord{}, false, insertErr
		}
		inserted, insertErr := result.RowsAffected()
		if insertErr != nil {
			return schemacatalog.AutomaticRelationshipRecord{}, false, insertErr
		}
		if inserted == 1 {
			row := tx.QueryRowContext(ctx, `SELECT revision,state,input_revision,payload,updated_at
FROM json_schema.automatic_relationships
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4`, scope, r.namespace, tenant, record.ID)
			out, readErr := scanAutomaticRelationship(row)
			if readErr != nil {
				return out, false, readErr
			}
			if readErr = tx.Commit(); readErr != nil {
				return schemacatalog.AutomaticRelationshipRecord{}, false, readErr
			}
			return out, true, nil
		}
		// Another nomination lane inserted the same deterministic relationship
		// after our initial miss. READ COMMITTED sees it here; lock and continue
		// through the ordinary idempotent/update path instead of surfacing a
		// primary-key race.
		err = tx.QueryRowContext(ctx, `SELECT revision,state,input_revision,payload,updated_at,
 pending_revision,pending_input_revision,pending_payload,pending_updated_at
FROM json_schema.automatic_relationships
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4 FOR UPDATE`, scope, r.namespace, tenant, record.ID).
			Scan(&revision, &state, &input, &payload, &updated, &pendingRevision, &pendingInput, &pendingPayload, &pendingUpdated)
	}
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	current, err := automaticRelationshipFromPayload(revision, state, input, payload, updated)
	if err != nil || current.Validate(tenant) != nil {
		if err == nil {
			err = schemacatalog.ErrNotReady
		}
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	if schemacatalog.ExecutableRelationState(state) {
		if input == record.InputRevision {
			if pendingRevision.Valid {
				if _, err = tx.ExecContext(ctx, `UPDATE json_schema.automatic_relationships SET
 pending_revision=NULL,pending_input_revision=NULL,pending_payload=NULL,pending_updated_at=NULL
 WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4`, scope, r.namespace, tenant, record.ID); err != nil {
					return schemacatalog.AutomaticRelationshipRecord{}, false, err
				}
			}
			if err = tx.Commit(); err != nil {
				return schemacatalog.AutomaticRelationshipRecord{}, false, err
			}
			return current, false, nil
		}
		if pendingRevision.Valid && pendingInput.Valid && pendingInput.String == record.InputRevision {
			pending, decodeErr := automaticRelationshipFromPayload(pendingRevision.Int64, "candidate", pendingInput.String, pendingPayload, pendingUpdated.Time)
			if decodeErr != nil || pending.Validate(tenant) != nil {
				return schemacatalog.AutomaticRelationshipRecord{}, false, schemacatalog.ErrNotReady
			}
			if err = tx.Commit(); err != nil {
				return schemacatalog.AutomaticRelationshipRecord{}, false, err
			}
			return pending, false, nil
		}
		next := revision + 1
		if pendingRevision.Valid && pendingRevision.Int64 >= next {
			next = pendingRevision.Int64 + 1
		}
		var at time.Time
		err = tx.QueryRowContext(ctx, `UPDATE json_schema.automatic_relationships SET
 pending_revision=$5,pending_input_revision=$6,pending_payload=$7,pending_updated_at=now()
 WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4 RETURNING pending_updated_at`,
			scope, r.namespace, tenant, record.ID, next, record.InputRevision, raw).Scan(&at)
		if err != nil {
			return schemacatalog.AutomaticRelationshipRecord{}, false, err
		}
		record.Revision, record.State, record.UpdatedAt = next, "candidate", at
		if err = tx.Commit(); err != nil {
			return schemacatalog.AutomaticRelationshipRecord{}, false, err
		}
		return record, true, nil
	}
	if input == record.InputRevision {
		if err = tx.Commit(); err != nil {
			return schemacatalog.AutomaticRelationshipRecord{}, false, err
		}
		return current, false, nil
	}
	row := tx.QueryRowContext(ctx, `UPDATE json_schema.automatic_relationships SET
 revision=revision+1,state='candidate',input_revision=$5,payload=$6,updated_at=now(),
 pending_revision=NULL,pending_input_revision=NULL,pending_payload=NULL,pending_updated_at=NULL
 WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4
 RETURNING revision,state,input_revision,payload,updated_at`, scope, r.namespace, tenant, record.ID, record.InputRevision, raw)
	out, err := scanAutomaticRelationship(row)
	if err != nil {
		return out, false, err
	}
	if err = tx.Commit(); err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	return out, true, nil
}

func (r *Repository) SaveAutomaticDecision(ctx context.Context, tenant string, expected int64, record schemacatalog.AutomaticRelationshipRecord) (schemacatalog.AutomaticRelationshipRecord, error) {
	record.Revision = expected
	if expected < 1 || record.State == "candidate" || record.Validate(tenant) != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, schemacatalog.ErrSearch
	}
	raw, err := automaticRelationshipPayload(record)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, err
	}
	row := r.db.QueryRowContext(ctx, `UPDATE json_schema.automatic_relationships
SET revision=revision+1,state=$5,payload=$6,updated_at=now(),
 pending_revision=NULL,pending_input_revision=NULL,pending_payload=NULL,pending_updated_at=NULL
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4
 AND state='candidate' AND revision=$7 AND input_revision=$8
RETURNING revision,state,input_revision,payload,updated_at`,
		r.discoveryScope(tenant), r.namespace, tenant, record.ID, record.State, raw, expected, record.InputRevision)
	out, err := scanAutomaticRelationship(row)
	if errors.Is(err, sql.ErrNoRows) {
		row = r.db.QueryRowContext(ctx, `UPDATE json_schema.automatic_relationships
SET revision=$7+1,state=$5,input_revision=$8,payload=$6,updated_at=now(),
 pending_revision=NULL,pending_input_revision=NULL,pending_payload=NULL,pending_updated_at=NULL
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4
 AND state IN ('system_verified','system_inferred')
 AND pending_revision=$7 AND pending_input_revision=$8
RETURNING revision,state,input_revision,payload,updated_at`,
			r.discoveryScope(tenant), r.namespace, tenant, record.ID, record.State, raw, expected, record.InputRevision)
		out, err = scanAutomaticRelationship(row)
		if errors.Is(err, sql.ErrNoRows) {
			return schemacatalog.AutomaticRelationshipRecord{}, schemacatalog.ErrConflict
		}
	}
	return out, err
}

// SaveAutomaticStrengthening applies a later exact confirmation/veto without
// ever publishing an intermediate candidate. The existing statistical decision
// remains reader-visible while the background job runs. A pending source refresh
// or any intervening decision makes this CAS fail closed.
func (r *Repository) SaveAutomaticStrengthening(ctx context.Context, tenant string, expected int64, expectedInput string, record schemacatalog.AutomaticRelationshipRecord) (schemacatalog.AutomaticRelationshipRecord, error) {
	record.Revision = expected
	if expected < 1 || expectedInput == "" || record.InputRevision != expectedInput || record.Evidence.Strengthening == nil ||
		(record.State != schemacatalog.AutomaticInferredState && record.State != schemacatalog.AutomaticInternal) || record.Validate(tenant) != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, schemacatalog.ErrSearch
	}
	raw, err := automaticRelationshipPayload(record)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, err
	}
	row := r.db.QueryRowContext(ctx, `UPDATE json_schema.automatic_relationships
SET revision=revision+1,state=$5,payload=$6,updated_at=now()
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4
 AND state='system_inferred' AND revision=$7 AND input_revision=$8
 AND pending_revision IS NULL
RETURNING revision,state,input_revision,payload,updated_at`,
		r.discoveryScope(tenant), r.namespace, tenant, record.ID, record.State, raw, expected, expectedInput)
	out, err := scanAutomaticRelationship(row)
	if errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.AutomaticRelationshipRecord{}, schemacatalog.ErrConflict
	}
	return out, err
}

func (r *Repository) GetAutomaticRelationships(ctx context.Context, tenant string, ids []string) ([]schemacatalog.AutomaticRelationshipRecord, error) {
	if len(ids) == 0 || len(ids) > 32 {
		return nil, schemacatalog.ErrSearch
	}
	rows, err := r.db.QueryContext(ctx, `SELECT revision,state,input_revision,payload,updated_at
FROM json_schema.automatic_relationships
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=ANY($4)
ORDER BY id COLLATE "C"`, r.discoveryScope(tenant), r.namespace, tenant, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]schemacatalog.AutomaticRelationshipRecord, 0, len(ids))
	for rows.Next() {
		record, err := scanAutomaticRelationship(rows)
		if err != nil || record.Validate(tenant) != nil {
			if err == nil {
				err = schemacatalog.ErrNotReady
			}
			return nil, err
		}
		out = append(out, record)
	}
	return out, rows.Err()
}

// GetAutomaticRelationshipCandidates returns the newest validation input while
// GetAutomaticRelationships continues to expose the last executable decision.
// A pending candidate therefore cannot create a read-side relationship outage.
func (r *Repository) GetAutomaticRelationshipCandidates(ctx context.Context, tenant string, ids []string) ([]schemacatalog.AutomaticRelationshipRecord, error) {
	if len(ids) == 0 || len(ids) > 32 {
		return nil, schemacatalog.ErrSearch
	}
	rows, err := r.db.QueryContext(ctx, `SELECT revision,state,input_revision,payload,updated_at,
 pending_revision,pending_input_revision,pending_payload,pending_updated_at
FROM json_schema.automatic_relationships
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=ANY($4)
ORDER BY id COLLATE "C"`, r.discoveryScope(tenant), r.namespace, tenant, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]schemacatalog.AutomaticRelationshipRecord, 0, len(ids))
	for rows.Next() {
		var revision int64
		var state, input string
		var payload []byte
		var updated time.Time
		var pendingRevision sql.NullInt64
		var pendingInput sql.NullString
		var pendingPayload []byte
		var pendingUpdated sql.NullTime
		if err = rows.Scan(&revision, &state, &input, &payload, &updated, &pendingRevision, &pendingInput, &pendingPayload, &pendingUpdated); err != nil {
			return nil, err
		}
		var record schemacatalog.AutomaticRelationshipRecord
		if pendingRevision.Valid {
			record, err = automaticRelationshipFromPayload(pendingRevision.Int64, "candidate", pendingInput.String, pendingPayload, pendingUpdated.Time)
		} else {
			record, err = automaticRelationshipFromPayload(revision, state, input, payload, updated)
		}
		if err != nil || record.Validate(tenant) != nil {
			return nil, schemacatalog.ErrNotReady
		}
		out = append(out, record)
	}
	return out, rows.Err()
}

// Bound both endpoint seeks before fetching payloads. A single OR lets a fresh
// namespace's poor row estimate choose a scan of all its relationships instead.
// The first N of each ordered branch contain the first N of their union.
const automaticRelationshipListSQL = `WITH neighbors AS MATERIALIZED (
 (SELECT id FROM json_schema.automatic_relationships
  WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND state IN ('system_verified','system_inferred') AND id>$4
   AND left_collection=$5
  ORDER BY id COLLATE "C" LIMIT $6)
 UNION
 (SELECT id FROM json_schema.automatic_relationships
  WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND state IN ('system_verified','system_inferred') AND id>$4
   AND right_collection=$5
  ORDER BY id COLLATE "C" LIMIT $6)
)
SELECT a.revision,a.state,a.input_revision,a.payload,a.updated_at
FROM neighbors n JOIN json_schema.automatic_relationships a ON a.id=n.id
WHERE a.scope=$1 AND a.namespace=$2 AND a.tenant=$3
ORDER BY a.id COLLATE "C" LIMIT $6`

func (r *Repository) ListAutomaticRelationships(ctx context.Context, tenant, collection, after string, limit int) (schemacatalog.AutomaticRelationshipPage, error) {
	var out schemacatalog.AutomaticRelationshipPage
	if limit < 1 || limit > 32 || collection == "" {
		return out, schemacatalog.ErrSearch
	}
	rows, err := r.db.QueryContext(ctx, automaticRelationshipListSQL, r.discoveryScope(tenant), r.namespace, tenant, after, collection, limit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		record, err := scanAutomaticRelationship(rows)
		if err != nil || record.Validate(tenant) != nil {
			if err == nil {
				err = schemacatalog.ErrNotReady
			}
			return schemacatalog.AutomaticRelationshipPage{}, err
		}
		if len(out.Relations) == limit {
			out.NextID = record.ID
			break
		}
		out.Relations = append(out.Relations, record)
	}
	return out, rows.Err()
}

func (r *Repository) FindAutomaticRelationshipHint(ctx context.Context, tenant, left, right string) (schemacatalog.AutomaticRelationshipRecord, bool, error) {
	if left == "" || right == "" || left == right {
		return schemacatalog.AutomaticRelationshipRecord{}, false, schemacatalog.ErrSearch
	}
	rows, err := r.db.QueryContext(ctx, `SELECT revision,state,input_revision,payload,updated_at
FROM json_schema.automatic_relationships
WHERE scope=$1 AND namespace=$2 AND tenant=$3
 AND state IN ('internal_only','clarify_when_queried')
 AND payload#>>'{evidence,kind}'='heuristic'
 AND ((left_collection=$4 AND right_collection=$5)
   OR (left_collection=$5 AND right_collection=$4))
ORDER BY id COLLATE "C" LIMIT 2`, r.discoveryScope(tenant), r.namespace, tenant, left, right)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	defer rows.Close()
	var found schemacatalog.AutomaticRelationshipRecord
	count := 0
	for rows.Next() {
		record, scanErr := scanAutomaticRelationship(rows)
		if scanErr != nil || record.Validate(tenant) != nil {
			if scanErr == nil {
				scanErr = schemacatalog.ErrNotReady
			}
			return schemacatalog.AutomaticRelationshipRecord{}, false, scanErr
		}
		if count == 0 {
			found = record
		}
		count++
	}
	if err = rows.Err(); err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	return found, count == 1, nil
}
