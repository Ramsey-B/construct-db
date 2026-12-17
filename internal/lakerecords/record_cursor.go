package lakerecords

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

const recordCursorTTL = 5 * time.Minute
const maxCursorState = 256 << 10
const recordCursorDDL = `CREATE TABLE IF NOT EXISTS lake_admission.record_cursors (
 namespace TEXT NOT NULL, id TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 until_at TIMESTAMPTZ NOT NULL, state BYTEA NOT NULL CHECK(octet_length(state)<=262144),
 PRIMARY KEY(namespace,id)
);
CREATE INDEX IF NOT EXISTS lake_record_cursor_expiry ON lake_admission.record_cursors(namespace,until_at);
CREATE INDEX IF NOT EXISTS lake_record_cursor_tenant ON lake_admission.record_cursors(namespace,tenant,until_at);`

// Only server-created state is deserialized here, never a client/model cut.
// Projected layouts are persisted explicitly because TableSnapshot hides them.
type cursorTable struct {
	Snapshot    TableSnapshot
	Projections []scalarProjection
	Artifact    *projectionArtifact `json:",omitempty"`
	RawIdentity string              `json:",omitempty"`
}
type recordCursorState struct {
	ParentID  string `json:",omitempty"` // snapshot child: shares pin, never owns its release
	Metadata  *collectionapi.SnapshotMetadata
	Version   int
	ID        string
	Key       []byte
	Scope     jsonprofile.Collection
	Query     collectionapi.Query
	Catalog   QueryCatalog
	Binding   collectionapi.Result
	Tables    map[string]cursorTable
	Artifacts map[string]string `json:",omitempty"`
	Pin       string
	Until     time.Time
}

func (s recordCursorState) token(after string) string {
	prefix := s.ID + "." + base64.RawURLEncoding.EncodeToString([]byte(after))
	m := hmac.New(sha256.New, s.Key)
	_, _ = m.Write([]byte(prefix))
	return prefix + "." + base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

func splitRecordCursor(token string) (id, after string, err error) {
	p := strings.Split(token, ".")
	if len(token) > 8192 || len(p) != 3 || len(p[0]) != 48 {
		return "", "", collectionapi.ErrInvalid
	}
	b, e := hex.DecodeString(p[0])
	if e != nil || len(b) != 24 {
		return "", "", collectionapi.ErrInvalid
	}
	b, e = base64.RawURLEncoding.Strict().DecodeString(p[1])
	if e != nil || len(b) == 0 || len(b) > 4096 {
		return "", "", collectionapi.ErrInvalid
	}
	sig, e := base64.RawURLEncoding.Strict().DecodeString(p[2])
	if e != nil || len(sig) != 32 {
		return "", "", collectionapi.ErrInvalid
	}
	return p[0], string(b), nil
}

func (s recordCursorState) cut(r *QueryReader) QueryCut {
	artifacts := make(map[string]string, len(s.Artifacts))
	for collection, location := range s.Artifacts {
		artifacts[collection] = location
	}
	c := QueryCut{reader: r, tenant: s.Scope.TenantID, tables: map[string]TableSnapshot{}, restoredCursor: true, artifactLocations: artifacts, pin: s.Pin, until: s.Until}
	for col, t := range s.Tables {
		snap := t.Snapshot
		snap.projections = queryspec.CloneProjectionLayout(t.Projections)
		snap.projectionArtifact = copyProjectionArtifact(t.Artifact)
		snap.rawIdentityVerified = r != nil && r.publishedFieldContracts && t.RawIdentity == mutationIdentityVersion
		c.tables[col] = snap
	}
	return c
}

func (a *CollectionAPI) saveRecordCursor(ctx context.Context, scope jsonprofile.Collection, q collectionapi.Query, catalog QueryCatalog, binding collectionapi.Result, cut QueryCut, metadata ...collectionapi.SnapshotMetadata) (recordCursorState, error) {
	return a.saveRecordCursorWithParent(ctx, scope, q, catalog, binding, cut, nil, metadata...)
}

func (a *CollectionAPI) saveRecordCursorWithParent(ctx context.Context, scope jsonprofile.Collection, q collectionapi.Query, catalog QueryCatalog, binding collectionapi.Result, cut QueryCut, parent *recordCursorState, metadata ...collectionapi.SnapshotMetadata) (recordCursorState, error) {
	states, err := a.saveRecordCursors(ctx, scope, q, catalog, binding, cut, parent, false, metadata...)
	if err != nil {
		return recordCursorState{}, err
	}
	return states[0], nil
}

// initialChild atomically admits a new snapshot and its first fixed-query page
// cursor. Neither row nor a longer-lived pin is committed on admission failure.
// Ordinary starts and children of already-retained snapshots still save one row.
func (a *CollectionAPI) saveRecordCursors(ctx context.Context, scope jsonprofile.Collection, q collectionapi.Query, catalog QueryCatalog, binding collectionapi.Result, cut QueryCut, parent *recordCursorState, initialChild bool, metadata ...collectionapi.SnapshotMetadata) ([]recordCursorState, error) {
	s := recordCursorState{Version: 3, Scope: scope, Query: q, Catalog: catalog, Binding: binding, Tables: map[string]cursorTable{}, Artifacts: map[string]string{}, Pin: cut.pin, Key: make([]byte, 32)}
	if len(metadata) > 0 {
		s.Metadata = &metadata[0]
	}
	slots := 1
	if initialChild {
		if parent != nil || s.Metadata == nil {
			return nil, collectionapi.ErrInvalid
		}
		slots = 2
	}
	if parent != nil {
		if parent.ParentID != "" || parent.Metadata == nil || parent.Scope != scope || parent.Pin != cut.pin {
			return nil, collectionapi.ErrInvalid
		}
		s.ParentID, s.Metadata = parent.ID, parent.Metadata
	}
	var err error
	s.ID, err = protectionToken()
	if err != nil {
		return nil, err
	}
	if _, err = rand.Read(s.Key); err != nil {
		return nil, err
	}
	for col, t := range cut.tables {
		table := cursorTable{Snapshot: t, Projections: queryspec.CloneProjectionLayout(t.projections), Artifact: copyProjectionArtifact(t.projectionArtifact)}
		if t.rawIdentityVerified {
			table.RawIdentity = mutationIdentityVersion
		}
		s.Tables[col] = table
		if location := cutArtifactLocation(cut, col); location != "" {
			s.Artifacts[col] = location
		}
	}
	tx, err := a.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Only creation is serialized; no lock spans engine/bucket/model work.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "record-cursors:"+a.admission.namespace); err != nil {
		return nil, err
	}
	var total, tenant int
	if err = tx.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE tenant=$2) FROM lake_admission.record_cursors WHERE namespace=$1`, a.admission.namespace, scope.TenantID).Scan(&total, &tenant); err != nil {
		return nil, err
	}
	if total+slots > 1024 || tenant+slots > 128 {
		return nil, collectionapi.ErrCapacity
	}
	if parent != nil {
		// Serialize child publication against parent close/cleanup without taking
		// a new pin or holding a transaction across engine work.
		var id string
		err = tx.QueryRowContext(ctx, `SELECT id FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2 AND tenant=$3 AND collection=$4 AND until_at>clock_timestamp() FOR SHARE`, a.admission.namespace, parent.ID, scope.TenantID, scope.CollectionID).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, collectionapi.ErrCursorExpired
		}
		if err != nil {
			return nil, err
		}
	}
	if err = tx.QueryRowContext(ctx, `SELECT clock_timestamp()+$1*interval '1 second'`, recordCursorTTL.Seconds()).Scan(&s.Until); err != nil {
		return nil, err
	}
	// Referenced historical schemas already have a store-clock deadline. Never
	// give the data session a longer lifetime than its metadata or renew on read.
	if s.Metadata != nil && s.Metadata.SchemaReferences {
		until := s.Metadata.Reference.ExpiresAt
		if until.IsZero() || !until.After(s.Until.Add(-recordCursorTTL)) {
			slog.WarnContext(ctx, "snapshot publication deadline rejected",
				"reason", "deadline_elapsed",
				"schema_deadline", until.UTC().Format(time.RFC3339Nano),
				"store_deadline", s.Until.UTC().Format(time.RFC3339Nano),
				"excess", until.Sub(s.Until))
			return nil, collectionapi.ErrCursorExpired
		}
		if until.After(s.Until) {
			// Keep the earlier deadline when the store clock steps backwards
			// between schema retention and session publication. Never lengthen
			// retention or publish a deadline beyond any schema's lifetime.
			slog.WarnContext(ctx, "snapshot publication deadline shortened",
				"schema_deadline", until.UTC().Format(time.RFC3339Nano),
				"effective_deadline", s.Until.UTC().Format(time.RFC3339Nano))
		} else {
			s.Until = until
		}
	}
	if parent != nil {
		s.Until = parent.Until
	}
	// A child does not own the shared pin; it must never renew or shorten it.
	if parent == nil {
		for _, col := range cutCollections(cut) {
			if _, _, err = a.admission.lockQueryScope(ctx, tx, col); err != nil {
				return nil, err
			}
			snapshot := cut.tables[col.CollectionID]
			wire, _ := json.Marshal(snapshot)
			// A cursor saved before publication can only adopt a root from this
			// physical snapshot. Bind that fact atomically with the durable cursor.
			// Unfinished, legacy and background pins retain their full protection.
			var source any
			if validSnapshot(snapshot) && snapshot.SnapshotID > 0 && s.Artifacts[col.CollectionID] == "" && snapshot.projectionArtifact == nil {
				source = snapshot.SnapshotID
			}
			res, e := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at=$5,
cursor_snapshot_id=CASE WHEN artifact_location IS NULL THEN $6::bigint END
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb AND until_at>clock_timestamp()`, a.admission.namespace, scopeKey(col), cut.pin, string(wire), s.Until, source)
			if e != nil {
				return nil, e
			}
			if n, e := res.RowsAffected(); e != nil || n != 1 {
				return nil, errors.Join(collectionapi.ErrCursorExpired, e)
			}
		}
	}
	states := []recordCursorState{s}
	if initialChild {
		child := s
		child.ID, err = protectionToken()
		if err != nil {
			return nil, err
		}
		child.Key = make([]byte, 32)
		if _, err = rand.Read(child.Key); err != nil {
			return nil, err
		}
		m := *s.Metadata
		m.Reference = *snapshotReference(s)
		child.ParentID, child.Metadata = s.ID, &m
		states = append(states, child)
	}
	for _, state := range states {
		wire, e := json.Marshal(state)
		if e != nil {
			return nil, e
		}
		if len(wire) > maxCursorState {
			return nil, collectionapi.ErrBudget
		}
		_, e = tx.ExecContext(ctx, `INSERT INTO lake_admission.record_cursors(namespace,id,tenant,collection,until_at,state) VALUES($1,$2,$3,$4,$5,$6)`, a.admission.namespace, state.ID, scope.TenantID, scope.CollectionID, state.Until, wire)
		if e != nil {
			return nil, e
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return states, nil
}

func (a *CollectionAPI) loadRecordCursor(ctx context.Context, c jsonprofile.Collection, token string) (recordCursorState, string, error) {
	var s recordCursorState
	id, after, err := splitRecordCursor(token)
	if err != nil || c.Validate() != nil {
		return s, "", collectionapi.ErrInvalid
	}
	var wire []byte
	var live bool
	err = a.admission.control.QueryRowContext(ctx, `SELECT state,until_at>clock_timestamp() FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2 AND tenant=$3 AND collection=$4`, a.admission.namespace, id, c.TenantID, c.CollectionID).Scan(&wire, &live)
	if errors.Is(err, sql.ErrNoRows) {
		return s, "", collectionapi.ErrCursorExpired
	}
	if err != nil {
		return s, "", err
	}
	if len(wire) > maxCursorState || json.Unmarshal(wire, &s) != nil || (s.Version < 1 || s.Version > 3) || s.ID != id || s.Scope != c || s.Catalog.Tenant != c.TenantID || len(s.Key) != 32 || s.Pin == "" || len(s.Tables) < 1 || len(s.Tables) > queryspec.MaxTreeCollections {
		return s, "", ErrEvidence
	}
	if !hmac.Equal([]byte(s.token(after)), []byte(token)) {
		return s, "", collectionapi.ErrInvalid
	}
	if !live || !time.Now().Before(s.Until) {
		return s, "", collectionapi.ErrCursorExpired
	}
	for col, t := range s.Tables {
		snapshot := t.Snapshot
		snapshot.projections = queryspec.CloneProjectionLayout(t.Projections)
		if !validSnapshot(snapshot) || !queryspec.ValidProjectionLayout(t.Projections) || t.Artifact != nil && (!validProjectionArtifact(*t.Artifact, snapshot) || s.Artifacts[col] != t.Artifact.Location) {
			return s, "", ErrEvidence
		}
		if location := s.Artifacts[col]; location != "" && !validProjectionArtifactLocation(location) {
			return s, "", ErrEvidence
		}
	}
	for col := range s.Artifacts {
		if _, ok := s.Tables[col]; !ok {
			return s, "", ErrEvidence
		}
	}
	if s.Version == 1 {
		if err = a.hydrateLegacyCursorArtifacts(ctx, &s); err != nil {
			return s, "", err
		}
	}
	return s, after, nil
}

func (a *CollectionAPI) hydrateLegacyCursorArtifacts(ctx context.Context, s *recordCursorState) error {
	s.Artifacts = map[string]string{}
	for col, table := range s.Tables {
		wire, _ := json.Marshal(table.Snapshot)
		var location sql.NullString
		err := a.admission.control.QueryRowContext(ctx, `SELECT artifact_location FROM lake_admission.query_pins
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb`, a.admission.namespace,
			scopeKey(jsonprofile.Collection{TenantID: s.Scope.TenantID, CollectionID: col}), s.Pin, string(wire)).Scan(&location)
		if errors.Is(err, sql.ErrNoRows) {
			return collectionapi.ErrCursorExpired
		}
		if err != nil {
			return err
		}
		if location.Valid {
			if !validProjectionArtifactLocation(location.String) {
				return ErrEvidence
			}
			s.Artifacts[col] = location.String
		}
	}
	return nil
}

func (a *CollectionAPI) cursorStillLive(ctx context.Context, s recordCursorState) error {
	var live bool
	err := a.admission.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2 AND tenant=$3 AND collection=$4 AND until_at>clock_timestamp()) AND ($5='' OR EXISTS(SELECT 1 FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$5 AND tenant=$3 AND collection=$4 AND until_at>clock_timestamp()))`, a.admission.namespace, s.ID, s.Scope.TenantID, s.Scope.CollectionID, s.ParentID).Scan(&live)
	if err != nil {
		return err
	}
	if !live || !time.Now().Before(s.Until) {
		return collectionapi.ErrCursorExpired
	}
	return nil
}

func (a *CollectionAPI) closeRecordCursor(ctx context.Context, s recordCursorState) error {
	// Mark closed before expiring pins; an in-flight page must pass the postcheck.
	_, err := a.admission.control.ExecContext(ctx, `UPDATE lake_admission.record_cursors SET until_at=LEAST(until_at,clock_timestamp()) WHERE namespace=$1 AND id=$2`, a.admission.namespace, s.ID)
	if err != nil {
		return err
	}
	if s.ParentID != "" {
		return nil
	}
	return a.reader.ReleaseCut(ctx, s.cut(a.reader))
}

// Autonomous bounded cleanup. Pin deletion retains the existing scope lock and
// active-use exclusion: a timeout is never taken as proof that a reader stopped.
func (a *CollectionAPI) pruneRecordCursors(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := a.admission.control.QueryContext(ctx, `SELECT id,state FROM lake_admission.record_cursors WHERE namespace=$1 AND until_at<=clock_timestamp() ORDER BY until_at,id LIMIT 64`, a.admission.namespace)
	if err != nil {
		return err
	}
	var states []recordCursorState
	for rows.Next() {
		var id string
		var b []byte
		if err = rows.Scan(&id, &b); err != nil {
			break
		}
		var s recordCursorState
		if json.Unmarshal(b, &s) != nil || s.ID != id || s.Version < 1 || s.Version > 3 {
			err = ErrEvidence
			break
		}
		states = append(states, s)
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return err
	}
	for _, s := range states {
		if s.ParentID != "" {
			// Shared pins belong to the parent, even after an explicit child close.
			if _, err = a.admission.control.ExecContext(ctx, `DELETE FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2 AND until_at<=clock_timestamp()`, a.admission.namespace, s.ID); err != nil {
				return err
			}
			continue
		}
		err = func() error {
			tx, e := a.admission.control.BeginTx(ctx, nil)
			if e != nil {
				return e
			}
			defer tx.Rollback()
			for _, col := range cutCollections(s.cut(a.reader)) {
				if _, _, e = a.admission.lockQueryScope(ctx, tx, col); e != nil {
					return e
				}
				if e = a.admission.pruneQueryPins(ctx, tx, scopeKey(col)); e != nil {
					return e
				}
			}
			_, e = tx.ExecContext(ctx, `DELETE FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2 AND until_at<=clock_timestamp()
 AND NOT EXISTS(SELECT 1 FROM lake_admission.query_pins WHERE namespace=$1 AND token=$3)`, a.admission.namespace, s.ID, s.Pin)
			if e != nil {
				return e
			}
			return tx.Commit()
		}()
		if err != nil {
			return err
		}
	}
	return nil
}

func (a *CollectionAPI) runRecordCursorCleanup(ctx context.Context, onError func(error)) error {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		if err := a.pruneRecordCursors(ctx); err != nil && onError != nil {
			onError(err)
		}
		if history, ok := a.repo.(schemacatalog.History); ok {
			work, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := history.PruneGenerations(work, 64)
			cancel()
			if err != nil && onError != nil {
				onError(err)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}
