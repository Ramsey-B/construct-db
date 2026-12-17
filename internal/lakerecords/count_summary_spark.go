package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"

	"jsonstorage/internal/fieldvalue"
)

// One bounded transition per collection. A missed generation, schema expansion
// or oversized changeset always falls back to a complete protected reduction.
type countTransition struct {
	From string   `json:"from"`
	To   string   `json:"to"`
	UUID string   `json:"uuid"`
	IDs  []string `json:"ids"`
	// Every changed parent is fully replaced from this single pinned cut.
	// Prior rows may have many origins, so this is only an after-image filter.
	AfterOrigin string `json:"after_origin,omitempty"`
}

func (w *FieldValueWorker) countTransition(ctx context.Context, tx *sql.Tx, work fieldValueWork, job fieldValueJob, derived TableSnapshot) ([]byte, error) {
	if w.admission.store.projectionPreparation == nil || work.Backfill || len(job.AddedFields) > 0 || job.ExpansionDone {
		return nil, nil
	}
	var prior sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT derived_snapshot FROM lake_admission.field_value_work
WHERE namespace=$1 AND scope=$2 AND derived_table_uuid=$3 AND source_table_uuid=$4 AND digest_key_id=$5
AND extraction_version=$6 AND normalization_version=$7 AND coverage_status='complete'`,
		w.admission.namespace, work.Scope, derived.TableUUID, job.Snapshot.TableUUID, w.extractor.DigestKeyID, fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion).Scan(&prior)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil || !prior.Valid {
		return nil, err
	}
	t := countTransition{From: prior.String, To: fmtSnapshot(derived.SnapshotID), UUID: derived.TableUUID, AfterOrigin: job.source().Snapshot}
	rows, err := tx.QueryContext(ctx, `SELECT record_id FROM lake_admission.field_value_changes WHERE namespace=$1 AND scope=$2
AND (generation<=$3 OR retained_generation<=$3) ORDER BY record_hash LIMIT 129`, w.admission.namespace, work.Scope, job.Generation)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		t.IDs = append(t.IDs, id)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(t.IDs) == 0 || len(t.IDs) > 128 || t.From == t.To {
		return nil, nil
	}
	wire, err := json.Marshal(t)
	if len(wire) > 128<<10 {
		return nil, nil
	}
	return wire, err
}

// Protect the previous occurrence snapshot under the same reclamation lock as
// ordinary captures. A missing Iceberg snapshot makes the driver rebuild.
func (a *Admission) countPrevious(ctx context.Context, source fieldvalue.CountSummarySource, table string, snap TableSnapshot) (FieldValueCut, *countTransition, error) {
	var empty FieldValueCut
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return empty, nil, err
	}
	defer tx.Rollback()
	scope, err := a.lockFieldValueParent(ctx, tx, source.Coverage.Scope)
	if errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		return empty, nil, nil
	}
	if err != nil {
		return empty, nil, err
	}
	var wire []byte
	err = tx.QueryRowContext(ctx, `SELECT count_transition FROM lake_admission.field_value_work
WHERE namespace=$1 AND scope=$2 AND derived_table_name=$3 AND derived_table_uuid=$4 AND derived_snapshot=$5 FOR SHARE`,
		a.namespace, scope, table, snap.TableUUID, source.Occurrences.Snapshot).Scan(&wire)
	if errors.Is(err, sql.ErrNoRows) || err == nil && len(wire) == 0 {
		return empty, nil, nil
	}
	if err != nil {
		return empty, nil, err
	}
	var t countTransition
	if json.Unmarshal(wire, &t) != nil || t.To != source.Occurrences.Snapshot || t.UUID != snap.TableUUID || t.From == t.To || len(t.IDs) == 0 || len(t.IDs) > 128 {
		return empty, nil, nil
	}
	prior, err := strconv.ParseInt(t.From, 10, 64)
	if err != nil || prior <= 0 {
		return empty, nil, ErrEvidence
	}
	var state string
	if err = tx.QueryRowContext(ctx, `SELECT reclaim_state FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2 AND table_uuid=$3 FOR UPDATE`, a.namespace, table, snap.TableUUID).Scan(&state); err != nil {
		return empty, nil, err
	}
	if state != "idle" {
		return empty, nil, nil
	}
	token, err := protectionToken()
	if err != nil {
		return empty, nil, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_pins
(namespace,token,scope,table_name,table_uuid,snapshot,metadata_location)
SELECT $1,$2,$3,$4,$5,$6,$7 WHERE (SELECT count(*) FROM lake_admission.field_value_pins
WHERE namespace=$1 AND table_name=$4 AND scope=$3)<$8`, a.namespace, token, scope, table, snap.TableUUID, t.From, snap.MetadataLocation, MaxProtectedCuts)
	if err != nil {
		return empty, nil, err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return empty, nil, e
	}
	if err = tx.Commit(); err != nil {
		return empty, nil, err
	}
	snap.SnapshotID = prior
	return FieldValueCut{owner: a, token: token, Coverage: source.Coverage, Table: table, Snapshot: snap}, &t, nil
}

type countTask struct {
	Widths     bool                          `json:"widths,omitempty"`
	Source     fieldvalue.CountSummarySource `json:"source"`
	Table      string                        `json:"table"`
	Input      string                        `json:"input"`
	Transition *countTransition              `json:"transition,omitempty"`
}

func (p *projectionPreparation) prepareCounts(ctx context.Context, task countTask, values, fields string, limit int64) error {
	wire, err := json.Marshal(task)
	if err != nil || len(wire) > ProjectionPreparationTaskBytes || !identifier.MatchString(task.Table) || !task.Source.Valid() || !countSummaryHexDigest(task.Input) {
		return ErrEvidence
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(p.endpoint, "/prepare")+"/counts", bytes.NewReader(wire))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+p.token)
	req.Header.Set("Content-Type", "application/json")
	client := *p.http
	client.Timeout = 0 // existing count worker context owns the full turn deadline
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("Spark count preparation rejected")
	}
	if task.Widths {
		return receiveCountFiles(resp.Body, sha256.Sum256(wire), values, fields, limit, values+".widths")
	}
	return receiveCountFiles(resp.Body, sha256.Sum256(wire), values, fields, limit)
}

func receiveCountFiles(r io.Reader, binding [32]byte, values, fields string, remaining int64, extra ...string) error {
	var got [32]byte
	if _, err := io.ReadFull(r, got[:]); err != nil || got != binding {
		return ErrEvidence
	}
	for _, path := range append([]string{values, fields}, extra...) {
		var n int64
		if err := binary.Read(r, binary.BigEndian, &n); err != nil || n < 1 || n > remaining {
			return ErrEvidence
		}
		remaining -= n
		f, err := os.OpenFile(path, os.O_EXCL|os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		h := sha256.New()
		_, err = io.CopyN(io.MultiWriter(f, h), r, n)
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
		if _, err = io.ReadFull(r, got[:]); err != nil || !bytes.Equal(got[:], h.Sum(nil)) {
			return ErrEvidence
		}
	}
	if n, err := io.ReadFull(r, got[:1]); n != 0 || err != io.EOF {
		return ErrEvidence
	}
	return nil
}
