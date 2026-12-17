package fileplane

// Opt-in qualification lifecycle. Expires logical snapshots and retires terminal
// catalog aliases. NEVER deletes an object; physical reachability GC is separate.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strconv"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

const lifecycleSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_lifecycle_domains (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_domains, generation BIGINT NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS qualification.file_reader_pins (
 namespace TEXT NOT NULL REFERENCES qualification.file_lifecycle_domains, reader TEXT NOT NULL,
 raw_snapshot BIGINT NOT NULL, items_snapshot BIGINT NOT NULL, PRIMARY KEY(namespace,reader)
);
ALTER TABLE qualification.file_reader_pins ADD COLUMN IF NOT EXISTS route_version BIGINT;
ALTER TABLE qualification.file_reader_pins ADD COLUMN IF NOT EXISTS projection_coverage JSONB;
ALTER TABLE qualification.file_reader_pins ADD COLUMN IF NOT EXISTS collection_directory BYTEA;
CREATE OR REPLACE FUNCTION qualification.file_lifecycle_intent_changed() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
 UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=NEW.namespace;
 RETURN NEW;
END $$;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='qualification.file_intents'::regclass AND tgname='file_lifecycle_intents') THEN
 CREATE TRIGGER file_lifecycle_intents AFTER INSERT OR UPDATE ON qualification.file_intents
 FOR EACH ROW EXECUTE FUNCTION qualification.file_lifecycle_intent_changed();
 END IF;
END $$;`

var lifecycleAlias = regexp.MustCompile(`^fs_[0-9a-f]{24}_[0-9]+$`)
var ErrRetentionProtectionChanged = errors.New("retention protection set changed")
var lifecycleMetadataName = regexp.MustCompile(`^([0-9]+)-([0-9a-f-]{36})\.metadata\.json$`)

// Use the maintained location provider, including its numeric metadata version.
// Trino rejects arbitrary prefixes even when the JSON itself is valid Iceberg.
func retentionLocation(meta table.Metadata, base string) (string, error) {
	match := lifecycleMetadataName.FindStringSubmatch(path.Base(base))
	if len(match) != 3 {
		return "", errors.New("unsupported retention metadata filename")
	}
	if _, err := uuid.Parse(match[2]); err != nil {
		return "", err
	}
	version, err := strconv.ParseInt(match[1], 10, 32)
	if err != nil || version == 1<<31-1 {
		return "", errors.New("retention metadata version budget")
	}
	// This qualification writer emits plain JSON, not compressed metadata.
	if codec := meta.Properties().Get(table.MetadataCompressionKey, table.MetadataCompressionDefault); codec != table.MetadataCompressionCodecNone {
		return "", errors.New("unsupported retention metadata compression")
	}
	provider, err := table.LoadLocationProvider(meta.Location(), meta.Properties())
	if err != nil {
		return "", err
	}
	return provider.NewTableMetadataFileLocation(int(version) + 1)
}

func (p *Plane) EnableLifecycle(ctx context.Context, ns string) error {
	if !namespacePattern.MatchString(ns) {
		return errors.New("lifecycle namespace")
	}
	if _, err := p.DB.ExecContext(ctx, lifecycleSQL+collectionReaderSQL); err != nil {
		return err
	}
	_, err := p.DB.ExecContext(ctx, `INSERT INTO qualification.file_lifecycle_domains(namespace) VALUES($1)`, ns)
	return err
}

// Explicit release, no unsafe TTL expiration of a reader that might still run.
func (p *Plane) PinCurrent(ctx context.Context, ns, reader string) (MaintenancePublication, error) {
	out, err := p.pinCurrent(ctx, ns, reader, false)
	return out.MaintenancePublication, err
}

type RoutedPublication struct {
	MaintenancePublication
	RouteVersion int64
}

func (p *Plane) PinRoutedCurrent(ctx context.Context, ns, reader string) (RoutedPublication, error) {
	return p.pinCurrent(ctx, ns, reader, true)
}

func (p *Plane) pinCurrent(ctx context.Context, ns, reader string, requireRoute bool) (RoutedPublication, error) {
	return p.pinCurrentExtra(ctx, ns, reader, requireRoute, nil)
}

func (p *Plane) pinCurrentExtra(ctx context.Context, ns, reader string, requireRoute bool, extra func(*sql.Tx) error) (RoutedPublication, error) {
	var out RoutedPublication
	if reader == "" || len(reader) > 128 {
		return out, errors.New("reader identity")
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `SELECT raw_location,items_location,raw_snapshot,items_snapshot FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&out.RawLocation, &out.ItemsLocation, &out.RawSnapshot, &out.ItemsSnapshot)
	if err != nil {
		return out, err
	}
	var version sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT version FROM qualification.file_routing_domains WHERE namespace=$1`, ns).Scan(&version)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if requireRoute && !version.Valid {
		return out, errors.New("reader requires routed domain")
	}
	out.RouteVersion = version.Int64
	var count int
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, ns).Scan(&count)
	if err != nil {
		return out, err
	}
	if count >= 8 {
		return out, errors.New("reader pin budget")
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_reader_pins(namespace,reader,raw_snapshot,items_snapshot,route_version) VALUES($1,$2,$3,$4,$5)`, ns, reader, out.RawSnapshot, out.ItemsSnapshot, version)
	if err != nil {
		return out, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, ns)
	if err != nil {
		return out, err
	}
	if extra != nil {
		if err = extra(tx); err != nil {
			return out, err
		}
	}
	return out, tx.Commit()
}

func (p *Plane) ReleasePin(ctx context.Context, ns, reader string) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2`, ns, reader)
	if err = maintenanceOneRow(res, err); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, ns)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// Caller acknowledges the committed operation. Incomplete/unknown operations
// cannot close. Alias retirement is metadata-only, never DROP ... PURGE.
func (p *Plane) CloseLifecycleOperation(ctx context.Context, ns, op string, epoch int64) (int, error) {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var owner int64
	var active sql.NullString
	if err = tx.QueryRowContext(ctx, `SELECT epoch,active_op FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&owner, &active); err != nil {
		return 0, err
	}
	if owner != epoch || active.Valid {
		return 0, errors.New("lifecycle close ownership/active operation")
	}
	var enrolled bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_lifecycle_domains WHERE namespace=$1)`, ns).Scan(&enrolled); err != nil {
		return 0, err
	}
	if !enrolled {
		return 0, errors.New("lifecycle not enabled")
	}
	rows, err := tx.QueryContext(ctx, `SELECT i.stage,i.closed,r.metadata_location,c.alias,c.candidate,c.terminal FROM qualification.file_intents i LEFT JOIN qualification.file_receipts r USING(namespace,operation,stage) LEFT JOIN qualification.file_maintenance_candidates c USING(namespace,operation,stage) WHERE i.namespace=$1 AND i.operation=$2 ORDER BY i.stage LIMIT 3`, ns, op)
	if err != nil {
		return 0, err
	}
	type attempt struct {
		stage                     string
		closed                    bool
		receipt, alias, candidate sql.NullString
		terminal                  sql.NullBool
	}
	var attempts []attempt
	for rows.Next() {
		var a attempt
		if err = rows.Scan(&a.stage, &a.closed, &a.receipt, &a.alias, &a.candidate, &a.terminal); err != nil {
			rows.Close()
			return 0, err
		}
		attempts = append(attempts, a)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if len(attempts) != 2 || attempts[0].stage != "items" || attempts[1].stage != "raw" {
		return 0, errors.New("incomplete lifecycle operation")
	}
	retired := 0
	aliases := map[string]bool{}
	for _, a := range attempts {
		if !a.receipt.Valid {
			return 0, errors.New("unresolved operation outcome")
		}
		if a.closed {
			continue
		}
		if a.alias.Valid {
			if !a.terminal.Valid || !a.terminal.Bool || !a.candidate.Valid || !lifecycleAlias.MatchString(a.alias.String) {
				return 0, errors.New("nonterminal/invalid private writer")
			}
			res, err := tx.ExecContext(ctx, `DELETE FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name=$2 AND metadata_location=$3`, a.alias.String, a.stage, a.candidate.String)
			if err = maintenanceOneRow(res, err); err != nil {
				return 0, err
			}
			retired++
			aliases[a.alias.String] = true
		}
	}
	for alias := range aliases {
		_, err = tx.ExecContext(ctx, `DELETE FROM public.iceberg_namespace_properties WHERE catalog_name='distributed' AND namespace=$1 AND NOT EXISTS(SELECT 1 FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1)`, alias)
		if err != nil {
			return 0, err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_intents SET closed=true WHERE namespace=$1 AND operation=$2 AND NOT closed`, ns, op)
	if err != nil {
		return 0, err
	}
	return retired, tx.Commit()
}

type RetentionPreparation struct {
	Plan              MaintenancePlan
	Epoch, Generation int64
	Digest            string
	Candidates        map[string]maintenanceCandidate
	Removed, Retained map[string]int
}

// Keep current/ref snapshots, explicit reader pins, open intent bases/results,
// and a short recent tail. Limits fail closed rather than abandoning protection.
func retentionRemove(meta table.Metadata, protected map[int64]bool, keep int) ([]int64, error) {
	if keep < 1 || keep > 8 || len(meta.Snapshots()) > 64 || len(protected) > 32 {
		return nil, errors.New("retention snapshot/protection budget")
	}
	retained := map[int64]bool{}
	for id := range protected {
		if meta.SnapshotByID(id) == nil {
			return nil, errors.New("protected snapshot absent from retention base")
		}
		retained[id] = true
	}
	if current := meta.CurrentSnapshot(); current != nil {
		retained[current.SnapshotID] = true
	}
	for _, ref := range meta.Refs() {
		retained[ref.SnapshotID] = true
	}
	snaps := append([]table.Snapshot(nil), meta.Snapshots()...)
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].SequenceNumber > snaps[j].SequenceNumber })
	for i := 0; i < len(snaps) && i < keep; i++ {
		retained[snaps[i].SnapshotID] = true
	}
	var removed []int64
	for _, snap := range snaps {
		if !retained[snap.SnapshotID] {
			removed = append(removed, snap.SnapshotID)
		}
	}
	return removed, nil
}

func retentionDigest(m MaintenancePlan, keep int) (string, error) {
	if keep < 1 || keep > 8 {
		return "", errors.New("retention policy budget")
	}
	d, err := m.digest()
	if err != nil {
		return "", err
	}
	h := sha256.Sum256([]byte(fmt.Sprintf("metadata-retention-v1:%s:%d", d, keep)))
	return hex.EncodeToString(h[:]), nil
}

// Resolve an ambiguous retention commit by its immutable publication receipt,
// not by querying latest table heads or retrying expiration blindly.
func (p *Plane) RecoverRetention(ctx context.Context, m MaintenancePlan, keep int) (MaintenancePublication, error) {
	var out MaintenancePublication
	digest, err := retentionDigest(m, keep)
	if err != nil {
		return out, err
	}
	err = p.DB.QueryRowContext(ctx, `SELECT raw_location,items_location,raw_snapshot,items_snapshot FROM qualification.file_maintenance_publications WHERE namespace=$1 AND operation=$2 AND digest=$3`, m.Namespace, m.Operation, digest).Scan(&out.RawLocation, &out.ItemsLocation, &out.RawSnapshot, &out.ItemsSnapshot)
	return out, err
}

func (p *Plane) PrepareRetention(ctx context.Context, m MaintenancePlan, epoch int64, keep int) (*RetentionPreparation, error) {
	digest, err := retentionDigest(m, keep)
	if err != nil {
		return nil, err
	}
	for _, stage := range []string{"raw", "items"} {
		if err = p.intent(ctx, Plan{Namespace: m.Namespace, Operation: m.Operation, Base: m.Base}, stage, epoch, digest); err != nil {
			return nil, err
		}
	}
	prep := &RetentionPreparation{Plan: m, Epoch: epoch, Digest: digest, Candidates: map[string]maintenanceCandidate{}, Removed: map[string]int{}, Retained: map[string]int{}}
	protected := map[string]map[int64]bool{"raw": {}, "items": {}}
	locations := map[string]map[string]bool{"raw": {}, "items": {}}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var owner int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, m.Namespace).Scan(&owner); err != nil {
		return nil, err
	}
	if owner != epoch {
		return nil, errors.New("retention owner")
	}
	if err = tx.QueryRowContext(ctx, `SELECT generation FROM qualification.file_lifecycle_domains WHERE namespace=$1`, m.Namespace).Scan(&prep.Generation); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT raw_snapshot,items_snapshot FROM qualification.file_reader_pins WHERE namespace=$1 LIMIT 9`, m.Namespace)
	if err != nil {
		return nil, err
	}
	count := 0
	for rows.Next() {
		var r, i int64
		if err = rows.Scan(&r, &i); err != nil {
			rows.Close()
			return nil, err
		}
		protected["raw"][r] = true
		protected["items"][i] = true
		count++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if count > 8 {
		return nil, errors.New("reader pin budget")
	}
	rows, err = tx.QueryContext(ctx, `SELECT i.stage,i.base,r.metadata_location FROM qualification.file_intents i LEFT JOIN qualification.file_receipts r USING(namespace,operation,stage) WHERE i.namespace=$1 AND NOT i.closed AND i.operation<>$2 LIMIT 33`, m.Namespace, m.Operation)
	if err != nil {
		return nil, err
	}
	count = 0
	for rows.Next() {
		var stage, base string
		var result sql.NullString
		if err = rows.Scan(&stage, &base, &result); err != nil {
			rows.Close()
			return nil, err
		}
		locations[stage][base] = true
		if result.Valid {
			locations[stage][result.String] = true
		}
		count++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if count > 32 {
		return nil, errors.New("unresolved operation budget")
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	for _, stage := range []string{"raw", "items"} {
		for location := range locations[stage] {
			meta, _, err := p.maintenanceMetadata(ctx, location)
			if err != nil {
				return nil, err
			}
			if meta.CurrentSnapshot() != nil {
				protected[stage][meta.CurrentSnapshot().SnapshotID] = true
			}
		}
		meta, _, err := p.maintenanceMetadata(ctx, m.Base[stage])
		if err != nil {
			return nil, err
		}
		cleanup := meta.Properties()["write.metadata.delete-after-commit.enabled"]
		if meta.Properties()["write.metadata.previous-versions-max"] != "4" || (cleanup != "" && cleanup != "false") {
			return nil, errors.New("retention metadata-log policy")
		}
		remove, err := retentionRemove(meta, protected[stage], keep)
		if err != nil {
			return nil, err
		}
		// The maintained metadata update performs no physical cleanup when false.
		next, err := table.UpdateTableMetadata(meta, []table.Update{table.NewRemoveSnapshotsUpdate(remove, false)}, m.Base[stage])
		if err != nil {
			return nil, err
		}
		b, err := json.Marshal(next)
		if err != nil {
			return nil, err
		}
		if len(b) > 1<<20 {
			return nil, errors.New("retention output metadata budget")
		}
		location, err := retentionLocation(meta, m.Base[stage])
		if err != nil {
			return nil, err
		}
		fs, err := iceio.LoadFS(ctx, p.Props, location)
		if err != nil {
			return nil, err
		}
		writer, ok := fs.(iceio.WriteFileIO)
		if !ok {
			return nil, errors.New("retention write IO")
		}
		if err = writer.WriteFile(location, b); err != nil {
			return nil, err
		}
		hash := sha256.Sum256(b)
		prep.Candidates[stage] = maintenanceCandidate{Location: location, Hash: hex.EncodeToString(hash[:]), Snapshot: next.CurrentSnapshot().SnapshotID}
		prep.Removed[stage] = len(remove)
		prep.Retained[stage] = len(next.Snapshots())
	}
	return prep, nil
}

func (p *Plane) CommitRetention(ctx context.Context, r *RetentionPreparation) error {
	for _, stage := range []string{"raw", "items"} {
		c := r.Candidates[stage]
		meta, hash, err := p.maintenanceMetadata(ctx, c.Location)
		if err != nil {
			return err
		}
		if hash != c.Hash || meta.CurrentSnapshot() == nil || meta.CurrentSnapshot().SnapshotID != c.Snapshot {
			return errors.New("retention candidate content changed")
		}
	}
	return p.commitMaintenanceCandidates(ctx, r.Plan, r.Epoch, r.Digest, r.Candidates, func(tx *sql.Tx) error {
		var generation int64
		if err := tx.QueryRowContext(ctx, `SELECT generation FROM qualification.file_lifecycle_domains WHERE namespace=$1`, r.Plan.Namespace).Scan(&generation); err != nil {
			return err
		}
		if generation != r.Generation {
			return ErrRetentionProtectionChanged
		}
		return nil
	}, nil)
}
