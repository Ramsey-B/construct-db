package fileplane

// Qualification-only JDBC catalog adapter. Trino writes private aliases; only
// this fenced transaction may adopt their immutable metadata into guarded tables.
// Not a security boundary against a malicious catalog/object-store administrator.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

const maintenanceSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_maintenance_candidates (
 namespace TEXT NOT NULL, operation TEXT NOT NULL, stage TEXT NOT NULL,
 epoch BIGINT NOT NULL, digest TEXT NOT NULL, base TEXT NOT NULL,
 alias TEXT NOT NULL, query_id TEXT, candidate TEXT, content_hash TEXT, snapshot BIGINT,
 PRIMARY KEY(namespace,operation,stage),
 FOREIGN KEY(namespace,operation,stage) REFERENCES qualification.file_intents
);
CREATE TABLE IF NOT EXISTS qualification.file_maintenance_publications (
 namespace TEXT NOT NULL, operation TEXT NOT NULL, digest TEXT NOT NULL,
 raw_location TEXT NOT NULL, items_location TEXT NOT NULL,
 raw_snapshot BIGINT NOT NULL, items_snapshot BIGINT NOT NULL,
 PRIMARY KEY(namespace,operation)
);
ALTER TABLE qualification.file_maintenance_candidates ADD COLUMN IF NOT EXISTS terminal BOOLEAN NOT NULL DEFAULT false;`

type maintenancePlanningIO struct {
	iceio.IO
	mu    sync.Mutex
	opens int
	bytes int64
}

func (b *maintenancePlanningIO) Open(path string) (iceio.File, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.opens >= 32 || strings.HasSuffix(path, ".parquet") {
		return nil, errors.New("maintenance planning open budget/type")
	}
	b.opens++
	f, err := b.IO.Open(path)
	if err != nil {
		return nil, err
	}
	s, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if s.Size() < 0 || s.Size() > 1<<20-b.bytes {
		f.Close()
		return nil, errors.New("maintenance planning metadata byte budget")
	}
	b.bytes += s.Size()
	return f, nil
}

func (p *Plane) maintenancePreflight(ctx context.Context, m MaintenancePlan, stage string, meta table.Metadata) error {
	spec := meta.PartitionSpec()
	if len(meta.PartitionSpecs()) != 1 || spec.NumFields() != 1 {
		return errors.New("maintenance requires one identity-tenant spec")
	}
	f := spec.Field(0)
	if len(f.SourceIDs) != 1 || f.SourceIDs[0] != 1 || f.Transform.String() != "identity" {
		return errors.New("maintenance partition contract")
	}
	fs, err := iceio.LoadFS(ctx, p.Props, m.Base[stage])
	if err != nil {
		return err
	}
	bounded := &maintenancePlanningIO{IO: fs}
	tbl := table.New([]string{m.Namespace, stage}, meta, m.Base[stage], func(context.Context) (iceio.IO, error) { return bounded, nil }, p.Catalog)
	tasks, err := tbl.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("tenant"), m.Tenant))).PlanFiles(ctx)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	var bytes int64
	for _, task := range tasks {
		if len(task.DeleteFiles) != 0 || len(task.DeletionVectorFiles) != 0 || task.File.Partition()[f.FieldID] != m.Tenant {
			return errors.New("unsupported maintenance delete/partition coverage")
		}
		for _, df := range append([]iceberg.DataFile{task.File}, task.EqualityDeleteFiles...) {
			if df.Partition()[f.FieldID] != m.Tenant || df.FileSizeBytes() <= 0 {
				return errors.New("unscoped maintenance delete")
			}
			if !seen[df.FilePath()] {
				seen[df.FilePath()] = true
				bytes += df.FileSizeBytes()
			}
		}
	}
	if len(tasks) == 0 || len(seen) > 8 || bytes > 4<<20 || bytes <= 0 {
		return errors.New("maintenance selected input budget")
	}
	return nil
}

type MaintenancePlan struct {
	Namespace, Operation, Tenant string
	Base                         map[string]string
}

func (m MaintenancePlan) digest() (string, error) {
	if !namespacePattern.MatchString(m.Namespace) || m.Operation == "" || len(m.Operation) > 128 || !utf8.ValidString(m.Operation) || m.Tenant == "" || len(m.Tenant) > 4096 || !utf8.ValidString(m.Tenant) || strings.ContainsRune(m.Tenant, 0) || len(m.Base) != 2 {
		return "", errors.New("maintenance plan binding")
	}
	for _, stage := range []string{"raw", "items"} {
		if !strings.HasPrefix(m.Base[stage], "s3://distributed-probe/warehouse/"+m.Namespace+".db/"+stage+"/metadata/") || !strings.HasSuffix(m.Base[stage], ".metadata.json") {
			return "", errors.New("maintenance base location")
		}
	}
	b, _ := json.Marshal(struct {
		Protocol string
		Plan     MaintenancePlan
	}{"native-maintenance-v1", m})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

// Read at most 1 MiB, including on recovery. Do not load an arbitrarily large
// metadata object and only check its size after parsing it.
func (p *Plane) maintenanceMetadata(ctx context.Context, location string) (table.Metadata, string, error) {
	fs, err := iceio.LoadFS(ctx, p.Props, location)
	if err != nil {
		return nil, "", err
	}
	f, err := fs.Open(location)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return nil, "", err
	}
	if len(b) > 1<<20 {
		return nil, "", errors.New("maintenance metadata byte budget")
	}
	meta, err := table.ParseMetadataBytes(b)
	if err != nil {
		return nil, "", err
	}
	h := sha256.Sum256(b)
	return meta, hex.EncodeToString(h[:]), nil
}

func validateMaintenanceCandidate(base, next table.Metadata, baseLocation, candidate, queryID string) error {
	return validateNativeStep(base, next, baseLocation, candidate, queryID, table.OpReplace)
}

func validateNativeStep(base, next table.Metadata, baseLocation, candidate, queryID string, operation table.Operation) error {
	if base.Version() != 2 || next.Version() != 2 || base.CurrentSnapshot() == nil || next.CurrentSnapshot() == nil || base.TableUUID() != next.TableUUID() || base.Location() != next.Location() || !strings.HasPrefix(candidate, base.Location()+"/metadata/") || candidate == baseLocation || queryID == "" {
		return errors.New("maintenance candidate identity")
	}
	b, n := base.CurrentSnapshot(), next.CurrentSnapshot()
	if n.ParentSnapshotID == nil || *n.ParentSnapshotID != b.SnapshotID || n.SequenceNumber != base.LastSequenceNumber()+1 || next.LastSequenceNumber() != n.SequenceNumber || n.Summary == nil || n.Summary.Operation != operation || n.Summary.Properties["trino_query_id"] != queryID {
		return errors.New("maintenance candidate lineage/query")
	}
	if len(next.Snapshots()) != len(base.Snapshots())+1 {
		return errors.New("maintenance changed retained snapshots")
	}
	retained := make(map[int64]table.Snapshot, len(next.Snapshots()))
	for _, snap := range next.Snapshots() {
		if _, exists := retained[snap.SnapshotID]; exists {
			return errors.New("duplicate candidate snapshot")
		}
		retained[snap.SnapshotID] = snap
	}
	for _, old := range base.Snapshots() {
		kept, ok := retained[old.SnapshotID]
		if !ok || !old.Equals(kept) {
			return errors.New("maintenance changed pinned snapshot")
		}
	}
	refs := maps.Collect(next.Refs())
	count := 0
	for name, ref := range base.Refs() {
		count++
		if name == table.MainBranch {
			ref.SnapshotID = n.SnapshotID
		}
		kept, ok := refs[name]
		if !ok || !ref.Equals(kept) {
			return errors.New("maintenance changed snapshot references")
		}
	}
	if count != len(refs) || next.Ref().SnapshotID != n.SnapshotID {
		return errors.New("maintenance reference set mismatch")
	}
	// Reject schema/spec/property/sort changes. Metadata/log encoding may differ
	// between Go and Java, so compare the parsed semantic definitions.
	if !slices.EqualFunc(base.Schemas(), next.Schemas(), func(a, b *iceberg.Schema) bool { return a.ID == b.ID && a.Equals(b) }) || !slices.EqualFunc(base.PartitionSpecs(), next.PartitionSpecs(), func(a, b iceberg.PartitionSpec) bool { return a.Equals(b) }) || !slices.EqualFunc(base.SortOrders(), next.SortOrders(), func(a, b table.SortOrder) bool { return a.Equals(b) }) || base.CurrentSchema().ID != next.CurrentSchema().ID || base.DefaultPartitionSpec() != next.DefaultPartitionSpec() || base.DefaultSortOrder() != next.DefaultSortOrder() || !maps.Equal(base.Properties(), next.Properties()) || base.LastColumnID() != next.LastColumnID() {
		return errors.New("maintenance changed table definition")
	}
	last := ""
	for entry := range next.PreviousFiles() {
		last = entry.MetadataFile
	}
	if last != baseLocation {
		return errors.New("maintenance original metadata base mismatch")
	}
	return nil
}

// Staging is deliberately non-retrying. An ambiguous SQL outcome is never an
// excuse to submit a second query to the same alias. Fresh attempts require a
// new operation (and owner takeover if the old writer might still be alive).
func (p *Plane) StageMaintenance(ctx context.Context, q *trino.Client, m MaintenancePlan, epoch int64) error {
	digest, err := m.digest()
	if err != nil {
		return err
	}
	if epoch <= 0 {
		return errors.New("maintenance epoch")
	}
	alias := "fs_" + digest[:24] + "_" + strconv.FormatInt(epoch, 10)
	if err = p.Catalog.CreateNamespace(ctx, []string{alias}, nil); err != nil {
		return err
	}
	for _, stage := range []string{"raw", "items"} {
		base, _, err := p.maintenanceMetadata(ctx, m.Base[stage])
		if err != nil {
			return err
		}
		deleteAfterCommit := base.Properties()["write.metadata.delete-after-commit.enabled"]
		if base.Properties()["commit.manifest-merge.enabled"] != "false" || (deleteAfterCommit != "" && deleteAfterCommit != "false") {
			return errors.New("unsafe maintenance table properties")
		}
		if err = p.maintenancePreflight(ctx, m, stage, base); err != nil {
			return err
		}
		if err = p.intent(ctx, Plan{Namespace: m.Namespace, Operation: m.Operation, Base: m.Base}, stage, epoch, digest); err != nil {
			return err
		}
		// One durable attempt and alias pointer, before submitting any SQL.
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_maintenance_candidates(namespace,operation,stage,epoch,digest,base,alias) VALUES($1,$2,$3,$4,$5,$6,$7)`, m.Namespace, m.Operation, stage, epoch, digest, m.Base[stage], alias)
		if err == nil {
			_, err = tx.ExecContext(ctx, `INSERT INTO public.iceberg_tables(catalog_name,table_namespace,table_name,metadata_location,iceberg_type) VALUES('distributed',$1,$2,$3,'TABLE')`, alias, stage, m.Base[stage])
		}
		if err != nil {
			tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		result, err := q.QueryObserved(ctx, fmt.Sprintf("ALTER TABLE lake.%s.%s EXECUTE optimize(file_size_threshold => '8MB') WHERE tenant = '%s'", alias, stage, strings.ReplaceAll(m.Tenant, "'", "''")), func(id string) error {
			res, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_maintenance_candidates SET query_id=$4 WHERE namespace=$1 AND operation=$2 AND stage=$3 AND query_id IS NULL`, m.Namespace, m.Operation, stage, id)
			return maintenanceOneRow(res, err)
		})
		if err != nil {
			return err
		}
		var location string
		if err = p.DB.QueryRowContext(ctx, `SELECT metadata_location FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name=$2`, alias, stage).Scan(&location); err != nil {
			return err
		}
		next, hash, err := p.maintenanceMetadata(ctx, location)
		if err != nil {
			return err
		}
		if err = validateMaintenanceCandidate(base, next, m.Base[stage], location, result.ID); err != nil {
			return err
		}
		res, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_maintenance_candidates SET candidate=$4,content_hash=$5,snapshot=$6,terminal=true WHERE namespace=$1 AND operation=$2 AND stage=$3 AND candidate IS NULL AND query_id=$7`, m.Namespace, m.Operation, stage, location, hash, next.CurrentSnapshot().SnapshotID, result.ID)
		if err = maintenanceOneRow(res, err); err != nil {
			return err
		}
	}
	return nil
}

func maintenanceOneRow(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("maintenance immutable attempt binding")
	}
	return nil
}

type maintenanceCandidate struct {
	Location, Hash, QueryID string
	Snapshot                int64
}
type MaintenancePublication struct {
	RawLocation, ItemsLocation string
	RawSnapshot, ItemsSnapshot int64
}

func (p *Plane) AdoptMaintenance(ctx context.Context, m MaintenancePlan, epoch int64) error {
	return p.adoptMaintenance(ctx, m, epoch, nil)
}

func (p *Plane) adoptMaintenance(ctx context.Context, m MaintenancePlan, epoch int64, afterRaw func() error) error {
	digest, err := m.digest()
	if err != nil {
		return err
	}
	candidates := map[string]maintenanceCandidate{}
	for _, stage := range []string{"raw", "items"} {
		var c maintenanceCandidate
		err = p.DB.QueryRowContext(ctx, `SELECT candidate,content_hash,query_id,snapshot FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage=$3 AND epoch=$4 AND digest=$5 AND base=$6 AND candidate IS NOT NULL`, m.Namespace, m.Operation, stage, epoch, digest, m.Base[stage]).Scan(&c.Location, &c.Hash, &c.QueryID, &c.Snapshot)
		if err != nil {
			return err
		}
		base, _, err := p.maintenanceMetadata(ctx, m.Base[stage])
		if err != nil {
			return err
		}
		next, hash, err := p.maintenanceMetadata(ctx, c.Location)
		if err != nil {
			return err
		}
		if hash != c.Hash || next.CurrentSnapshot() == nil || next.CurrentSnapshot().SnapshotID != c.Snapshot {
			return errors.New("candidate content binding")
		}
		if err = validateMaintenanceCandidate(base, next, m.Base[stage], c.Location, c.QueryID); err != nil {
			return err
		}
		candidates[stage] = c
	}
	return p.commitMaintenanceCandidates(ctx, m, epoch, digest, candidates, nil, afterRaw)
}

func (p *Plane) commitMaintenanceCandidates(ctx context.Context, m MaintenancePlan, epoch int64, digest string, candidates map[string]maintenanceCandidate, checkRoots func(*sql.Tx) error, afterRaw func() error) error {
	return p.commitMaintenanceCandidatesExtra(ctx, m, epoch, digest, candidates, checkRoots, afterRaw, nil)
}

func (p *Plane) commitMaintenanceCandidatesExtra(ctx context.Context, m MaintenancePlan, epoch int64, digest string, candidates map[string]maintenanceCandidate, checkRoots func(*sql.Tx) error, afterRaw func() error, publishExtra func(*sql.Tx) error) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Same order as writers: catalog row before domain row. Never lock a whole
	// catalog or hold this transaction during object IO / engine execution.
	for _, stage := range []string{"raw", "items"} {
		var location string
		err = tx.QueryRowContext(ctx, `SELECT metadata_location FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name=$2 FOR UPDATE`, m.Namespace, stage).Scan(&location)
		if err != nil {
			return err
		}
		if location != m.Base[stage] {
			return errors.New("maintenance stale catalog base")
		}
	}
	var owner int64
	var active sql.NullString
	var raw, items string
	err = tx.QueryRowContext(ctx, `SELECT epoch,active_op,raw_location,items_location FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, m.Namespace).Scan(&owner, &active, &raw, &items)
	if err != nil {
		return err
	}
	reservedIngest := false
	if active.Valid && active.String == m.Operation && checkRoots != nil {
		// The autonomous controller reserves this domain before remote work.
		// Its token is checked by checkRoots below in this same transaction.
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_ingest_rebuilds WHERE namespace=$1 AND plan->'plan'->>'Operation'=$2 AND (plan->>'epoch')::bigint=$3)`, m.Namespace, m.Operation, epoch).Scan(&reservedIngest); err != nil {
			return err
		}
	}
	if owner != epoch || (active.Valid && !reservedIngest) || raw != m.Base["raw"] || items != m.Base["items"] {
		return errors.New("maintenance epoch/publication fence")
	}
	if checkRoots != nil {
		if err = checkRoots(tx); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `SELECT set_config('fileplane.operation',$1,true),set_config('fileplane.epoch',$2,true),set_config('fileplane.digest',$3,true)`, m.Operation, strconv.FormatInt(epoch, 10), digest)
	if err != nil {
		return err
	}
	for _, stage := range []string{"raw", "items"} {
		res, err := tx.ExecContext(ctx, `UPDATE public.iceberg_tables SET metadata_location=$3,previous_metadata_location=$4 WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name=$2 AND metadata_location=$4`, m.Namespace, stage, candidates[stage].Location, m.Base[stage])
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return errors.New("maintenance catalog CAS")
		}
		if stage == "raw" && afterRaw != nil {
			if err = afterRaw(); err != nil {
				return err
			}
		}
	}
	r, i := candidates["raw"], candidates["items"]
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_maintenance_publications VALUES($1,$2,$3,$4,$5,$6,$7)`, m.Namespace, m.Operation, digest, r.Location, i.Location, r.Snapshot, i.Snapshot)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_domains SET active_op=NULL,published_op=$2,raw_location=$3,items_location=$4,raw_snapshot=$5,items_snapshot=$6 WHERE namespace=$1 AND epoch=$7 AND active_op=$2`, m.Namespace, m.Operation, r.Location, i.Location, r.Snapshot, i.Snapshot, epoch)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("maintenance publication CAS")
	}
	// Routing advances only after both catalog guards have checked the old
	// version, but still inside the very same publication transaction.
	if publishExtra != nil {
		if err = publishExtra(tx); err != nil {
			return err
		}
	} else {
		// Re-admit a previously over-budget profile after physical maintenance.
		if err = enqueueMaintainedProfile(ctx, tx, m); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Immutable operation-keyed receipt, not "latest" or a snapshot-history scan.
// A failed/ambiguous Commit must be reconciled here before any fresh attempt.
func (p *Plane) RecoverMaintenance(ctx context.Context, m MaintenancePlan) (MaintenancePublication, error) {
	var out MaintenancePublication
	digest, err := m.digest()
	if err != nil {
		return out, err
	}
	err = p.DB.QueryRowContext(ctx, `SELECT raw_location,items_location,raw_snapshot,items_snapshot FROM qualification.file_maintenance_publications WHERE namespace=$1 AND operation=$2 AND digest=$3`, m.Namespace, m.Operation, digest).Scan(&out.RawLocation, &out.ItemsLocation, &out.RawSnapshot, &out.ItemsSnapshot)
	return out, err
}
