package fileplane

// A bounded native partition rewrite, not physical object reclamation. Both SQL
// steps operate on a private alias; the fenced pair adoption remains atomic.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

const partitionRebuildSQL = `CREATE TABLE IF NOT EXISTS qualification.file_partition_rebuilds (
 namespace TEXT NOT NULL, operation TEXT NOT NULL, stage TEXT NOT NULL,
 clear_query TEXT, cleared TEXT, clear_hash TEXT,
 PRIMARY KEY(namespace,operation,stage),
 FOREIGN KEY(namespace,operation,stage) REFERENCES qualification.file_maintenance_candidates
);
ALTER TABLE qualification.file_partition_rebuilds ADD COLUMN IF NOT EXISTS restore_empty BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE qualification.file_partition_rebuilds ADD COLUMN IF NOT EXISTS noop BOOLEAN NOT NULL DEFAULT false;`

type PartitionInventory struct {
	Data, Deletes, Entries, Opens int
	FileBytes, MetadataBytes      int64
	DataRows                      int64
	Paths                         map[string]bool
	DataPaths, DeletePaths        map[string]bool
	// Immutable source metadata already admitted by this inventory. Private:
	// callers must still validate the location, snapshot and schema before reuse.
	metadata         table.Metadata
	metadataLocation string
}

// Only the qualified single identity-string partition spec is supported. Missing
// bounds mean "may match", never "skip". No data-file statistics are used to
// exclude deletes: that is precisely how dangling deletes evade ordinary scans.
func partitionManifestMayMatch(m iceberg.ManifestFile, tenant string) bool {
	parts := m.Partitions()
	if len(parts) != 1 {
		return true
	}
	p := parts[0]
	return (p.LowerBound == nil || bytes.Compare([]byte(tenant), *p.LowerBound) >= 0) &&
		(p.UpperBound == nil || bytes.Compare([]byte(tenant), *p.UpperBound) <= 0)
}

func (p *Plane) PartitionInventory(ctx context.Context, m MaintenancePlan, stage string) (PartitionInventory, error) {
	out := PartitionInventory{Paths: map[string]bool{}, DataPaths: map[string]bool{}, DeletePaths: map[string]bool{}}
	if _, err := m.digest(); err != nil {
		return out, err
	}
	if stage != "raw" && stage != "items" {
		return out, errors.New("partition inventory stage")
	}
	meta, _, err := p.maintenanceMetadata(ctx, m.Base[stage])
	if err != nil {
		return out, err
	}
	spec := meta.PartitionSpec()
	if meta.Version() != 2 || len(meta.PartitionSpecs()) != 1 || spec.NumFields() != 1 || meta.CurrentSnapshot() == nil {
		return out, errors.New("partition inventory spec")
	}
	f := spec.Field(0)
	if len(f.SourceIDs) != 1 {
		return out, errors.New("partition inventory source")
	}
	field, ok := meta.CurrentSchema().FindFieldByID(f.SourceIDs[0])
	allowed := (field.ID == 1 && field.Name == "tenant") || (field.Name == "slice" && (meta.CurrentSchema().Equals(sliceSchema(stage)) || isCollectionSchema(meta.CurrentSchema(), stage)))
	if !ok || !allowed || !field.Type.Equals(iceberg.PrimitiveTypes.String) || f.Transform.String() != "identity" {
		return out, errors.New("partition inventory identity string required")
	}
	fs, err := iceio.LoadFS(ctx, p.Props, m.Base[stage])
	if err != nil {
		return out, err
	}
	bounded := &maintenancePlanningIO{IO: fs}
	manifests, err := meta.CurrentSnapshot().Manifests(bounded)
	if err != nil {
		return out, err
	}
	// The manifest-list bytes are bounded before decoding. Also cap its headers.
	if len(manifests) > 4096 {
		return out, errors.New("partition manifest header budget")
	}
	seen := map[string]bool{}
	for _, mf := range manifests {
		if int(mf.PartitionSpecID()) != spec.ID() {
			return out, errors.New("unexpected manifest spec")
		}
		if !partitionManifestMayMatch(mf, m.Tenant) {
			continue
		}
		out.Paths[mf.FilePath()] = true
		for entry, err := range mf.Entries(bounded, false) {
			if err != nil {
				return out, err
			}
			out.Entries++
			if out.Entries > 4096 {
				return out, errors.New("partition manifest entry budget")
			}
			if entry.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			df := entry.DataFile()
			if df.Partition()[f.FieldID] != m.Tenant {
				continue
			}
			if seen[df.FilePath()] {
				return out, errors.New("duplicate partition file")
			}
			seen[df.FilePath()] = true
			if df.FileSizeBytes() <= 0 {
				return out, errors.New("invalid partition file size")
			}
			out.FileBytes += df.FileSizeBytes()
			switch df.ContentType() {
			case iceberg.EntryContentData:
				if df.Count() < 0 || df.Count() > (1<<63-1)-out.DataRows {
					return out, errors.New("invalid partition row count")
				}
				out.DataRows += df.Count()
				out.Data++
				out.DataPaths[df.FilePath()] = true
			case iceberg.EntryContentEqDeletes:
				out.Deletes++
				out.DeletePaths[df.FilePath()] = true
			default:
				return out, errors.New("unsupported partition delete type")
			}
			if out.Data+out.Deletes > 8 || out.FileBytes > 4<<20 {
				return out, errors.New("partition rebuild input budget")
			}
			out.Paths[df.FilePath()] = true
		}
	}
	out.Opens, out.MetadataBytes = bounded.opens, bounded.bytes
	out.metadata, out.metadataLocation = meta, m.Base[stage]
	return out, nil
}

func partitionRebuildDigest(m MaintenancePlan) (string, error) {
	d, err := m.digest()
	if err != nil {
		return "", err
	}
	h := sha256.Sum256([]byte("partition-rebuild-v1:" + d))
	return hex.EncodeToString(h[:]), nil
}

func (p *Plane) StagePartitionRebuild(ctx context.Context, q *trino.Client, m MaintenancePlan, epoch int64) error {
	return p.stagePartitionRebuild(ctx, q, m, epoch, nil)
}

// afterClear is a qualification fault/visibility hook. Failure leaves an open,
// unadoptable attempt; neither statement is blindly replayed.
func (p *Plane) stagePartitionRebuild(ctx context.Context, q *trino.Client, m MaintenancePlan, epoch int64, afterClear func() error) error {
	digest, err := partitionRebuildDigest(m)
	if err != nil {
		return err
	}
	return p.stagePartitionTransform(ctx, q, m, epoch, digest, nil, afterClear, false)
}

// projection is generated from a validated internal plan, never caller SQL.
func (p *Plane) stagePartitionTransform(ctx context.Context, q *trino.Client, m MaintenancePlan, epoch int64, digest string, projection func(string) string, afterClear func() error, allowNoop bool) error {
	return p.stagePartitionTransformResume(ctx, q, m, epoch, digest, projection, afterClear, allowNoop, nil)
}

// Resumption is restricted to the migration controller's durable, fenced job.
// Ordinary maintenance retains its original non-retrying contract.
func (p *Plane) stagePartitionTransformResume(ctx context.Context, q *trino.Client, m MaintenancePlan, epoch int64, digest string, projection func(string) string, afterClear func() error, allowNoop bool, resume *migrationRebuildRunner) error {
	var err error
	if epoch <= 0 {
		return errors.New("partition rebuild epoch")
	}
	if _, err = p.DB.ExecContext(ctx, partitionRebuildSQL); err != nil {
		return err
	}
	// Check both sides before starting any engine writes.
	noops := map[string]bool{}
	for _, stage := range []string{"raw", "items"} {
		inv, err := p.PartitionInventory(ctx, m, stage)
		if err != nil {
			return err
		}
		noops[stage] = allowNoop && inv.Data == 0
	}
	alias := "fs_" + digest[:24] + "_" + strconv.FormatInt(epoch, 10)
	if err = p.Catalog.CreateNamespace(ctx, []string{alias}, nil); err != nil && !(resume != nil && errors.Is(err, catalog.ErrNamespaceAlreadyExists)) {
		return err
	}
	for _, stage := range []string{"raw", "items"} {
		base, _, err := p.maintenanceMetadata(ctx, m.Base[stage])
		if err != nil {
			return err
		}
		cleanup := base.Properties()["write.metadata.delete-after-commit.enabled"]
		if base.Properties()["commit.manifest-merge.enabled"] != "false" || (cleanup != "" && cleanup != "false") {
			return errors.New("unsafe partition rebuild properties")
		}
		if err = p.intent(ctx, Plan{Namespace: m.Namespace, Operation: m.Operation, Base: m.Base}, stage, epoch, digest); err != nil {
			return err
		}
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		onConflict := ""
		if resume != nil {
			onConflict = " ON CONFLICT DO NOTHING"
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_maintenance_candidates(namespace,operation,stage,epoch,digest,base,alias) VALUES($1,$2,$3,$4,$5,$6,$7)`+onConflict, m.Namespace, m.Operation, stage, epoch, digest, m.Base[stage], alias)
		if err == nil {
			_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_partition_rebuilds(namespace,operation,stage) VALUES($1,$2,$3)`+onConflict, m.Namespace, m.Operation, stage)
		}
		if err == nil {
			_, err = tx.ExecContext(ctx, `INSERT INTO public.iceberg_tables(catalog_name,table_namespace,table_name,metadata_location,iceberg_type) VALUES('distributed',$1,$2,$3,'TABLE')`+onConflict, alias, stage, m.Base[stage])
		}
		if err != nil {
			tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		if resume != nil {
			var terminal bool
			if err = p.DB.QueryRowContext(ctx, `SELECT terminal FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage=$3 AND epoch=$4 AND digest=$5 AND base=$6 AND alias=$7`, m.Namespace, m.Operation, stage, epoch, digest, m.Base[stage], alias).Scan(&terminal); err != nil {
				return err
			}
			if terminal {
				continue // adoption independently revalidates hashes and lineage
			}
		}
		if noops[stage] {
			if err = p.stagePartitionNoop(ctx, m, stage, base); err != nil {
				return err
			}
			continue
		}
		spec := base.PartitionSpec()
		field, _ := base.CurrentSchema().FindFieldByID(spec.Field(0).SourceIDs[0])
		predicate := field.Name + " = '" + strings.ReplaceAll(m.Tenant, "'", "''") + "'"
		runQuery := q.QueryObserved
		if resume != nil {
			runQuery = func(ctx context.Context, statement string, observed func(string) error) (trino.Result, error) {
				return resume.query(ctx, stage, statement, observed)
			}
		}
		var cleared, hash string
		if resume != nil {
			if err = p.DB.QueryRowContext(ctx, `SELECT coalesce(cleared,''),coalesce(clear_hash,'') FROM qualification.file_partition_rebuilds WHERE namespace=$1 AND operation=$2 AND stage=$3`, m.Namespace, m.Operation, stage).Scan(&cleared, &hash); err != nil {
				return err
			}
		}
		if cleared == "" {
			clear, err := runQuery(ctx, fmt.Sprintf("DELETE FROM lake.%s.%s WHERE %s", alias, stage, predicate), func(id string) error {
				r, e := p.DB.ExecContext(ctx, `UPDATE qualification.file_partition_rebuilds SET clear_query=$4 WHERE namespace=$1 AND operation=$2 AND stage=$3 AND (clear_query IS NULL OR clear_query=$4)`, m.Namespace, m.Operation, stage, id)
				return maintenanceOneRow(r, e)
			})
			if err != nil {
				return err
			}
			if err = p.DB.QueryRowContext(ctx, `SELECT metadata_location FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name=$2`, alias, stage).Scan(&cleared); err != nil {
				return err
			}
			middle, hash, err := p.maintenanceMetadata(ctx, cleared)
			if err != nil {
				return err
			}
			if err = validateNativeStep(base, middle, m.Base[stage], cleared, clear.ID, table.OpDelete); err != nil {
				return err
			}
			r, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_partition_rebuilds SET cleared=$4,clear_hash=$5 WHERE namespace=$1 AND operation=$2 AND stage=$3 AND clear_query=$6 AND cleared IS NULL`, m.Namespace, m.Operation, stage, cleared, hash, clear.ID)
			if err = maintenanceOneRow(r, err); err != nil {
				return err
			}
			if afterClear != nil {
				if err = afterClear(); err != nil {
					return err
				}
			}
		}
		middle, hash, err := p.maintenanceMetadata(ctx, cleared)
		if err != nil {
			return err
		}
		// Read the immutable original snapshot in this alias, never its empty head
		// or the possibly advanced authoritative table. No row literals in SQL.
		columns := "*"
		if projection != nil {
			columns = projection(stage)
		}
		restore, err := runQuery(ctx, fmt.Sprintf("INSERT INTO lake.%s.%s SELECT %s FROM lake.%s.%s FOR VERSION AS OF %d WHERE %s", alias, stage, columns, alias, stage, base.CurrentSnapshot().SnapshotID, predicate), func(id string) error {
			r, e := p.DB.ExecContext(ctx, `UPDATE qualification.file_maintenance_candidates SET query_id=$4 WHERE namespace=$1 AND operation=$2 AND stage=$3 AND (query_id IS NULL OR query_id=$4)`, m.Namespace, m.Operation, stage, id)
			return maintenanceOneRow(r, e)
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
		if location == cleared {
			// Trino produces no new snapshot for INSERT ... SELECT with zero
			// rows. Require explicit terminal zero-row evidence, not absence of
			// a changed head. An unknown outcome still cannot reach this branch.
			if restore.UpdateCount == nil || *restore.UpdateCount != 0 {
				return errors.New("unproven empty partition restore")
			}
			_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_partition_rebuilds SET restore_empty=true WHERE namespace=$1 AND operation=$2 AND stage=$3`, m.Namespace, m.Operation, stage)
			if err != nil {
				return err
			}
		} else if err = validateNativeStep(middle, next, cleared, location, restore.ID, table.OpAppend); err != nil {
			return err
		}
		r, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_maintenance_candidates SET candidate=$4,content_hash=$5,snapshot=$6,terminal=true WHERE namespace=$1 AND operation=$2 AND stage=$3 AND query_id=$7 AND candidate IS NULL`, m.Namespace, m.Operation, stage, location, hash, next.CurrentSnapshot().SnapshotID, restore.ID)
		if err = maintenanceOneRow(r, err); err != nil {
			return err
		}
	}
	return nil
}

func (p *Plane) AdoptPartitionRebuild(ctx context.Context, m MaintenancePlan, epoch int64) error {
	digest, err := partitionRebuildDigest(m)
	if err != nil {
		return err
	}
	return p.adoptPartitionTransform(ctx, m, epoch, digest, nil, nil, nil, false)
}

func (p *Plane) adoptPartitionTransform(ctx context.Context, m MaintenancePlan, epoch int64, digest string, checkRoots func(*sql.Tx) error, publishExtra func(*sql.Tx) error, afterRaw func() error, allowNoop bool) error {
	var err error
	candidates := map[string]maintenanceCandidate{}
	for _, stage := range []string{"raw", "items"} {
		var c maintenanceCandidate
		var cleared, clearHash, clearQuery string
		var empty, noop bool
		err = p.DB.QueryRowContext(ctx, `SELECT c.candidate,c.content_hash,coalesce(c.query_id,''),c.snapshot,coalesce(r.cleared,''),coalesce(r.clear_hash,''),coalesce(r.clear_query,''),r.restore_empty,r.noop FROM qualification.file_maintenance_candidates c JOIN qualification.file_partition_rebuilds r USING(namespace,operation,stage) WHERE c.namespace=$1 AND c.operation=$2 AND c.stage=$3 AND c.epoch=$4 AND c.digest=$5 AND c.base=$6 AND c.terminal`, m.Namespace, m.Operation, stage, epoch, digest, m.Base[stage]).Scan(&c.Location, &c.Hash, &c.QueryID, &c.Snapshot, &cleared, &clearHash, &clearQuery, &empty, &noop)
		if err != nil {
			return err
		}
		base, _, err := p.maintenanceMetadata(ctx, m.Base[stage])
		if err != nil {
			return err
		}
		if noop {
			if !allowNoop || empty || c.QueryID != "" || cleared != "" || clearHash != "" || clearQuery != "" {
				return errors.New("invalid empty-stage proof")
			}
			if err = p.validatePartitionNoop(ctx, m, stage, base, c); err != nil {
				return err
			}
			candidates[stage] = c
			continue
		}
		middle, hash, err := p.maintenanceMetadata(ctx, cleared)
		if err != nil {
			return err
		}
		if hash != clearHash {
			return errors.New("partition clear content binding")
		}
		if err = validateNativeStep(base, middle, m.Base[stage], cleared, clearQuery, table.OpDelete); err != nil {
			return err
		}
		next, hash, err := p.maintenanceMetadata(ctx, c.Location)
		if err != nil {
			return err
		}
		if hash != c.Hash || next.CurrentSnapshot() == nil || next.CurrentSnapshot().SnapshotID != c.Snapshot {
			return errors.New("partition restore content binding")
		}
		if empty {
			if c.Location != cleared || c.Hash != clearHash || c.QueryID == "" {
				return errors.New("empty partition candidate binding")
			}
		} else if err = validateNativeStep(middle, next, cleared, c.Location, c.QueryID, table.OpAppend); err != nil {
			return err
		}
		candidates[stage] = c
	}
	return p.commitMaintenanceCandidatesExtra(ctx, m, epoch, digest, candidates, checkRoots, afterRaw, publishExtra)
}

// A physically empty stage has nothing to rewrite. Publish a new metadata
// address with EXACTLY the same canonical metadata, including snapshot IDs.
// This is an explicit no-op receipt, not a fabricated engine query or snapshot.
// The normal catalog guard still fences its old/new pointers and operation.
func (p *Plane) stagePartitionNoop(ctx context.Context, m MaintenancePlan, stage string, base table.Metadata) error {
	b, err := json.Marshal(base)
	if err != nil {
		return err
	}
	if len(b) > 1<<20 || base.CurrentSnapshot() == nil {
		return errors.New("empty-stage metadata budget/snapshot")
	}
	location, err := retentionLocation(base, m.Base[stage])
	if err != nil {
		return err
	}
	fs, err := iceio.LoadFS(ctx, p.Props, location)
	if err != nil {
		return err
	}
	writer, ok := fs.(iceio.WriteFileIO)
	if !ok {
		return errors.New("empty-stage write IO")
	}
	if err = writer.WriteFile(location, b); err != nil {
		return err
	}
	h := sha256.Sum256(b)
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := tx.ExecContext(ctx, `UPDATE qualification.file_partition_rebuilds SET noop=true WHERE namespace=$1 AND operation=$2 AND stage=$3 AND clear_query IS NULL AND NOT noop`, m.Namespace, m.Operation, stage)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	r, err = tx.ExecContext(ctx, `UPDATE qualification.file_maintenance_candidates SET candidate=$4,content_hash=$5,snapshot=$6,terminal=true WHERE namespace=$1 AND operation=$2 AND stage=$3 AND candidate IS NULL AND query_id IS NULL AND NOT terminal`, m.Namespace, m.Operation, stage, location, hex.EncodeToString(h[:]), base.CurrentSnapshot().SnapshotID)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	r, err = tx.ExecContext(ctx, `UPDATE public.iceberg_tables t SET metadata_location=$4,previous_metadata_location=$5 FROM qualification.file_maintenance_candidates c WHERE c.namespace=$1 AND c.operation=$2 AND c.stage=$3 AND t.catalog_name='distributed' AND t.table_namespace=c.alias AND t.table_name=c.stage AND t.metadata_location=$5`, m.Namespace, m.Operation, stage, location, m.Base[stage])
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Plane) validatePartitionNoop(ctx context.Context, m MaintenancePlan, stage string, base table.Metadata, c maintenanceCandidate) error {
	if c.Location == m.Base[stage] || !strings.HasPrefix(c.Location, base.Location()+"/metadata/") || base.CurrentSnapshot() == nil || c.Snapshot != base.CurrentSnapshot().SnapshotID {
		return errors.New("empty-stage identity")
	}
	b, err := json.Marshal(base)
	if err != nil {
		return err
	}
	h := sha256.Sum256(b)
	if hex.EncodeToString(h[:]) != c.Hash {
		return errors.New("empty-stage changed metadata")
	}
	_, hash, err := p.maintenanceMetadata(ctx, c.Location)
	if err != nil {
		return err
	}
	if hash != c.Hash {
		return errors.New("empty-stage content binding")
	}
	inv, err := p.PartitionInventory(ctx, m, stage)
	if err != nil {
		return err
	}
	if inv.Data != 0 {
		return errors.New("empty-stage contains physical data")
	}
	return nil
}

func (p *Plane) RecoverPartitionRebuild(ctx context.Context, m MaintenancePlan) (MaintenancePublication, error) {
	var out MaintenancePublication
	digest, err := partitionRebuildDigest(m)
	if err != nil {
		return out, err
	}
	err = p.DB.QueryRowContext(ctx, `SELECT raw_location,items_location,raw_snapshot,items_snapshot FROM qualification.file_maintenance_publications WHERE namespace=$1 AND operation=$2 AND digest=$3`, m.Namespace, m.Operation, digest).Scan(&out.RawLocation, &out.ItemsLocation, &out.RawSnapshot, &out.ItemsSnapshot)
	return out, err
}
