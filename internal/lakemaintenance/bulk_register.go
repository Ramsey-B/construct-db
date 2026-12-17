package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

const bulkOperationProperty = "jsonstorage.bulk.operation"

type BulkRegisterFile struct {
	Source    string `json:"source"`
	Digest    string `json:"digest"`
	Rows      int64  `json:"rows"`
	Bytes     int64  `json:"bytes"`
	Partition *int32 `json:"partition,omitempty"`
	ETag      string `json:"etag,omitempty"`
	VersionID string `json:"version_id,omitempty"`
}

type BulkRegisterRequest struct {
	Table            string             `json:"table"`
	Operation        string             `json:"operation"`
	Mode             string             `json:"mode,omitempty"`
	IdempotencyKey   string             `json:"idempotency_key,omitempty"`
	ExpectedUUID     string             `json:"expected_uuid"`
	ExpectedSnapshot int64              `json:"expected_snapshot"`
	Files            []BulkRegisterFile `json:"files"`
	Removed          []string           `json:"removed,omitempty"`
	Bootstrap        bool               `json:"bootstrap,omitempty"`
}

type BulkRegisterResult struct {
	Before           int64    `json:"before"`
	After            int64    `json:"after"`
	Files            int      `json:"files"`
	Rows             int64    `json:"rows"`
	Bytes            int64    `json:"bytes"`
	Uploaded         int      `json:"uploaded"`
	Reused           int      `json:"reused"`
	Paths            []string `json:"paths"`
	Replay           bool     `json:"replay"`
	CatalogRequests  int32    `json:"catalog_requests,omitempty"`
	CatalogReadBytes int64    `json:"catalog_read_bytes,omitempty"`
	RegistrationIO   IOStats  `json:"registration_io"`
	RemovedManifests int      `json:"removed_manifests,omitempty"`
	AddedManifests   int      `json:"added_manifests,omitempty"`
	VerifiedFiles    int      `json:"verified_files,omitempty"`
}

func validateBulkRegister(c Config, q BulkRegisterRequest) error {
	valid := regexp.MustCompile(`^[a-zA-Z0-9_-]{1,100}$`)
	if q.Mode == "" {
		q.Mode = "append"
	}
	key, keyErr := uuid.Parse(q.IdempotencyKey)
	if !valid.MatchString(c.Namespace) || !valid.MatchString(q.Table) || !valid.MatchString(q.Operation) ||
		(q.Mode != "append" && q.Mode != "replace_all" && q.Mode != "existing_page" && q.Mode != "replace_owned") ||
		(q.Mode == "existing_page" && (keyErr != nil || key.Version() != 7 || key.String() != q.IdempotencyKey)) ||
		len(q.ExpectedUUID) != 36 || q.ExpectedSnapshot < 0 || len(q.Files) == 0 && (q.Mode != "replace_owned" || len(q.Removed) == 0) || len(q.Files) > 4096 {
		return errors.New("invalid bulk registration request")
	}
	seen := map[string]bool{}
	paths := map[string]bool{}
	partitioned := len(q.Files) > 0 && q.Files[0].Partition != nil
	if bulkRegisterMode(q) == "replace_all" && partitioned {
		return errors.New("replace-all bulk registration must be unpartitioned")
	}
	for _, file := range q.Files {
		validSource := filepath.IsAbs(file.Source)
		if q.Mode == "existing_page" || q.Mode == "replace_owned" {
			validSource = validExistingFile(file) && !partitioned && (q.Mode == "replace_owned" || len(q.Files) <= 128)
		}
		if !validSource || len(file.Digest) != 64 || strings.Trim(file.Digest, "0123456789abcdef") != "" || file.Rows < 0 || (file.Rows == 0 && q.Mode != "replace_all" && q.Mode != "existing_page" && q.Mode != "replace_owned") || file.Bytes <= 0 || (seen[file.Digest] && q.Mode != "replace_owned") || paths[file.Source] {
			return errors.New("invalid bulk registration file")
		}
		if (file.Partition != nil) != partitioned || file.Partition != nil && *file.Partition < 0 {
			return errors.New("invalid bulk registration partition")
		}
		seen[file.Digest] = true
		paths[file.Source] = true
	}
	if q.Mode == "replace_owned" {
		if len(q.Removed) > 4096 || q.Bootstrap && len(q.Removed) != 0 {
			return errors.New("invalid owned removal set")
		}
		seen := map[string]bool{}
		for _, path := range q.Removed {
			if !validExistingFile(BulkRegisterFile{Source: path, ETag: "identity"}) || seen[path] || paths[path] {
				return errors.New("invalid owned removal path")
			}
			seen[path] = true
		}
	} else if len(q.Removed) != 0 || q.Bootstrap {
		return errors.New("ownership options require owned replacement")
	}
	return nil
}

func bulkRegisterMode(q BulkRegisterRequest) string {
	if q.Mode == "" {
		return "append"
	}
	return q.Mode
}

func bulkReplay(tbl *table.Table, operation string) (int64, bool) {
	return bulkReplaySnapshots(tbl.CurrentSnapshot(), tbl.Metadata().Snapshots(), operation)
}

func bulkReplaceReplay(tbl *table.Table, operation string) (int64, bool) {
	return bulkReplaceReplaySnapshot(tbl.CurrentSnapshot(), operation)
}

func bulkReplaceReplaySnapshot(current *table.Snapshot, operation string) (int64, bool) {
	if current == nil || current.Summary == nil || current.Summary.Properties[bulkOperationProperty] != operation {
		return 0, false
	}
	return current.SnapshotID, true
}

func bulkReplaySnapshots(current *table.Snapshot, snapshots []table.Snapshot, operation string) (int64, bool) {
	if current == nil {
		return 0, false
	}
	var operationSnapshot int64
	byID := make(map[int64]*table.Snapshot, len(snapshots))
	for i := range snapshots {
		snapshot := &snapshots[i]
		byID[snapshot.SnapshotID] = snapshot
		if snapshot.Summary != nil && snapshot.Summary.Properties[bulkOperationProperty] == operation {
			if operationSnapshot != 0 {
				// An operation identity may name exactly one immutable commit.
				return 0, false
			}
			operationSnapshot = snapshot.SnapshotID
		}
	}
	if operationSnapshot == 0 {
		return 0, false
	}
	// A successful response can be lost, its writer lease released, and a later
	// append can become current before retry. The operation is still committed
	// iff its snapshot is on the current main-line ancestry. A retained side
	// branch or broken/expired ancestry fails closed.
	return operationSnapshot, table.IsAncestorOf(current.SnapshotID, operationSnapshot, func(id int64) *table.Snapshot { return byID[id] })
}

func copyBulkObject(fs icebergio.IO, source, destination, digest string, expectedBytes int64) (bool, error) {
	if existing, err := fs.Open(destination); err == nil {
		defer existing.Close()
		h := sha256.New()
		n, readErr := io.Copy(h, existing)
		if readErr != nil || n != expectedBytes || hex.EncodeToString(h.Sum(nil)) != digest {
			return false, errors.New("existing bulk object differs from immutable source")
		}
		return false, nil
	}
	wfs, ok := fs.(icebergio.WriteFileIO)
	if !ok {
		return false, errors.New("bulk object store is read-only")
	}
	in, err := os.Open(source)
	if err != nil {
		return false, err
	}
	defer in.Close()
	out, err := wfs.Create(destination)
	if err != nil {
		return false, err
	}
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(out, h), in)
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil || n != expectedBytes || hex.EncodeToString(h.Sum(nil)) != digest {
		return false, errors.Join(errors.New("bulk object copy did not verify"), copyErr, closeErr)
	}
	return true, nil
}

// copyBulkObjects uploads independent immutable files concurrently, then leaves
// the caller to publish all of them with one catalog transaction. Four workers
// bound open files and multipart buffers while avoiding a serial object-store
// bottleneck for range-sharded projections and bulk imports.
func copyBulkObjects(ctx context.Context, fs icebergio.IO, files []BulkRegisterFile, paths []string) ([]bool, error) {
	if len(files) == 0 || len(files) != len(paths) {
		return nil, errors.New("invalid bulk object copy set")
	}
	workers := min(4, len(files))
	results := make([]bool, len(files))
	jobs := make(chan int)
	copyCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				if copyCtx.Err() != nil {
					return
				}
				uploaded, err := copyBulkObject(fs, files[index].Source, paths[index], files[index].Digest, files[index].Bytes)
				if err != nil {
					once.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				results[index] = uploaded
			}
		}()
	}
send:
	for index := range files {
		select {
		case jobs <- index:
		case <-copyCtx.Done():
			break send
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return results, nil
}

// RegisterBulkFiles uploads immutable, already schema-conforming Parquet and
// appends or replaces the complete unpartitioned file set in one Iceberg snapshot.
// It never rewrites payload rows.
// Catalog CAS is the publication authority; callers still verify the resulting
// immutable snapshot delta independently before advancing their checkpoints.
func RegisterBulkFiles(ctx context.Context, c Config, q BulkRegisterRequest) (out BulkRegisterResult, resultErr error) {
	storage, err := storageProperties(c)
	if err != nil || c.Catalog == "" || c.Warehouse == "" || validateBulkRegister(c, q) != nil {
		return out, errors.New("invalid bulk registration configuration")
	}
	partitioned := len(q.Files) != 0 && q.Files[0].Partition != nil
	transport := &catalogTransport{base: http.DefaultTransport}
	defer func() {
		out.CatalogRequests = transport.requests.Load()
		out.CatalogReadBytes = transport.readBytes.Load()
	}()
	headers := map[string]string{"X-Iceberg-Access-Delegation": ""}
	if q.IdempotencyKey != "" {
		headers["Idempotency-Key"] = q.IdempotencyKey
	}
	cat, err := rest.NewCatalog(ctx, "bulk-register", c.Catalog, rest.WithWarehouseLocation(c.Warehouse), rest.WithCustomTransport(transport), rest.WithHeaders(headers), rest.WithAdditionalProps(storage))
	if err != nil {
		return out, err
	}
	if q.IdempotencyKey != "" && !transport.idempotency.Load() {
		return out, errors.New("catalog does not advertise mutation idempotency")
	}
	ident := table.Identifier{c.Namespace, q.Table}
	loaded, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return out, err
	}
	if loaded.Metadata().Version() != 2 || loaded.Metadata().TableUUID().String() != q.ExpectedUUID {
		return out, ErrConflict
	}
	// Lakekeeper advertises remote signing, which iceberg-go does not support.
	// Rebind the already validated metadata to the same explicit static FileIO
	// used by the qualified maintenance path; catalog CAS still owns commit.
	var registration *budget
	if bulkRegisterMode(q) == "existing_page" || bulkRegisterMode(q) == "replace_owned" {
		registration = &budget{limits: DefaultBudgets(), payloads: map[string]bool{}}
		for _, f := range q.Files {
			registration.payloads[f.Source] = true
		}
		if s := loaded.CurrentSnapshot(); s != nil {
			registration.manifestList = s.ManifestList
		}
		defer func() { out.RegistrationIO = registration.snapshot() }()
	}
	tbl := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), func(ctx context.Context) (icebergio.IO, error) {
		fs, e := icebergio.LoadFS(ctx, storage, loaded.MetadataLocation())
		if e != nil || registration == nil {
			return fs, e
		}
		return boundedIO{IO: fs, ctx: ctx, b: registration}, nil
	}, cat)
	if current := tbl.CurrentSnapshot(); current != nil {
		out.Before = current.SnapshotID
	}
	mode := bulkRegisterMode(q)
	if mode == "replace_owned" {
		return registerOwnedFiles(ctx, c, tbl, storage, q, registration)
	}
	if mode == "existing_page" {
		return registerExistingPage(ctx, c, tbl, storage, q, registration)
	}
	replaySnapshot, replay := bulkReplay(tbl, q.Operation)
	if mode == "replace_all" {
		replaySnapshot, replay = bulkReplaceReplay(tbl, q.Operation)
	}
	if replaySnapshot != 0 {
		if !replay {
			return out, ErrConflict
		}
		out.After, out.Replay = replaySnapshot, true
		return out, nil
	}
	if out.Before != q.ExpectedSnapshot {
		return out, ErrConflict
	}
	fs, err := icebergio.LoadFS(ctx, storage, tbl.MetadataLocation())
	if err != nil {
		return out, err
	}
	root := strings.TrimRight(tbl.Location(), "/") + "/data/bulk/" + q.Operation
	out.Paths = make([]string, len(q.Files))
	for index, file := range q.Files {
		out.Paths[index] = root + "/" + file.Digest + ".parquet"
	}
	uploaded, err := copyBulkObjects(ctx, fs, q.Files, out.Paths)
	if err != nil {
		return out, err
	}
	for index, file := range q.Files {
		if uploaded[index] {
			out.Uploaded++
		} else {
			out.Reused++
		}
		out.Files++
		out.Rows += file.Rows
		out.Bytes += file.Bytes
	}
	tx := tbl.NewTransaction()
	if partitioned {
		spec := tbl.Metadata().PartitionSpec()
		if spec.NumFields() != 1 {
			return out, errors.New("partitioned bulk registration requires one current partition field")
		}
		field := spec.Field(0)
		transform, ok := field.Transform.(iceberg.BucketTransform)
		if !ok {
			return out, errors.New("partitioned bulk registration requires a bucket transform")
		}
		dataFiles := make([]iceberg.DataFile, len(q.Files))
		for i, file := range q.Files {
			if file.Partition == nil || int(*file.Partition) >= transform.NumBuckets {
				return out, errors.New("bulk registration partition exceeds table spec")
			}
			dataFile, buildErr := partitionedBulkDataFile(ctx, tbl.Schema(), spec, tbl.Properties(), file, out.Paths[i])
			if buildErr != nil {
				return out, buildErr
			}
			dataFiles[i] = dataFile
		}
		err = tx.AddDataFiles(ctx, dataFiles, iceberg.Properties{bulkOperationProperty: q.Operation}, table.WithoutDuplicateCheck())
	} else if mode == "append" {
		err = tx.AddFiles(ctx, out.Paths, iceberg.Properties{bulkOperationProperty: q.Operation}, false, table.WithAddFilesConcurrency(4))
	} else {
		var previous []string
		if out.Before != 0 {
			tasks, planErr := tbl.Scan(table.WithSnapshotID(out.Before), table.WitMaxConcurrency(4)).PlanFiles(ctx)
			if planErr != nil {
				return out, planErr
			}
			seen := make(map[string]bool, len(tasks))
			for _, task := range tasks {
				if len(task.DeleteFiles) != 0 || seen[task.File.FilePath()] {
					return out, errors.New("replace-all projection table has delete or duplicate files")
				}
				seen[task.File.FilePath()] = true
				previous = append(previous, task.File.FilePath())
			}
		}
		if len(previous) == 0 {
			err = tx.AddFiles(ctx, out.Paths, iceberg.Properties{bulkOperationProperty: q.Operation}, false, table.WithAddFilesConcurrency(4))
		} else {
			err = tx.ReplaceDataFiles(ctx, previous, out.Paths, iceberg.Properties{bulkOperationProperty: q.Operation})
		}
	}
	if err != nil {
		return out, err
	}
	committed, err := tx.Commit(ctx)
	if err != nil {
		return out, fmt.Errorf("%w: %v", ErrUnknown, err)
	}
	if committed.CurrentSnapshot() == nil {
		return out, ErrUnknown
	}
	out.After = committed.CurrentSnapshot().SnapshotID
	return out, nil
}
