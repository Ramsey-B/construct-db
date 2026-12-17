package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

const (
	projectionPreparationBatch         = 6
	ProjectionPreparationTaskBytes     = 1 << 20
	projectionPreparationArtifactBytes = 8 << 20
	projectionPreparationHeaderBytes   = 4 << 20
)

// The Spark deployment runs this same Go artifact writer in each executor.
// Only the API publisher owns output keys and the control database transaction.
type projectionPreparationTask struct {
	Snapshot   TableSnapshot          `json:"snapshot"`
	Collection jsonprofile.Collection `json:"collection"`
	Unit       schemaFile             `json:"unit"`
	Layout     []queryspec.Projection `json:"layout"`
}

type projectionPreparationResult struct {
	Task      string                  `json:"task"`
	Rows      int64                   `json:"rows"`
	Identity  projectionIdentityRange `json:"identity"`
	Fields    projectionFieldEvidence `json:"fields"`
	Digest    string                  `json:"digest"`
	Bytes     int64                   `json:"bytes,omitempty"`
	path      string
	Oversized bool `json:"oversized,omitempty"`
}

type projectionPreparation struct {
	endpoint string
	token    string
	http     *http.Client
}

// No result frames or output reservations have been consumed at this point.
// Preserve the work prefix, but use the regular retry delay to avoid polling
// a still-running executor after the previous turn timed out.
var errPreparationUnavailable = errors.New("Spark preparation temporarily unavailable")

func (s *Store) WithSparkPreparation(endpoint, token string) (*Store, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") ||
		len(token) < 24 || len(token) > 256 || strings.ContainsAny(token, " \t\n\r") {
		return nil, ErrEvidence
	}
	next := *s
	next.projectionPreparation = &projectionPreparation{
		endpoint: strings.TrimRight(u.String(), "/") + "/prepare",
		token:    token,
		http: &http.Client{
			Timeout:       45 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	return &next, nil
}

func (p *projectionPreparation) run(ctx context.Context, tasks []json.RawMessage, dir string) ([]projectionPreparationResult, error) {
	if len(tasks) == 0 || len(tasks) > projectionPreparationBatch {
		return nil, ErrEvidence
	}
	payload := make([]string, len(tasks))
	for i, task := range tasks {
		payload[i] = string(task)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+p.token)
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests {
		return nil, errPreparationUnavailable
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("Spark preparation worker rejected batch")
	}
	results := make([]projectionPreparationResult, 0, len(tasks))
	for i, task := range tasks {
		result, err := readProjectionPreparation(resp.Body, projectionBytesDigest(task), filepath.Join(dir, fmt.Sprint(i)+".parquet"))
		if err != nil {
			return nil, errors.Join(err, ctx.Err())
		}
		results = append(results, result)
	}
	var extra [1]byte
	if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
		return nil, errors.Join(ErrEvidence, ctx.Err())
	}
	return results, nil
}

// Each result carries a four-byte metadata length, strict JSON evidence and the
// exact number of raw Parquet bytes in that evidence. Hold at most one evidence
// frame and a copy buffer while the batch is staged.
func readProjectionPreparation(input io.Reader, task, path string) (result projectionPreparationResult, err error) {
	var size uint32
	if binary.Read(input, binary.BigEndian, &size) != nil || size == 0 || size > projectionPreparationHeaderBytes {
		return result, ErrEvidence
	}
	wire := make([]byte, size)
	if _, err := io.ReadFull(input, wire); err != nil {
		return result, ErrEvidence
	}
	d := json.NewDecoder(bytes.NewReader(wire))
	d.DisallowUnknownFields()
	if d.Decode(&result) != nil || d.Decode(new(any)) != io.EOF || result.Task != task {
		return result, ErrEvidence
	}
	if result.Oversized {
		if result.Bytes != 0 || result.Digest != "" {
			return result, ErrEvidence
		}
		return result, nil
	}
	if result.Bytes <= 0 || result.Bytes > projectionPreparationArtifactBytes || len(result.Digest) != sha256.Size*2 {
		return result, ErrEvidence
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	h := sha256.New()
	if _, err = io.CopyN(io.MultiWriter(f, h), input, result.Bytes); err != nil {
		return result, errors.Join(ErrEvidence, err)
	}
	if hex.EncodeToString(h.Sum(nil)) != result.Digest {
		return result, ErrEvidence
	}
	result.path = path
	return result, nil
}

func writeProjectionPreparation(output io.Writer, result projectionPreparationResult, body io.Reader) error {
	wire, err := json.Marshal(result)
	if err != nil || len(wire) > projectionPreparationHeaderBytes {
		return errors.Join(ErrEvidence, err)
	}
	if err = binary.Write(output, binary.BigEndian, uint32(len(wire))); err != nil {
		return err
	}
	if _, err = output.Write(wire); err != nil {
		return err
	}
	if result.Oversized {
		return nil
	}
	_, err = io.CopyN(output, body, result.Bytes)
	return err
}

func projectionBytesDigest(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

// RunProjectionPreparationTask is the private stdin/stdout command hosted by a
// Spark executor. It has no control database or write credentials.
func RunProjectionPreparationTask(ctx context.Context, open OpenDB, bucket string, input io.Reader, output io.Writer) error {
	wire, err := io.ReadAll(io.LimitReader(input, ProjectionPreparationTaskBytes+1))
	if err != nil || len(wire) > ProjectionPreparationTaskBytes {
		return ErrEvidence
	}
	var task projectionPreparationTask
	d := json.NewDecoder(bytes.NewReader(wire))
	d.DisallowUnknownFields()
	if d.Decode(&task) != nil || d.Decode(new(any)) != io.EOF || task.validate(bucket) != nil {
		return ErrEvidence
	}
	db, err := open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	dir, err := os.MkdirTemp("", "constructdb-preparation-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	location := filepath.Join(dir, "output.parquet")
	result := projectionPreparationResult{Task: projectionBytesDigest(wire)}
	result.Rows, result.Fields, result.Identity, err = writeProjectionUnitFile(ctx, db, task.Collection, task.Unit, inlineUnitDeletes(task.Unit.Deletes), task.Layout, location)
	if err != nil {
		return err
	}
	file, err := os.Open(location)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() > projectionPreparationArtifactBytes {
		return writeProjectionPreparation(output, projectionPreparationResult{Task: result.Task, Oversized: true}, nil)
	}
	if info.Size() == 0 {
		return ErrEvidence
	}
	result.Bytes = info.Size()
	h := sha256.New()
	if _, err = io.CopyN(h, file, result.Bytes); err != nil {
		return err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	result.Digest = hex.EncodeToString(h.Sum(nil))
	return writeProjectionPreparation(output, result, file)
}

func (t projectionPreparationTask) validate(bucket string) error {
	location, err := url.Parse(t.Snapshot.MetadataLocation)
	u := t.Unit
	if err != nil || location.Scheme != "s3" || location.Host != bucket || location.RawQuery != "" || location.Fragment != "" ||
		!validSnapshot(t.Snapshot) || t.Collection.Validate() != nil || !queryspec.ValidProjectionLayout(t.Layout) ||
		len(t.Layout) == 0 || !u.validSchemaRange() || !retentionPayloadPath(t.Snapshot.MetadataLocation, u.Path) ||
		u.Unit.ID != u.unitID() || u.Unit.MaxRecords != u.unitEnd()-u.RangeStart {
		return ErrEvidence
	}
	version := nativeUnitSeed(t.Snapshot, u)
	for _, path := range u.Deletes {
		if !retentionPayloadPath(t.Snapshot.MetadataLocation, path) {
			return ErrEvidence
		}
		version = sourceUnitWithDelete(version, path)
	}
	if version != u.Unit.Version {
		return ErrEvidence
	}
	return nil
}

func writeProjectionUnitFile(ctx context.Context, db *sql.DB, collection jsonprofile.Collection, physical schemaFile, walk sourceUnitDeleteWalk, layout []scalarProjection, location string) (rows int64, fields projectionFieldEvidence, identity projectionIdentityRange, resultErr error) {
	err := withSourceUnit(ctx, db, &physical, walk, func(unit nativeSourceUnit) error {
		expectedRows, err := unit.projectionRows(ctx, db, &physical)
		if err != nil {
			return err
		}
		source, args, cleanup, err := projectionUnitSource(ctx, db, unit.sql, unit.args, layout)
		if err != nil {
			return err
		}
		write := writeScalarArtifact
		if queryspec.ArtifactVersionFor(layout) == queryspec.TypedArtifactVersion {
			write = writeTypedArtifact
		}
		rows, err = write(ctx, db, source, args, location, layout, projectionSourceBinding{
			Collection: collection, Rows: &expectedRows, Identity: &identity, Fields: &fields,
		})
		if cleanup != nil {
			err = errors.Join(err, cleanup())
		}
		return err
	})
	return rows, fields, identity, err
}

// An existing owner is a scheduling hint here. Only reserveProjectionFile or
// reuseProjectionPrefix can attach that owner under the query-scope lock.
func (a *Admission) projectionMissingRun(ctx context.Context, w projectionArtifactWork, root projectionArtifact, page []schemaFile) (int, error) {
	type unit struct {
		Ordinal int    `json:"ordinal"`
		ID      string `json:"id"`
		Version string `json:"version"`
		MaxRows int64  `json:"max_rows"`
	}
	units := make([]unit, len(page))
	for i, f := range page {
		units[i] = unit{i, f.Unit.ID, f.Unit.Version, f.Unit.MaxRecords}
	}
	wire, err := json.Marshal(units)
	if err != nil {
		return 0, err
	}
	var stop int
	err = a.control.QueryRowContext(ctx, `SELECT coalesce(min(u.ordinal),$9)
FROM jsonb_to_recordset($8::jsonb) AS u(ordinal INT,id TEXT,version TEXT,max_rows BIGINT)
WHERE EXISTS (
 SELECT 1 FROM lake_admission.projection_artifact_objects o WHERE
 o.namespace=$1 AND o.scope=$2 AND o.table_uuid=$3 AND o.version=$4 AND o.layout_hash=$5
 AND o.unit_id=u.id AND o.unit_version=u.version AND o.unit_validation_version=$6
 AND o.physical_layout_version=$7 AND o.row_count<=u.max_rows AND o.state IN ('current','reclaim')
)`, a.namespace, w.Scope, root.TableUUID, root.Version, root.LayoutHash,
		projectionUnitValidationVersion, projectionPhysicalLayoutVersion, string(wire), len(page)).Scan(&stop)
	return stop, err
}

func (a *Admission) buildSparkProjectionUnits(ctx context.Context, db *sql.DB, w projectionArtifactWork, root projectionArtifact, snapshot TableSnapshot, source *schemaSnapshot, page []schemaFile, ordinal int, reusable bool) (int, error) {
	if a.store.projectionPublisher == nil {
		return 0, ErrEvidence
	}
	page = page[:min(len(page), projectionPreparationBatch)]
	if reusable {
		n, err := a.projectionMissingRun(ctx, w, root, page)
		if err != nil {
			return 0, err
		}
		page = page[:n]
	}
	tasks := make([]json.RawMessage, 0, len(page))
	for _, f := range page {
		task := projectionPreparationTask{Snapshot: snapshot, Collection: w.Collection, Unit: f, Layout: snapshot.projections}
		walk := inventoryUnitDeletes(snapshot, f, func(ctx context.Context, after string, limit int) ([]nativeInventoryRow, error) {
			return source.inventoryRows(ctx, source.inventory.build, "link", after, hashString(f.Path), limit)
		})
		if err := walk(ctx, func(paths []string) error {
			if len(task.Unit.Deletes)+len(paths) > 128 {
				return errPreparationLocal
			}
			task.Unit.Deletes = append(task.Unit.Deletes, paths...)
			return nil
		}); err != nil {
			if errors.Is(err, errPreparationLocal) {
				break
			}
			return 0, err
		}
		wire, err := json.Marshal(task)
		if err != nil {
			return 0, err
		}
		if len(wire) > ProjectionPreparationTaskBytes {
			break
		}
		tasks = append(tasks, wire)
	}
	if len(tasks) == 0 {
		return 0, nil
	}
	dir, err := os.MkdirTemp("", "constructdb-spark-response-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(dir)
	results, err := a.store.projectionPreparation.run(ctx, tasks, dir)
	if err != nil {
		return 0, withBackgroundStage("projection_spark_prepare", err)
	}
	for i, result := range results {
		if result.Oversized {
			continue
		}
		if result.Rows < 0 || result.Rows > page[i].Unit.MaxRecords ||
			!result.Identity.valid(result.Rows) || result.Fields.validate(root.LayoutHash, result.Rows) != nil {
			return 0, ErrEvidence
		}
	}
	for i, result := range results {
		physical := page[i]
		if result.Oversized {
			if err := a.buildProjectionUnit(ctx, db, w, root, snapshot, source, physical, int64(ordinal+i)); err != nil {
				return 0, err
			}
			continue
		}
		file, reused, err := a.reserveProjectionFile(ctx, w, root, snapshot, physical.Unit, int64(ordinal+i))
		if err != nil {
			return 0, err
		}
		if reused {
			continue
		}
		file.RowCount = result.Rows
		if err = a.store.projectionPublisher.publish(ctx, file.Location, result.path); err != nil {
			return 0, err
		}
		if err = a.sealProjectionFile(ctx, w, root.Location, file, &result.Fields, result.Identity); err != nil {
			return 0, err
		}
	}
	return len(results), nil
}

var errPreparationLocal = errors.New("projection prefers local preparation")
