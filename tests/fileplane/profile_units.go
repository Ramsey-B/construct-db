package fileplane

// Native immutable-file units replace SQL keyset rescans. Cached evidence is
// reusable only for the identical file AND applicable equality-delete set.
// The current physical admission still bounds a slice to eight files / 4 MiB.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/array"
	parquetfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/jsonprofile"
)

const profileUnitsSQL = `CREATE TABLE IF NOT EXISTS qualification.file_profile_units (
 namespace TEXT NOT NULL REFERENCES qualification.file_collection_domains,
 slice TEXT NOT NULL, unit_key TEXT NOT NULL, evidence BYTEA NOT NULL CHECK(octet_length(evidence)<=4194304),
 PRIMARY KEY(namespace,slice,unit_key),
 FOREIGN KEY(namespace,slice) REFERENCES qualification.file_profile_jobs ON DELETE CASCADE
);`

const profileUnitDecodedBytes int64 = 16 << 20
const profileUnitPhysicalRows int64 = 65536

type profileUnitMeasurement struct {
	DataRows, DeleteRows, ObjectBytes, DecodedBytes, LiveRows int64
	CacheHits, Units, CheckpointBytes                         int
}

type profileUnitFile struct {
	Path        string
	Bytes, Rows int64
	EqualityIDs []int
}

// A compressed dictionary can expand greatly. Bound Arrow to one record before
// enforcing the JSON record limit; do not use the dependency's 131072-row default.
// Only this in-memory reader view changes; persisted table properties do not.
type profileReadMetadata struct{ table.Metadata }

func (m profileReadMetadata) Properties() iceberg.Properties {
	p := iceberg.Properties{}
	for k, v := range m.Metadata.Properties() {
		p[k] = v
	}
	p[table.ParquetBatchSizeKey] = "1"
	return p
}

func profileUnitKey(a *profileAttempt, t table.FileScanTask) string {
	describe := func(f iceberg.DataFile) profileUnitFile {
		return profileUnitFile{f.FilePath(), f.FileSizeBytes(), f.Count(), append([]int(nil), f.EqualityFieldIDs()...)}
	}
	files := []profileUnitFile{describe(t.File)}
	for _, d := range t.EqualityDeleteFiles {
		files = append(files, describe(d))
	}
	sort.Slice(files[1:], func(i, j int) bool { return files[i+1].Path < files[j+1].Path })
	b, _ := json.Marshal(files)
	return catalogHash("native-profile-unit-v1", a.Namespace, a.Tenant, a.Slice, a.Prefix, string(b))
}

// All equality-key columns in the admitted raw schema are required strings.
// A disjoint conservative interval in ANY key proves no equality match. Missing
// or malformed bounds retain the delete; mere low overlap never excludes it.
func profileDeleteMayMatch(data, del iceberg.DataFile) bool {
	for _, id := range del.EqualityFieldIDs() {
		if id != 1 && id != 2 && id != 5 && id != 7 {
			return true
		}
		for _, f := range []iceberg.DataFile{data, del} {
			if n, ok := f.ValueCounts()[id]; ok && n != f.Count() {
				return true
			}
			if n, ok := f.NullValueCounts()[id]; ok && n != 0 {
				return true
			}
		}
		dlo, a := data.LowerBoundValues()[id]
		dhi, b := data.UpperBoundValues()[id]
		xlo, c := del.LowerBoundValues()[id]
		xhi, d := del.UpperBoundValues()[id]
		if !a || !b || !c || !d || !utf8.Valid(dlo) || !utf8.Valid(dhi) || !utf8.Valid(xlo) || !utf8.Valid(xhi) || bytes.Compare(dlo, dhi) > 0 || bytes.Compare(xlo, xhi) > 0 {
			continue
		}
		if bytes.Compare(dhi, xlo) < 0 || bytes.Compare(xhi, dlo) < 0 {
			return false
		}
	}
	return true
}

func (p *Plane) profileUnitPlan(ctx context.Context, a *profileAttempt, inv PartitionInventory) (table.Metadata, []table.FileScanTask, error) {
	meta := inv.metadata
	if meta == nil || inv.metadataLocation != a.Source.RawLocation {
		var err error
		meta, _, err = p.maintenanceMetadata(ctx, a.Source.RawLocation)
		if err != nil {
			return nil, nil, err
		}
	}
	if !meta.CurrentSchema().Equals(collectionSchema("raw")) || meta.CurrentSnapshot() == nil || meta.CurrentSnapshot().SnapshotID != a.Source.RawSnapshot {
		return nil, nil, errors.New("profile unit snapshot/schema")
	}
	fs, err := iceio.LoadFS(ctx, p.Props, a.Source.RawLocation)
	if err != nil {
		return nil, nil, err
	}
	bounded := &maintenancePlanningIO{IO: fs}
	tbl := table.New([]string{a.Namespace, "raw"}, meta, a.Source.RawLocation, func(context.Context) (iceio.IO, error) { return bounded, nil }, p.Catalog)
	tasks, err := tbl.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("slice"), a.Slice)), table.WitMaxConcurrency(1)).PlanFiles(ctx)
	if err != nil {
		return nil, nil, err
	}
	seen := map[string]bool{}
	for i := range tasks {
		t := &tasks[i]
		if !inv.DataPaths[t.File.FilePath()] || seen[t.File.FilePath()] || t.File.FileFormat() != iceberg.ParquetFile || t.File.Count() < 0 || t.File.Count() > profileUnitPhysicalRows || len(t.DeleteFiles) != 0 || len(t.DeletionVectorFiles) != 0 {
			return nil, nil, errors.New("profile unit coverage")
		}
		seen[t.File.FilePath()] = true
		var applicable []iceberg.DataFile
		for _, d := range t.EqualityDeleteFiles {
			ids := append([]int(nil), d.EqualityFieldIDs()...)
			sort.Ints(ids)
			if !inv.DeletePaths[d.FilePath()] || d.FileFormat() != iceberg.ParquetFile || fmt.Sprint(ids) != "[1 2 5 7]" || d.Count() < 0 || d.Count() > profileUnitPhysicalRows {
				return nil, nil, errors.New("profile unit delete coverage")
			}
			if profileDeleteMayMatch(t.File, d) {
				applicable = append(applicable, d)
			}
		}
		t.EqualityDeleteFiles = applicable
	}
	if len(seen) != len(inv.DataPaths) {
		return nil, nil, errors.New("profile unit incomplete file coverage")
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].File.FilePath() < tasks[j].File.FilePath() })
	return meta, tasks, nil
}

// Preload only admitted compressed objects, once each. The native reader can
// seek/reopen these immutable buffers without repeated object-store scans.
type profileMemoryIO struct{ objects map[string][]byte }

func (m *profileMemoryIO) Open(name string) (iceio.File, error) {
	b, ok := m.objects[name]
	if !ok {
		return nil, errors.New("profile unadmitted object")
	}
	return &profileMemoryFile{Reader: bytes.NewReader(b), name: name}, nil
}
func (*profileMemoryIO) Remove(string) error { return errors.New("read-only profile IO") }

type profileMemoryFile struct {
	*bytes.Reader
	name string
}

func (*profileMemoryFile) Close() error { return nil }
func (f *profileMemoryFile) Stat() (fs.FileInfo, error) {
	return profileFileInfo{f.name, f.Size()}, nil
}

type profileFileInfo struct {
	name string
	size int64
}

func (f profileFileInfo) Name() string     { return f.name }
func (f profileFileInfo) Size() int64      { return f.size }
func (profileFileInfo) Mode() fs.FileMode  { return 0444 }
func (profileFileInfo) ModTime() time.Time { return time.Time{} }
func (profileFileInfo) IsDir() bool        { return false }
func (profileFileInfo) Sys() any           { return nil }

// Metadata is inspected before Arrow decodes columns. These are additional
// native-reader admission bounds, not an increase in SQL/page/memory limits.
func profileParquetBudget(b []byte, expected int64) (int64, error) {
	r, err := parquetfile.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	defer r.Close()
	if r.NumRows() != expected || r.NumRows() > profileUnitPhysicalRows || r.NumRowGroups() > 1024 {
		return 0, errors.New("profile parquet row budget")
	}
	var size int64
	for i := 0; i < r.NumRowGroups(); i++ {
		rg := r.RowGroup(i).MetaData()
		if rg.NumColumns() > 16 {
			return 0, errors.New("profile parquet column budget")
		}
		for j := 0; j < rg.NumColumns(); j++ {
			c, e := rg.ColumnChunk(j)
			if e != nil {
				return 0, e
			}
			n := c.TotalUncompressedSize()
			if n < 0 || n > profileUnitDecodedBytes-size {
				return 0, errors.New("profile parquet decoded budget")
			}
			size += n
		}
	}
	return size, nil
}

func (p *Plane) readProfileUnit(ctx context.Context, a *profileAttempt, meta table.Metadata, t table.FileScanTask, key string, hooks profileHooks) ([]byte, profileUnitMeasurement, error) {
	return p.readProfileUnitPages(ctx, a, meta, t, key, hooks, nil)
}

// A sink receives bounded contributions, never all collections in the file.
// The caller commits them together with the unit EOF marker or rolls back all.
func (p *Plane) readProfileUnitPages(ctx context.Context, a *profileAttempt, meta table.Metadata, t table.FileScanTask, key string, hooks profileHooks, sink func(map[string]*jsonprofile.Evidence) error) ([]byte, profileUnitMeasurement, error) {
	defer hooks.stage("unit_total")()
	fetchDone := hooks.stage("unit_fetch_validate")
	cost := profileUnitMeasurement{Units: 1, DataRows: t.File.Count()}
	memoryIO := &profileMemoryIO{objects: map[string][]byte{}}
	fs, err := iceio.LoadFS(ctx, p.Props, a.Source.RawLocation)
	if err != nil {
		return nil, cost, err
	}
	var decoded int64
	for _, d := range append([]iceberg.DataFile{t.File}, t.EqualityDeleteFiles...) {
		if _, ok := memoryIO.objects[d.FilePath()]; ok {
			continue
		}
		if d.FileSizeBytes() <= 0 || d.FileSizeBytes() > 4<<20-cost.ObjectBytes {
			return nil, cost, errors.New("profile object byte budget")
		}
		f, e := fs.Open(d.FilePath())
		if e != nil {
			return nil, cost, e
		}
		b, e := io.ReadAll(io.LimitReader(f, d.FileSizeBytes()+1))
		closeErr := f.Close()
		if e != nil {
			return nil, cost, e
		}
		if closeErr != nil {
			return nil, cost, closeErr
		}
		if int64(len(b)) != d.FileSizeBytes() {
			return nil, cost, errors.New("profile object size mismatch")
		}
		n, e := profileParquetBudget(b, d.Count())
		if e != nil {
			return nil, cost, e
		}
		decoded += n
		if decoded > profileUnitDecodedBytes {
			return nil, cost, errors.New("profile unit decoded budget")
		}
		memoryIO.objects[d.FilePath()] = b
		cost.ObjectBytes += int64(len(b))
		if d.ContentType() == iceberg.EntryContentEqDeletes {
			cost.DeleteRows += d.Count()
			if cost.DeleteRows > 4096 {
				return nil, cost, errors.New("profile equality-delete row budget")
			}
		}
	}
	fetchDone()
	defer hooks.stage("unit_decode_profile_encode")()
	tbl := table.New([]string{a.Namespace, "raw"}, profileReadMetadata{meta}, a.Source.RawLocation, func(context.Context) (iceio.IO, error) { return memoryIO, nil }, p.Catalog)
	scan := tbl.Scan(table.WithSelectedFields("tenant", "collection", "id", "body", "slice"), table.WitMaxConcurrency(1))
	_, records, err := scan.ReadTasks(ctx, []table.FileScanTask{t})
	if err != nil {
		return nil, cost, err
	}
	profiles := map[string]*jsonprofile.Evidence{}
	pages := map[string]*jsonprofile.Profiler{}
	pageRows, pageBytes := 0, 0
	flush := func() error {
		batch := map[string]*jsonprofile.Evidence{}
		for col, prof := range pages {
			e, err := prof.Evidence(a.Prefix)
			if err != nil {
				return err
			}
			if sink != nil {
				batch[col] = e
				continue
			}
			profiles[col], err = jsonprofile.AppendLeafPage(profiles[col], e)
			if err != nil {
				return err
			}
		}
		if sink != nil && len(batch) > 0 {
			if err := sink(batch); err != nil {
				return err
			}
		}
		if len(profiles) > 32 {
			return errors.New("profile collection fanout budget")
		}
		pages = map[string]*jsonprofile.Profiler{}
		pageRows, pageBytes = 0, 0
		return nil
	}
	for rec, e := range records {
		if e != nil {
			return nil, cost, e
		}
		err = func() error {
			defer rec.Release()
			cols := make([]*array.String, 5)
			for i, name := range []string{"tenant", "collection", "id", "body", "slice"} {
				idx := rec.Schema().FieldIndices(name)
				if len(idx) != 1 {
					return errors.New("profile native column")
				}
				var ok bool
				cols[i], ok = rec.Column(idx[0]).(*array.String)
				if !ok {
					return errors.New("profile native type")
				}
			}
			for i := 0; i < int(rec.NumRows()); i++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				for _, c := range cols {
					if c.IsNull(i) {
						return errors.New("profile null required field")
					}
				}
				tenant, col, id, body, slice := cols[0].Value(i), cols[1].Value(i), cols[2].Value(i), cols[3].Value(i), cols[4].Value(i)
				if tenant != a.Tenant || slice != a.Slice {
					return errors.New("profile native scope")
				}
				if _, err := (jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, RecordID: id}).Encoding(); err != nil {
					return err
				}
				weight := len(col) + len(id) + len(body)
				if weight > profilePageBytes {
					return errors.New("profile record exceeds bounded page")
				}
				if pageRows == profilePageRows || weight > profilePageBytes-pageBytes || (sink != nil && pages[col] == nil && len(pages) == 32) {
					if err := flush(); err != nil {
						return err
					}
				}
				prof := pages[col]
				if prof == nil {
					var err error
					prof, err = jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, Slice: a.Slice, Snapshot: "unit:" + key}, profileLimits())
					if err != nil {
						return err
					}
					pages[col] = prof
				}
				// Match the SQL/page profiler: preserve typed incomplete evidence
				// and its reasons without silently omitting the rejected document.
				if err := prof.Observe([]byte(body)); err != nil && !errors.Is(err, jsonprofile.ErrIncomplete) {
					return err
				}
				pageRows++
				pageBytes += weight
				cost.LiveRows++
				cost.DecodedBytes += int64(len(col) + len(body))
			}
			return nil
		}()
		if err != nil {
			return nil, cost, err
		}
	}
	if err = flush(); err != nil {
		return nil, cost, err
	}
	if sink != nil {
		return nil, cost, nil
	}
	var names []string
	for name := range profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	wire := []json.RawMessage{}
	for _, name := range names {
		b, e := profiles[name].EncodePrivate()
		if e != nil {
			return nil, cost, e
		}
		wire = append(wire, b)
	}
	payload, err := json.Marshal(wire)
	if err != nil {
		return nil, cost, err
	}
	b, err := json.Marshal(profileProgressEnvelope{Payload: payload, Digest: fmt.Sprintf("%x", sha256.Sum256(payload))})
	if len(b) > maxSliceEvidenceBytes {
		return nil, cost, errors.New("profile unit evidence budget")
	}
	cost.CheckpointBytes = len(b)
	return b, cost, err
}

func decodeProfileUnit(a *profileAttempt, key string, b []byte) ([]*jsonprofile.Evidence, error) {
	var env profileProgressEnvelope
	if len(b) > maxSliceEvidenceBytes || json.Unmarshal(b, &env) != nil || env.Digest != fmt.Sprintf("%x", sha256.Sum256(env.Payload)) {
		return nil, jsonprofile.ErrEvidence
	}
	canonical, err := json.Marshal(env)
	if err != nil || !bytes.Equal(canonical, b) {
		return nil, jsonprofile.ErrEvidence
	}
	var wire []json.RawMessage
	if json.Unmarshal(env.Payload, &wire) != nil || wire == nil || len(wire) > 32 {
		return nil, jsonprofile.ErrEvidence
	}
	var out []*jsonprofile.Evidence
	last := ""
	for _, data := range wire {
		e, err := jsonprofile.DecodeEvidence(data)
		if err != nil {
			return nil, err
		}
		s := e.Summary()
		// Complete and incomplete evidence both have validated counts/reasons.
		// Merging preserves incompleteness; this cache is not an admission proof.
		if !e.IsLeaf() || e.Partition() != a.Prefix || s.Source.TenantID != a.Tenant || s.Source.Slice != a.Slice || s.Source.Snapshot != "unit:"+key || s.Limits != profileLimits() || s.Source.CollectionID <= last {
			return nil, jsonprofile.ErrEvidence
		}
		last = s.Source.CollectionID
		out = append(out, e)
	}
	return out, nil
}

func (p *Plane) nativeProfileStep(ctx context.Context, a *profileAttempt, hooks profileHooks, cache *nativeProfilePlanCache) (bool, error) {
	if worked, err := p.cleanupProfilePages(ctx, a); worked || err != nil {
		return worked, err
	}
	if a.CollectionPaging {
		return p.nativePagedProfileStep(ctx, a, hooks, cache)
	}
	plan, err := p.nativeProfilePlan(ctx, a, hooks, cache)
	if err != nil {
		return true, p.profileFinish(ctx, a, nil, err.Error())
	}
	meta, tasks := plan.meta, plan.tasks
	keys := make([]string, len(tasks))
	for i, t := range tasks {
		keys[i] = profileUnitKey(a, t)
	}
	// Indexed, bounded per-slice cache replacement. Evidence has no object pin:
	// all source reads are protected by the attempt's immutable snapshot pin.
	_, err = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_profile_units WHERE namespace=$1 AND slice=$2 AND NOT(unit_key=ANY($3::text[])) AND EXISTS(SELECT 1 FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$4)`, a.Namespace, a.Slice, keys, a.Token)
	if err != nil {
		return false, err
	}
	units := map[string][]*jsonprofile.Evidence{}
	scanned := false
	cacheHits := 0
	for i, t := range tasks {
		var b []byte
		err = p.DB.QueryRowContext(ctx, `SELECT evidence FROM qualification.file_profile_units WHERE namespace=$1 AND slice=$2 AND unit_key=$3`, a.Namespace, a.Slice, keys[i]).Scan(&b)
		if errors.Is(err, sql.ErrNoRows) {
			if scanned {
				return true, nil // at most one physical file/delete unit per turn
			}
			var cost profileUnitMeasurement
			b, cost, err = p.readProfileUnit(ctx, a, meta, t, keys[i], hooks)
			if err != nil {
				if err.Error() == "profile collection fanout budget" {
					if hooks.UnitMeasured != nil {
						hooks.UnitMeasured(cost)
					}
					return p.enableProfilePaging(ctx, a)
				}
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
				return true, p.profileFinish(ctx, a, nil, err.Error())
			}
			// A concurrent split may retire/delete this job while native IO is
			// running. Lock the surviving parent key before its FK insert; stale
			// work yields normally and releases its pin on the next fenced step.
			r, e := p.DB.ExecContext(ctx, `INSERT INTO qualification.file_profile_units(namespace,slice,unit_key,evidence) SELECT $1,$2,$3,$4 FROM qualification.file_profile_jobs j WHERE j.namespace=$1 AND j.slice=$2 AND j.generation=$6 AND j.status='pending' AND EXISTS(SELECT 1 FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$5) FOR KEY SHARE OF j ON CONFLICT(namespace,slice,unit_key) DO UPDATE SET evidence=EXCLUDED.evidence`, a.Namespace, a.Slice, keys[i], b, a.Token, a.Generation)
			if e != nil {
				return false, e
			}
			written, e := r.RowsAffected()
			if e != nil {
				return false, e
			}
			if written == 0 {
				cost.CheckpointBytes = 0
			}
			if hooks.UnitMeasured != nil {
				hooks.UnitMeasured(cost)
			}
			if written == 0 {
				return true, nil
			}
			if hooks.UnitCommitted != nil {
				hooks.UnitCommitted(a)
			}
			scanned = true
			// The unit is durable before merging. If every other task is cached,
			// finish now under the ordinary generation/token fences; do not add
			// another manifest-planning turn solely to discover EOF.
		} else if err != nil {
			return false, err
		} else {
			cacheHits++
		}
		if isPagedUnit(b) {
			return p.enableProfilePaging(ctx, a)
		}
		decodeDone := hooks.stage("cache_decode")
		evidence, e := decodeProfileUnit(a, keys[i], b)
		decodeDone()
		if e != nil {
			return true, p.profileFinish(ctx, a, nil, "invalid native unit evidence")
		}
		for _, ev := range evidence {
			col := ev.Summary().Source.CollectionID
			units[col] = append(units[col], ev)
		}
	}
	mergeDone := hooks.stage("evidence_merge")
	profiles := map[string]*jsonprofile.Evidence{}
	for col, leaves := range units {
		source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: a.Tenant, CollectionID: col}, Slice: a.Slice, Snapshot: fmt.Sprintf("%s@%d", a.Namespace, a.Source.RawSnapshot)}
		profiles[col], err = jsonprofile.MergeLeafSources(source, a.Prefix, leaves)
		if err != nil {
			return true, p.profileFinish(ctx, a, nil, err.Error())
		}
	}
	if len(profiles) > 32 {
		return p.enableProfilePaging(ctx, a)
	}
	summary, err := profileEvidenceSummary(a, profiles)
	mergeDone()
	if err != nil {
		return true, p.profileFinish(ctx, a, nil, err.Error())
	}
	if hooks.UnitMeasured != nil {
		hooks.UnitMeasured(profileUnitMeasurement{CacheHits: cacheHits})
	}
	if hooks.Measured != nil {
		hooks.Measured(profilePageMeasurement{EOF: true})
	}
	defer hooks.stage("publish")()
	return true, p.profileFinish(ctx, a, summary, "")
}
