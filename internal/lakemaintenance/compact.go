// Package lakemaintenance performs bounded Iceberg rewrites and explicit
// metadata expiration. A separate internal action deletes only frozen non-null
// object versions. Durable authority and scheduling live in lakerecords.
package lakemaintenance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	parquetfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

var (
	ErrConflict = errors.New("maintenance snapshot conflict; replan as a new job")
	ErrUnknown  = errors.New("maintenance commit outcome unknown; retry the same job ID")
	// Emitted only after UUID validation and operation replay lookup, before
	// any mutation. Unlike an unknown commit, this permits a fenced new base.
	ErrBaseSuperseded = errors.New("maintenance base superseded without operation commit")
)

const operationProperty = "jsonstorage.maintenance.operation"

// DuckDB writes lowercase "parquet" in manifest entries; the upstream Go
// scanner dispatches on uppercase enums. Normalize only this known format at
// the scan-task boundary, preserving all paths, IDs, statistics and sequences.
type parquetFile struct{ iceberg.DataFile }

func (parquetFile) FileFormat() iceberg.FileFormat { return iceberg.ParquetFile }

func normalizeParquet(f iceberg.DataFile) (iceberg.DataFile, error) {
	if f == nil || !strings.EqualFold(string(f.FileFormat()), string(iceberg.ParquetFile)) {
		return nil, errors.New("unqualified maintenance file format")
	}
	return parquetFile{f}, nil
}

// validatePostingBloomFiles makes the postings-v1 claim a commit invariant,
// not merely a writer configuration request. Every output row group must carry
// a non-empty value_digest Bloom filter or the rewrite remains uncommitted.
func validatePostingBloomFiles(ctx context.Context, tbl *table.Table, files []iceberg.DataFile) error {
	if len(files) == 0 {
		return errors.New("posting compaction produced no files")
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return err
	}
	for _, data := range files {
		input, openErr := fs.Open(data.FilePath())
		if openErr != nil {
			return openErr
		}
		reader, readErr := parquetfile.NewParquetReader(input)
		if readErr != nil {
			input.Close()
			return readErr
		}
		column := reader.MetaData().Schema.ColumnIndexByName("value_digest")
		if column < 0 || reader.NumRowGroups() == 0 {
			reader.Close()
			return errors.New("posting compaction output lacks value_digest row groups")
		}
		for group := 0; group < reader.NumRowGroups(); group++ {
			metadata, columnErr := reader.MetaData().RowGroup(group).ColumnChunk(column)
			if columnErr != nil || metadata.BloomFilterOffset() <= 0 || metadata.BloomFilterLength() <= 0 {
				reader.Close()
				return errors.Join(errors.New("posting compaction output lacks value_digest bloom coverage"), columnErr)
			}
		}
		reader.Close()
	}
	return nil
}

type Config struct {
	DataLayout                                      string // explicit trusted policy; empty preserves legacy defaults
	Kind                                            string // data, manifests (size merge), or bucket-manifests (clustered metadata)
	Catalog, Warehouse, Namespace, Table, Operation string
	S3Endpoint, S3Region, S3Key, S3Secret           string
	Budgets                                         Budgets
	Scope                                           *BucketScope
	ScopedCommit                                    bool   // opt-in hash-locked dependency patch
	SnapshotCurrent                                 bool   // bind once inside this job, never follow latest during execution
	ExpectedUUID                                    string // durable authority binding, supplied with ExpectedSnapshot
	ExpectedSnapshot                                int64
	InspectOnly                                     bool // trusted CLI diagnostic: planning only, never creates files or commits.
	BeforeCommit                                    func(context.Context, string) error
	PreparedCommit                                  string // Replay of the exact previously permitted catalog update.
	LegacyRecovery                                  bool   // Bound preparation for historical permits without a checkpoint.
}

// storageProperties accepts either an explicit static credential pair (the
// local MinIO profile) or no pair at all (the AWS/GCP/Azure provider chain used
// by the underlying FileIO). A half-configured pair is always an error. Keeping
// the endpoint and region explicit prevents an ambient identity from silently
// redirecting a maintenance job to another object store.
func storageProperties(c Config) (iceberg.Properties, error) {
	if c.S3Endpoint == "" || c.S3Region == "" || (c.S3Key == "") != (c.S3Secret == "") {
		return nil, errors.New("invalid object store configuration")
	}
	properties := iceberg.Properties{
		"s3.endpoint": c.S3Endpoint, "s3.region": c.S3Region,
		"s3.force-virtual-addressing": "false",
	}
	if c.S3Key != "" {
		properties["s3.access-key-id"] = c.S3Key
		properties["s3.secret-access-key"] = c.S3Secret
	}
	return properties, nil
}

type Result struct {
	DataLayout                                                                                 string `json:",omitempty"`
	AddedDeleteFiles                                                                           int
	Selection                                                                                  *SelectionDiagnostic `json:",omitempty"`
	WorkNS                                                                                     int64                // Compact work only; excludes CLI startup/encoding/process exit.
	VerifiedManifestFiles                                                                      int
	Kind                                                                                       string
	PlannedManifests, SelectedManifests, RemovedManifests, AddedManifests                      int
	Operation                                                                                  string
	Before, After                                                                              int64
	Replayed, Noop                                                                             bool
	PlannedDataFiles, PlannedDeleteFiles, RemovedDataFiles, AddedDataFiles, RemovedDeleteFiles int
	InputBytes, OutputBytes                                                                    int64
	PlanningIO, TotalIO                                                                        IOStats
	RewriteIO, CommitIO                                                                        IOStats
	Scope                                                                                      string
	CommitMode                                                                                 string
}

// Catalog responses also have a hard bound, before JSON materialization.
type catalogTransport struct {
	base        http.RoundTripper
	requests    atomic.Int32
	readBytes   atomic.Int64
	idempotency atomic.Bool
}

func (t *catalogTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.requests.Add(1) > 16 {
		return nil, ErrBudget
	}
	resp, err := t.base.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if resp.ContentLength > 4<<20 {
		resp.Body.Close()
		return nil, ErrBudget
	}
	if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/config") && resp.StatusCode == http.StatusOK {
		wire, readErr := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
		closeErr := resp.Body.Close()
		if readErr != nil || closeErr != nil || len(wire) > 4<<20 {
			return nil, errors.Join(ErrBudget, readErr, closeErr)
		}
		var cfg struct {
			Defaults               map[string]string `json:"defaults"`
			Overrides              map[string]string `json:"overrides"`
			IdempotencyKeyLifetime string            `json:"idempotency-key-lifetime"`
		}
		if json.Unmarshal(wire, &cfg) != nil {
			return nil, errors.New("catalog returned invalid configuration")
		}
		lifetime := cfg.IdempotencyKeyLifetime
		if value, ok := cfg.Defaults["idempotency-key-lifetime"]; ok {
			lifetime = value
		}
		if override, ok := cfg.Overrides["idempotency-key-lifetime"]; ok {
			lifetime = override
		}
		t.idempotency.Store(strings.TrimSpace(lifetime) != "")
		resp.Body = io.NopCloser(bytes.NewReader(wire))
		resp.ContentLength = int64(len(wire))
		resp.Header.Set("Content-Length", fmt.Sprint(len(wire)))
	}
	resp.Body = &catalogBody{ReadCloser: resp.Body, left: 4 << 20, counter: &t.readBytes}
	return resp, nil
}

type catalogBody struct {
	io.ReadCloser
	left    int64
	counter *atomic.Int64
}

func (b *catalogBody) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, ErrBudget
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, e := b.ReadCloser.Read(p)
	b.left -= int64(n)
	if b.counter != nil {
		b.counter.Add(int64(n))
	}
	return n, e
}

// Keep upstream file writing/manifest serialization/commit machinery, but do not
// allow its conflict retry to rebase a frozen rewrite. Any mutation of this table
// after planning causes a conflict. Independent readers are never locked.
type strictCatalog struct {
	*rest.Catalog
	base              int64
	calls             int
	manifestOperation string
	manifestKind      string
	beforeCommit      func(context.Context, string) error
	prepared          string
	uuidRequirement   table.Requirement
}

func (c *strictCatalog) CommitTable(ctx context.Context, id table.Identifier, req []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	c.calls++
	if c.calls != 1 {
		return nil, "", ErrConflict
	}
	if c.manifestOperation != "" {
		var err error
		updates, err = markManifestCommit(updates, c.base, c.manifestOperation, c.manifestKind)
		if err != nil {
			return nil, "", err
		}
	}
	if c.prepared == "" {
		req = append(req, table.AssertRefSnapshotID("main", &c.base))
		if c.uuidRequirement != nil {
			req = append(req, c.uuidRequirement)
		}
	}
	if c.beforeCommit != nil {
		wire := c.prepared
		if wire == "" {
			encoded, err := json.Marshal(preparedCatalogCommit{Requirements: req, Updates: updates})
			if err != nil || len(encoded) > MaxPreparedCommitBytes {
				return nil, "", errors.Join(ErrBudget, err)
			}
			wire = string(encoded)
		}
		if err := c.beforeCommit(ctx, wire); err != nil {
			return nil, "", err
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	m, l, err := c.Catalog.CommitTable(ctx, id, req, updates)
	if err != nil {
		if errors.Is(err, rest.ErrCommitFailed) {
			return nil, "", ErrConflict
		}
		return nil, "", fmt.Errorf("%w: %v", ErrUnknown, err)
	}
	return m, l, nil
}

func findOperation(t *table.Table, operation, kind string, scope ...string) (int64, bool, error) {
	for _, s := range t.Metadata().Snapshots() {
		if s.Summary != nil && s.Summary.Properties[operationProperty] == operation {
			storedKind := s.Summary.Properties[kindProperty]
			if storedKind == "" {
				storedKind = "data"
			}
			if storedKind != kind {
				return 0, false, errors.New("maintenance job ID reused for another operation kind")
			}
			if kind == "data" {
				wantLayout := ""
				if len(scope) > 1 {
					wantLayout = scope[1]
				}
				if s.Summary.Properties[dataLayoutProperty] != wantLayout {
					return 0, false, errors.New("maintenance job ID reused for another data layout")
				}
			}
			wantScope := ""
			if len(scope) > 0 {
				wantScope = scope[0]
			}
			if s.Summary.Properties[scopeProperty] != wantScope {
				return 0, false, errors.New("maintenance job ID reused for another scope")
			}
			return s.SnapshotID, true, nil
		}
	}
	return 0, false, nil
}

func Compact(ctx context.Context, c Config) (out Result, err error) {
	started := time.Now()
	defer func() { out.WorkNS = int64(time.Since(started)) }()
	if c.Kind == "" {
		c.Kind = "data"
	}
	if c.InspectOnly && (c.Kind != "data" || c.Scope == nil) {
		return out, errors.New("inspection requires explicit scoped data selection")
	}
	if c.Kind != "data" && !manifestKind(c.Kind) {
		return out, errors.New("invalid maintenance kind")
	}
	out.Kind = c.Kind
	out.Operation = c.Operation
	out.DataLayout = c.DataLayout
	layout, layoutErr := dataLayoutConfig(c.DataLayout)
	ceilings, budgetErr := DataLayoutBudgets(c.DataLayout)
	if layoutErr != nil || budgetErr != nil || !c.Budgets.within(ceilings) || c.DataLayout != "" && (c.Kind != "data" || c.Scope != nil || c.ScopedCommit) {
		return out, errors.New("invalid data layout or maintenance budget; larger layout requires unscoped data rewrite")
	}
	if (c.ExpectedUUID != "" || c.ExpectedSnapshot != 0) && (len(c.ExpectedUUID) != 36 || c.ExpectedSnapshot <= 0 || c.SnapshotCurrent || c.Scope != nil && c.Scope.Snapshot != c.ExpectedSnapshot) {
		return out, errors.New("invalid durable maintenance base")
	}
	if c.SnapshotCurrent && (c.Scope == nil || c.Scope.Snapshot != 0 || c.Kind != "data") {
		return out, errors.New("snapshot-current requires a data bucket scope without an explicit snapshot")
	}
	if c.ScopedCommit && (c.Scope == nil || c.Kind != "data") {
		return out, errors.New("scoped commit requires a data bucket scope")
	}
	if c.ScopedCommit && !scopedCommitAvailable() {
		return out, errors.New("scoped commit unavailable in this build")
	}
	if (c.PreparedCommit != "" || c.LegacyRecovery) && (c.BeforeCommit == nil || c.ExpectedUUID == "" ||
		c.ExpectedSnapshot <= 0 || c.InspectOnly || c.LegacyRecovery && (c.PreparedCommit != "" || c.DataLayout != LargerDataLayoutV2)) {
		return out, errors.New("invalid maintenance recovery")
	}
	out.CommitMode = "upstream-global"
	if c.ScopedCommit {
		out.CommitMode = "bucket-exclusive"
	}
	if c.Scope != nil {
		if c.Kind != "data" || !c.SnapshotCurrent && c.Scope.Snapshot <= 0 || c.Scope.SpecID < 0 || c.Scope.Bucket < 0 {
			return out, errors.New("invalid scoped maintenance configuration")
		}
		out.Scope = c.Scope.key()
	}
	valid := regexp.MustCompile(`^[a-zA-Z0-9_-]{1,100}$`)
	storage, storageErr := storageProperties(c)
	if !valid.MatchString(c.Operation) || !valid.MatchString(c.Namespace) || !valid.MatchString(c.Table) || c.Warehouse == "" || c.Catalog == "" || storageErr != nil {
		return out, errors.New("invalid maintenance configuration")
	}
	if (c.DataLayout == PostingDataLayoutV1 || isSortedPostingLayout(c.DataLayout)) && !strings.HasSuffix(c.Table, "_p") {
		return out, errors.New("posting layout requires an explicit posting table")
	}
	attemptTimeout := 30 * time.Second
	if c.DataLayout == PostingDataLayoutV1 || c.DataLayout == OccurrenceDataLayoutV1 {
		attemptTimeout = 2 * time.Minute
	} else if c.DataLayout == PostingSortedDataLayoutV1 {
		attemptTimeout = 5 * time.Minute
	} else if c.DataLayout == PostingSortedDataLayoutV2 {
		attemptTimeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	// Repeated planning/commit passes share immutable manifests within this exact
	// job only. Keep the existing metadata cap; never cache raw payloads or tables.
	b := &budget{limits: c.Budgets, manifests: &manifestCache{limit: c.Budgets.MetadataBytes}}
	if c.ScopedCommit || c.LegacyRecovery || isSortedPostingLayout(c.DataLayout) || c.DataLayout == OccurrenceDataLayoutV1 {
		b.exclusive = make(map[string]bool)
	}
	if c.Scope != nil {
		// Planning may open metadata only; payload access is authorized below
		// from the selected, snapshot-bound tasks, not arbitrary caller paths.
		b.payloads = map[string]bool{}
	}
	defer func() { out.TotalIO = b.snapshot() }()
	transport := &catalogTransport{base: http.DefaultTransport}
	cat, err := rest.NewCatalog(ctx, "maintenance", c.Catalog, rest.WithWarehouseLocation(c.Warehouse), rest.WithCustomTransport(transport), rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}), rest.WithAdditionalProps(storage))
	if err != nil {
		return out, err
	}
	ident := table.Identifier{c.Namespace, c.Table}
	loaded, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return out, err
	}
	if loaded.Metadata().Version() != 2 {
		return out, errors.New("only the qualified Iceberg v2 contract is supported")
	}
	if c.ExpectedUUID != "" && loaded.Metadata().TableUUID().String() != c.ExpectedUUID {
		return out, ErrConflict
	}
	if c.SnapshotCurrent {
		resolved, e := bindCurrentScope(loaded, c.Operation, *c.Scope)
		if e != nil {
			return out, e
		}
		c.Scope = &resolved // never mutate caller-owned scope
		out.Scope = resolved.key()
	}
	if out.After, out.Replayed, err = findOperation(loaded, c.Operation, c.Kind, out.Scope, c.DataLayout); err != nil || out.Replayed {
		if err == nil && out.Replayed && c.ExpectedSnapshot != 0 {
			for _, snap := range loaded.Metadata().Snapshots() {
				if snap.SnapshotID == out.After && (snap.ParentSnapshotID == nil || *snap.ParentSnapshotID != c.ExpectedSnapshot) {
					return out, errors.New("maintenance job ID reused for another base snapshot")
				}
			}
		}
		return out, err
	}
	if c.ExpectedSnapshot != 0 && (loaded.CurrentSnapshot() == nil || loaded.CurrentSnapshot().SnapshotID != c.ExpectedSnapshot) {
		return out, errors.Join(ErrConflict, ErrBaseSuperseded)
	}
	if loaded.CurrentSnapshot() == nil {
		if c.Scope != nil {
			return out, ErrConflict
		}
		out.Noop = true
		return out, nil
	}
	out.Before = loaded.CurrentSnapshot().SnapshotID
	b.manifestList = loaded.CurrentSnapshot().ManifestList
	if c.Scope != nil && c.Scope.Snapshot != out.Before {
		return out, ErrConflict
	}
	strict := &strictCatalog{Catalog: cat, base: out.Before, beforeCommit: c.BeforeCommit,
		uuidRequirement: table.AssertTableUUID(loaded.Metadata().TableUUID())}
	if c.PreparedCommit != "" {
		if err := replayPreparedCommit(ctx, c, strict, loaded, ident, &out); err != nil {
			return out, err
		}
		return out, nil
	}
	if c.BeforeCommit != nil && !c.LegacyRecovery && !c.InspectOnly && !c.ScopedCommit {
		// Only fresh outputs from this invocation can qualify. Replays use the
		// original durable checkpoint and never enter this branch.
		b.exclusive = make(map[string]bool)
		b.attemptID = uuid.NewString()
		strict.beforeCommit = func(ctx context.Context, wire string) error {
			err := c.BeforeCommit(ctx, wire)
			if err == ErrPermitRefused {
				if e := discardUnpublished(ctx, c, loaded.MetadataLocation(), b); e != nil {
					return errors.Join(ErrDiscardFailed, e)
				}
			}
			return err
		}
	}
	if manifestKind(c.Kind) {
		strict.manifestOperation = c.Operation
		strict.manifestKind = c.Kind
	}
	tbl := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), func(ctx context.Context) (icebergio.IO, error) {
		// This internal worker uses explicitly configured bucket credentials, not
		// catalog-vended credentials or remote signing (unsupported by Go FileIO).
		fs, e := icebergio.LoadFS(ctx, storage, loaded.MetadataLocation())
		if e != nil {
			return nil, e
		}
		return boundedIO{IO: fs, ctx: ctx, b: b, metadataOnly: c.LegacyRecovery || manifestKind(c.Kind), readOnly: c.InspectOnly}, nil
	}, strict)
	if c.LegacyRecovery {
		err = fenceLegacyCommit(ctx, c, strict, tbl, ident, &out)
		return out, err
	}
	if manifestKind(c.Kind) {
		if err = rewriteManifests(ctx, tbl, b, &out); err != nil || out.Noop {
			return out, err
		}
		verified, e := cat.LoadTable(ctx, ident)
		if e != nil {
			return out, fmt.Errorf("%w: verification unavailable", ErrUnknown)
		}
		out.After, out.Replayed, err = findOperation(verified, c.Operation, c.Kind)
		if err != nil {
			return out, err
		}
		if !out.Replayed {
			return out, ErrUnknown
		}
		out.Replayed = false
		return out, nil
	}
	// Scoped planning uses upstream partition-transform pruning. Execution below
	// starts a NEW unfiltered scan over whole selected files, never the row filter.
	opts := []table.ScanOption{table.WitMaxConcurrency(2)}
	if c.Scope != nil {
		filter, e := c.Scope.filter(tbl.Spec(), tbl.Schema())
		if e != nil {
			return out, e
		}
		opts = append(opts, table.WithRowFilter(filter))
	}
	tasks, err := tbl.Scan(opts...).PlanFiles(ctx)
	out.PlanningIO = b.snapshot()
	if err != nil {
		return out, err
	}
	out.PlannedDataFiles = len(tasks)
	deletes := map[string]bool{}
	for _, t := range tasks {
		if c.Scope != nil {
			if err = c.Scope.checkFile(t.File, tbl.Spec()); err != nil {
				return out, err
			}
		}
		if len(t.EqualityDeleteFiles) > 0 || len(t.DeletionVectorFiles) > 0 {
			return out, errors.New("unqualified delete format")
		}
		for _, d := range t.DeleteFiles {
			deletes[d.FilePath()] = true
		}
	}
	out.PlannedDeleteFiles = len(deletes)
	for i := range tasks {
		if tasks[i].File, err = normalizeParquet(tasks[i].File); err != nil {
			return out, err
		}
		for j := range tasks[i].DeleteFiles {
			if tasks[i].DeleteFiles[j], err = normalizeParquet(tasks[i].DeleteFiles[j]); err != nil {
				return out, err
			}
		}
	}
	digestFieldID := 0
	sortedPath := ""
	if isSortedPostingLayout(c.DataLayout) {
		field, found := tbl.Schema().FindFieldByName("value_digest")
		if !found {
			return out, errors.New("posting table lacks value_digest field")
		}
		digestFieldID = field.ID
		sortedPath, _, err = sortedPostingPolicy(c.DataLayout)
		if err != nil {
			return out, err
		}
	}
	plan, err := planDataCompaction(tasks, layout, c.DataLayout, digestFieldID)
	if err != nil {
		return out, err
	}
	sort.Slice(plan.Groups, func(i, j int) bool {
		if len(plan.Groups[i].Tasks) != len(plan.Groups[j].Tasks) {
			return len(plan.Groups[i].Tasks) > len(plan.Groups[j].Tasks)
		}
		return plan.Groups[i].PartitionKey < plan.Groups[j].PartitionKey
	})
	if len(plan.Groups) == 0 {
		out.Noop = true
		out.After = out.Before
		return out, nil
	}
	g := plan.Groups[0]
	if isSortedPostingLayout(c.DataLayout) && !strings.Contains(g.Tasks[0].File.FilePath(), sortedPath) {
		sort.Slice(g.Tasks, func(i, j int) bool { return g.Tasks[i].File.FilePath() < g.Tasks[j].File.FilePath() })
	} else if isSortedPostingLayout(c.DataLayout) {
		if err = sortPostingCompactionTasks(g.Tasks, digestFieldID); err != nil {
			return out, err
		}
	} else {
		sort.Slice(g.Tasks, func(i, j int) bool { return g.Tasks[i].File.FilePath() < g.Tasks[j].File.FilePath() })
	}
	if c.InspectOnly {
		out.Selection = inspectSelection(g.Tasks, c.Budgets)
		return out, nil
	}
	var selected []table.FileScanTask
	var input int64
	selectedDeletes := map[string]iceberg.DataFile{}
	for _, task := range g.Tasks {
		if len(selected) == c.Budgets.DataFiles {
			break
		}
		next := input + task.File.FileSizeBytes()
		additional := map[string]iceberg.DataFile{}
		for _, d := range task.DeleteFiles {
			if _, ok := selectedDeletes[d.FilePath()]; !ok {
				additional[d.FilePath()] = d
				next += d.FileSizeBytes()
			}
		}
		if next > c.Budgets.InputBytes || len(selectedDeletes)+len(additional) > c.Budgets.DeleteFiles {
			break
		}
		input = next
		for k, v := range additional {
			selectedDeletes[k] = v
		}
		selected = append(selected, task)
	}
	minimumSelected := 2
	if isSortedPostingLayout(c.DataLayout) && !strings.Contains(g.Tasks[0].File.FilePath(), sortedPath) {
		minimumSelected = 1
	}
	if len(selected) < minimumSelected {
		// Consolidation is a prerequisite when bounded data selection cannot
		// progress, not a replacement for every eligible data-maintenance turn.
		if (c.ScopedCommit || (isSortedPostingLayout(c.DataLayout) || c.DataLayout == OccurrenceDataLayoutV1) && scopedCommitAvailable()) && !c.InspectOnly {
			deleteScope := c.Scope
			deleteTasks := tasks
			if deleteScope == nil {
				// The table-wide posting fence already excludes writers. Bind the
				// existing exact delete-rewrite primitive to this physical bucket.
				bound, e := postingDeleteScope(g.Tasks, tbl.Spec(), out.Before)
				if e != nil {
					return out, e
				}
				deleteScope, deleteTasks = &bound, g.Tasks
			}
			files, e := selectPositionDeletes(deleteTasks, *deleteScope, tbl.Spec(), c.Budgets)
			if e != nil {
				return out, e
			}
			if len(files) > 0 {
				if e = consolidatePositionDeletes(ctx, tbl, deleteScope, b, files, &out); e != nil {
					return out, e
				}
				verified, e := cat.LoadTable(ctx, ident)
				if e != nil {
					return out, fmt.Errorf("%w: verification unavailable", ErrUnknown)
				}
				var found bool
				out.After, found, e = findOperation(verified, c.Operation, c.Kind, out.Scope, c.DataLayout)
				if e != nil {
					return out, e
				}
				if !found {
					return out, ErrUnknown
				}
				return out, nil
			}
		}
		return out, ErrBudget
	}
	groups := []table.CompactionTaskGroup{{PartitionKey: g.PartitionKey, Tasks: selected, TotalSizeBytes: input}}
	// Posting files are independently partitioned by value-digest hash. Reading
	// several groups in one bounded turn is safe and avoids one catalog commit
	// (and one process start) per bucket. Generic and scoped maintenance retain
	// their established single-group behavior.
	if c.DataLayout == PostingDataLayoutV1 || isSortedPostingLayout(c.DataLayout) || c.DataLayout == OccurrenceDataLayoutV1 {
		for _, candidate := range plan.Groups[1:] {
			candidateMinimum := minimumSelected
			if isSortedPostingLayout(c.DataLayout) && strings.Contains(candidate.Tasks[0].File.FilePath(), sortedPath) {
				candidateMinimum = 2
				if err = sortPostingCompactionTasks(candidate.Tasks, digestFieldID); err != nil {
					return out, err
				}
			} else {
				sort.Slice(candidate.Tasks, func(i, j int) bool { return candidate.Tasks[i].File.FilePath() < candidate.Tasks[j].File.FilePath() })
			}
			var tasks []table.FileScanTask
			var bytes int64
			additionalDeletes := map[string]iceberg.DataFile{}
			for _, task := range candidate.Tasks {
				next := bytes + task.File.FileSizeBytes()
				newDeletes := map[string]iceberg.DataFile{}
				for _, d := range task.DeleteFiles {
					if _, selected := selectedDeletes[d.FilePath()]; selected {
						continue
					}
					if _, added := additionalDeletes[d.FilePath()]; added {
						continue
					}
					if _, duplicate := newDeletes[d.FilePath()]; duplicate {
						continue
					}
					newDeletes[d.FilePath()] = d
					next += d.FileSizeBytes()
				}
				if len(selected)+len(tasks) == c.Budgets.DataFiles || input+next > c.Budgets.InputBytes || len(selectedDeletes)+len(additionalDeletes)+len(newDeletes) > c.Budgets.DeleteFiles {
					break
				}
				// Position deletes arise from replacement/delete. The executor
				// applies them before sorting; unsupported delete formats were
				// rejected during complete planning above.
				for path, d := range newDeletes {
					additionalDeletes[path] = d
				}
				tasks = append(tasks, task)
				bytes = next
			}
			if len(tasks) >= candidateMinimum {
				groups = append(groups, table.CompactionTaskGroup{PartitionKey: candidate.PartitionKey, Tasks: tasks, TotalSizeBytes: bytes})
				selected = append(selected, tasks...)
				input += bytes
				for path, d := range additionalDeletes {
					selectedDeletes[path] = d
				}
			}
			if len(selected) == c.Budgets.DataFiles || input == c.Budgets.InputBytes {
				break
			}
		}
	}
	if c.Scope != nil {
		b.allowPayloads(selected)
	}
	stage := b.snapshot()
	// Share bounded disk bytes between encoding and full-record verification.
	// The original table remains the only catalog commit authority.
	rewriteTable, cleanupRewrite, err := stageRecordRewrite(ctx, tbl, selected, c.Budgets, c.DataLayout)
	if err != nil {
		return out, err
	}
	defer cleanupRewrite()
	var gr table.CompactionGroupResult
	for _, group := range groups {
		var part table.CompactionGroupResult
		var executeErr error
		if isSortedPostingLayout(c.DataLayout) {
			part, executeErr = executeSortedPostingCompaction(ctx, rewriteTable, group, c.DataLayout)
		} else {
			part, executeErr = executeLayoutCompaction(ctx, rewriteTable, group, layout.TargetFileSizeBytes, c.DataLayout)
		}
		if executeErr != nil {
			err = executeErr
			break
		}
		gr.OldDataFiles = append(gr.OldDataFiles, part.OldDataFiles...)
		gr.NewDataFiles = append(gr.NewDataFiles, part.NewDataFiles...)
		gr.SafePosDeletes = append(gr.SafePosDeletes, part.SafePosDeletes...)
		gr.SafeDeletionVectors = append(gr.SafeDeletionVectors, part.SafeDeletionVectors...)
		gr.BytesBefore += part.BytesBefore
		gr.BytesAfter += part.BytesAfter
	}
	out.RewriteIO = ioDelta(stage, b.snapshot())
	if err != nil {
		return out, err
	}
	if c.DataLayout == PostingDataLayoutV1 {
		if err = validatePostingBloomFiles(ctx, tbl, gr.NewDataFiles); err != nil {
			return out, err
		}
	}
	// Only selected input files and this rewrite's new outputs are read. Scoped
	// IO must explicitly admit output verification too, not unrelated payloads.
	if c.Scope != nil {
		for _, f := range gr.NewDataFiles {
			b.allowPayloads([]table.FileScanTask{{File: f}})
		}
	}
	var identityVerified bool
	var identityErr error
	if c.DataLayout == OccurrenceDataLayoutV1 || recordContentSchema(tbl.Schema()) {
		identityVerified, identityErr = verifyRecordIdentityRewrite(ctx, rewriteTable, selected, gr)
	}
	if identityErr != nil {
		return out, identityErr
	}
	if c.DataLayout == OccurrenceDataLayoutV1 && !identityVerified {
		return out, errors.New("occurrence rewrite requires exact full-row identity proof")
	}
	out.RewriteIO = ioDelta(stage, b.snapshot())
	// Upstream SafePosDeletes is group-local. A shared delete is removable only
	// when no surviving data task can reference it. Retaining a conservative match
	// costs space, but cannot resurrect a row. Planning above is complete or fails.
	selectedPaths := map[string]bool{}
	for _, t := range selected {
		selectedPaths[t.File.FilePath()] = true
	}
	for _, task := range tasks {
		if !selectedPaths[task.File.FilePath()] {
			for _, d := range task.DeleteFiles {
				delete(selectedDeletes, d.FilePath())
			}
		}
	}
	var safe []iceberg.DataFile
	// A partition-scoped scan cannot prove that an omitted file/spec does not
	// reference a shared delete. Retain ALL delete files in this mode. Positional
	// deletes refer to old paths and cannot delete the new rewritten rows.
	if c.Scope == nil {
		for _, d := range selectedDeletes {
			safe = append(safe, d)
		}
	}
	stage = b.snapshot()
	defer func() { out.CommitIO = ioDelta(stage, b.snapshot()) }()
	tx := tbl.NewTransaction()
	props := iceberg.Properties{operationProperty: c.Operation}
	if identityVerified {
		props[recordIdentityProperty] = recordIdentityVersion
		if recordContentSchema(tbl.Schema()) {
			props[recordContentProperty] = recordContentVersion
		}
	}
	if c.DataLayout != "" {
		props[dataLayoutProperty] = c.DataLayout
	}
	if c.Scope != nil {
		props[scopeProperty] = out.Scope
	}
	rw := tx.NewRewrite(props)
	if c.ScopedCommit {
		if err = scopeRewrite(rw, c.Scope); err != nil {
			return out, err
		}
	}
	if err = rw.Apply(gr.OldDataFiles, gr.NewDataFiles, safe).Commit(ctx); err != nil {
		return out, err
	}
	if _, err = tx.Commit(ctx); err != nil {
		return out, err
	}
	// Fresh REST read verifies the operation marker. Never acknowledge a staged
	// snapshot or silently claim success on an unavailable verification read.
	verified, e := cat.LoadTable(ctx, ident)
	if e != nil {
		return out, fmt.Errorf("%w: verification unavailable", ErrUnknown)
	}
	var found bool
	out.After, found, err = findOperation(verified, c.Operation, c.Kind, out.Scope, c.DataLayout)
	if err != nil {
		return out, err
	}
	if !found {
		return out, ErrUnknown
	}
	out.RemovedDataFiles = len(gr.OldDataFiles)
	out.AddedDataFiles = len(gr.NewDataFiles)
	out.RemovedDeleteFiles = len(safe)
	out.InputBytes = input
	out.OutputBytes = gr.BytesAfter
	return out, nil
}
