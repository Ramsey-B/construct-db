package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Trusted deployment configuration only. The executable is the separately
// pinned lake-compact module, avoiding incompatible embedded Arrow dependencies.
// Env supplies explicit bucket credentials; neither config nor job comes from NL.
type MaintenanceCommandConfig struct {
	Binary, Catalog, Warehouse, Namespace string
	Env                                   []string
	ReuseProcess                          bool // opt-in bounded serial protocol; caller must Close.
	// Observe receives bounded stdout even on failure, so failed I/O is counted.
	// It must be concurrency-safe and must not block.
	Observe func(MaintenanceJob, []byte, error)
	// Timing includes gate wait/startup; firstOutput means first stdout for CLI,
	// or complete response frame in reused mode (zero if absent).
	Timing func(total, firstOutput time.Duration)
}

type MaintenanceCommand struct {
	c        MaintenanceCommandConfig
	load     LoadTableSnapshot
	gate     chan struct{}
	session  *maintenanceSession
	sequence uint64
	closed   bool
}

// Only a bound child response or its reserved exit code can prove this. Never
// classify arbitrary stderr, generic conflicts or unknown outcomes as safe.
var errMaintenanceBaseSuperseded = errors.New("maintenance base superseded before commit")

func NewMaintenanceCommand(c MaintenanceCommandConfig, load LoadTableSnapshot) (*MaintenanceCommand, error) {
	if c.Binary == "" || c.Catalog == "" || c.Warehouse == "" || !identifier.MatchString(c.Namespace) || load == nil {
		return nil, ErrEvidence
	}
	c.Env = append([]string(nil), c.Env...)
	return &MaintenanceCommand{c: c, load: load, gate: make(chan struct{}, 1)}, nil
}

// NewProjectionArtifactCommand constructs only the exact-key deletion adapter.
// It cannot inspect or execute Iceberg maintenance because it has no table loader.
func NewProjectionArtifactCommand(c MaintenanceCommandConfig) (*MaintenanceCommand, error) {
	if c.Binary == "" || !identifier.MatchString(c.Namespace) {
		return nil, ErrEvidence
	}
	c.Env = append([]string(nil), c.Env...)
	c.ReuseProcess = false
	return &MaintenanceCommand{c: c, gate: make(chan struct{}, 1)}, nil
}

func (m *MaintenanceCommand) Snapshot(ctx context.Context, c jsonprofile.Collection) (MaintenanceBase, error) {
	name, err := tableName(c)
	if err != nil {
		return MaintenanceBase{}, err
	}
	s, err := m.load(ctx, name)
	if err != nil {
		return MaintenanceBase{}, err
	}
	if !validSnapshot(s) || s.SnapshotID <= 0 {
		return MaintenanceBase{}, ErrEvidence
	}
	return MaintenanceBase{s.TableUUID, s.SnapshotID}, nil
}

// InspectMaintenance reads bounded catalog metadata only. File counts are hints:
// the executor independently selects eligible files and binds its actual base.
func (m *MaintenanceCommand) InspectMaintenance(ctx context.Context, c jsonprofile.Collection) (MaintenanceLayout, error) {
	name, err := tableName(c)
	if err != nil {
		return MaintenanceLayout{}, err
	}
	s, err := m.load(ctx, name)
	if err != nil {
		return MaintenanceLayout{}, err
	}
	n, err := strconv.ParseInt(s.maintenanceDataFiles, 10, 64)
	if err != nil || n < 0 || !validSnapshot(s) || s.SnapshotID <= 0 {
		return MaintenanceLayout{}, ErrEvidence
	}
	return MaintenanceLayout{Base: MaintenanceBase{s.TableUUID, s.SnapshotID}, DataFiles: n}, nil
}

type maintenanceOutput struct {
	buffer bytes.Buffer
	limit  int
	first  time.Time
}

// Do not embed bytes.Buffer: its promoted ReadFrom would let io.Copy bypass Write.
func (b *maintenanceOutput) Len() int       { return b.buffer.Len() }
func (b *maintenanceOutput) Bytes() []byte  { return b.buffer.Bytes() }
func (b *maintenanceOutput) String() string { return b.buffer.String() }

func (b *maintenanceOutput) Write(p []byte) (int, error) {
	if b.first.IsZero() {
		b.first = time.Now()
	}
	if len(p) > b.limit-b.Len() {
		return 0, errors.New("maintenance output budget exceeded")
	}
	return b.buffer.Write(p)
}

func (m *MaintenanceCommand) Execute(ctx context.Context, j MaintenanceJob) (MaintenanceOutcome, error) {
	if !j.Spec.valid() || j.Generation <= 0 || len(j.Base.TableUUID) != 36 || j.Base.Snapshot <= 0 || j.Operation == "" {
		return MaintenanceOutcome{}, ErrEvidence
	}
	name, err := tableName(j.Collection)
	if err != nil {
		return MaintenanceOutcome{}, err
	}
	if m.c.ReuseProcess {
		return m.executeSession(ctx, j, name, nil)
	}
	snapshot := strconv.FormatInt(j.Base.Snapshot, 10)
	args := []string{"-catalog", m.c.Catalog, "-warehouse", m.c.Warehouse, "-namespace", m.c.Namespace, "-table", name, "-operation", j.Operation, "-kind", j.Spec.Kind, "-expected-uuid", j.Base.TableUUID, "-expected-snapshot", snapshot, "-report-errors"}
	wantScope := ""
	if j.Spec.Version == 1 && j.Spec.Kind == "data" {
		args = append(args, "-snapshot", snapshot, "-partition-spec", strconv.Itoa(j.Spec.SpecID), "-bucket", strconv.FormatInt(int64(j.Spec.Bucket), 10), "-data-files", "2", "-scoped-commit")
		wantScope = fmt.Sprintf("snapshot=%d;spec=%d;bucket=%d", j.Base.Snapshot, j.Spec.SpecID, j.Spec.Bucket)
	}
	if j.Spec.DataLayout != "" {
		args = append(args, "-data-layout", j.Spec.DataLayout)
	}
	cmd := exec.CommandContext(ctx, m.c.Binary, args...)
	cmd.Env = append([]string(nil), m.c.Env...)
	if err = inheritMutationGuard(cmd); err != nil {
		return MaintenanceOutcome{}, err
	}
	stdout, stderr := &maintenanceOutput{limit: 1 << 20}, &maintenanceOutput{limit: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	started := time.Now()
	err = cmd.Run()
	if m.c.Timing != nil {
		first := time.Duration(0)
		if !stdout.first.IsZero() {
			first = stdout.first.Sub(started)
		}
		m.c.Timing(time.Since(started), first)
	}
	if m.c.Observe != nil {
		m.c.Observe(j, append([]byte(nil), stdout.Bytes()...), err)
	}
	if err != nil {
		return MaintenanceOutcome{}, fmt.Errorf("maintenance unresolved: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return maintenanceResult(j, stdout.Bytes(), wantScope)
}

func (m *MaintenanceCommand) executeWithCommitPermit(ctx context.Context, j MaintenanceJob, permit func(context.Context, string) error) (MaintenanceOutcome, error) {
	name, err := tableName(j.Collection)
	if err != nil {
		return MaintenanceOutcome{}, err
	}
	if permit == nil || !j.Spec.valid() || j.Generation <= 0 || len(j.Base.TableUUID) != 36 || j.Base.Snapshot <= 0 || j.Operation == "" {
		return MaintenanceOutcome{}, ErrEvidence
	}
	return m.executeSession(ctx, j, name, permit)
}

// CompactFieldValue executes the trusted derived-table rewrite profile against
// an exact physical table cut. It intentionally bypasses collection table-name
// derivation: the caller has already fenced the registered field-value shard,
// and this adapter still enforces UUID/snapshot CAS and replay identity in the
// isolated maintenance process.
func (m *MaintenanceCommand) CompactFieldValue(ctx context.Context, table, operation string, generation int64, base TableSnapshot) (MaintenanceOutcome, error) {
	if m == nil || !identifier.MatchString(table) || operation == "" || generation < 1 ||
		!validSnapshot(base) || base.SnapshotID <= 0 {
		return MaintenanceOutcome{}, ErrEvidence
	}
	j := MaintenanceJob{Generation: generation, Operation: operation,
		Spec: MaintenanceSpec{Version: 6, Kind: "data", DataLayout: "postings-sorted-v2"},
		Base: MaintenanceBase{TableUUID: base.TableUUID, Snapshot: base.SnapshotID}}
	if !strings.HasSuffix(table, "_p") {
		j.Spec = MaintenanceSpec{Version: 7, Kind: "data", DataLayout: "occurrences-v1"}
	}
	if m.c.ReuseProcess {
		return m.executeSession(ctx, j, table, nil)
	}
	return m.executePhysical(ctx, j, table)
}

func (m *MaintenanceCommand) executePhysical(ctx context.Context, j MaintenanceJob, table string) (MaintenanceOutcome, error) {
	snapshot := strconv.FormatInt(j.Base.Snapshot, 10)
	args := []string{"-catalog", m.c.Catalog, "-warehouse", m.c.Warehouse, "-namespace", m.c.Namespace,
		"-table", table, "-operation", j.Operation, "-kind", j.Spec.Kind,
		"-expected-uuid", j.Base.TableUUID, "-expected-snapshot", snapshot,
		"-data-layout", j.Spec.DataLayout, "-report-errors"}
	cmd := exec.CommandContext(ctx, m.c.Binary, args...)
	cmd.Env = append([]string(nil), m.c.Env...)
	if err := inheritMutationGuard(cmd); err != nil {
		return MaintenanceOutcome{}, err
	}
	stdout, stderr := &maintenanceOutput{limit: 1 << 20}, &maintenanceOutput{limit: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	started := time.Now()
	err := cmd.Run()
	if m.c.Timing != nil {
		first := time.Duration(0)
		if !stdout.first.IsZero() {
			first = stdout.first.Sub(started)
		}
		m.c.Timing(time.Since(started), first)
	}
	if m.c.Observe != nil {
		m.c.Observe(j, append([]byte(nil), stdout.Bytes()...), err)
	}
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 3 {
			return MaintenanceOutcome{}, errMaintenanceBaseSuperseded
		}
		return MaintenanceOutcome{}, fmt.Errorf("field-value compaction unresolved: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return maintenanceResult(j, stdout.Bytes(), "")
}

func (m *MaintenanceCommand) DeleteProjectionArtifact(ctx context.Context, location string) error {
	request := struct {
		Location string
	}{location}
	wire, err := json.Marshal(request)
	if err != nil || len(wire) > 16<<10 || location == "" {
		return ErrEvidence
	}
	select {
	case m.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-m.gate }()
	if m.closed {
		return errors.New("maintenance executor closed")
	}
	cmd := exec.CommandContext(ctx, m.c.Binary, "-projection-object-delete")
	cmd.Env = append([]string(nil), m.c.Env...)
	if err = inheritMutationGuard(cmd); err != nil {
		return err
	}
	cmd.Stdin = bytes.NewReader(wire)
	stdout, stderr := &maintenanceOutput{limit: 16 << 10}, &maintenanceOutput{limit: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err = cmd.Run(); err != nil {
		return fmt.Errorf("projection artifact delete unresolved: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var response struct {
		Location string
	}
	if json.Unmarshal(stdout.Bytes(), &response) != nil || response.Location != location {
		return ErrEvidence
	}
	return nil
}

func maintenanceResult(j MaintenanceJob, b []byte, wantScope string) (MaintenanceOutcome, error) {
	var r struct {
		Kind, Operation, Scope, DataLayout string
		Before, After                      int64
		Noop, Replayed                     bool
		RemovedDataFiles, AddedDataFiles   int
		InputBytes, OutputBytes            int64
	}
	if json.Unmarshal(b, &r) != nil {
		return MaintenanceOutcome{}, fmt.Errorf("%w: maintenance result encoding", ErrEvidence)
	}
	if r.Kind != j.Spec.Kind || r.Operation != j.Operation || r.Scope != wantScope || r.DataLayout != j.Spec.DataLayout || r.Noop && r.Replayed {
		return MaintenanceOutcome{}, fmt.Errorf("%w: maintenance result binding", ErrEvidence)
	}
	if !r.Replayed && r.Before != j.Base.Snapshot {
		return MaintenanceOutcome{}, fmt.Errorf("%w: maintenance base binding", ErrEvidence)
	}
	if r.Noop {
		r.After = r.Before
	}
	if r.After <= 0 || r.Noop != (r.After == j.Base.Snapshot) {
		return MaintenanceOutcome{}, fmt.Errorf("%w: maintenance outcome binding", ErrEvidence)
	}
	if r.RemovedDataFiles < 0 || r.AddedDataFiles < 0 || r.InputBytes < 0 || r.OutputBytes < 0 ||
		r.Noop && (r.RemovedDataFiles != 0 || r.AddedDataFiles != 0 || r.InputBytes != 0 || r.OutputBytes != 0) {
		return MaintenanceOutcome{}, fmt.Errorf("%w: maintenance metric binding", ErrEvidence)
	}
	return MaintenanceOutcome{Snapshot: r.After, Noop: r.Noop,
		RemovedDataFiles: r.RemovedDataFiles, AddedDataFiles: r.AddedDataFiles,
		InputBytes: r.InputBytes, OutputBytes: r.OutputBytes}, nil
}
