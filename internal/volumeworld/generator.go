package volumeworld

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/klauspost/compress/zstd"
)

type FileEntry struct {
	Path         string `json:"path"`
	Kind         string `json:"kind"`
	Source       string `json:"source,omitempty"`
	Step         int    `json:"step,omitempty"`
	Shard        int64  `json:"shard"`
	FirstIndex   int64  `json:"first_index"`
	LastIndex    int64  `json:"last_index"`
	Records      int64  `json:"records"`
	LogicalBytes int64  `json:"logical_bytes,omitempty"`
	FileBytes    int64  `json:"file_bytes"`
	SHA256       string `json:"sha256"`
}

type Summary struct {
	SourceObjects      int64 `json:"source_objects"`
	ChangeOperations   int64 `json:"change_operations"`
	LogicalSourceBytes int64 `json:"logical_source_bytes"`
	CompressedBytes    int64 `json:"compressed_source_bytes"`
	OracleRows         int64 `json:"oracle_rows"`
	OracleBytes        int64 `json:"oracle_bytes"`
}

type Manifest struct {
	ManifestVersion int               `json:"manifest_version"`
	Generator       string            `json:"generator"`
	ConfigDigest    string            `json:"config_digest"`
	Config          Config            `json:"config"`
	PayloadEncoding string            `json:"payload_encoding"`
	Files           []FileEntry       `json:"files"`
	Summary         Summary           `json:"summary"`
	RoundTrip       map[string]bool   `json:"round_trip_sources"`
	SourceSplits    map[string]string `json:"source_splits"`
	Questions       []Question        `json:"questions"`
}

type Result struct {
	Directory string
	Manifest  Manifest
	Cached    bool
}

type generationTask struct {
	kind, source       string
	step               int
	shard, first, last int64
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.n += int64(n)
	return n, err
}

func Generate(ctx context.Context, c Config, options RunOptions) (Result, error) {
	if err := c.Validate(); err != nil {
		return Result{}, err
	}
	o, err := NormalizeRunOptions(options)
	if err != nil {
		return Result{}, err
	}
	digest, err := c.Digest()
	if err != nil {
		return Result{}, err
	}
	if err := os.MkdirAll(o.Root, 0o755); err != nil {
		return Result{}, err
	}
	dir := filepath.Join(o.Root, "vg-"+digest[:16])
	if manifest, ok := validCache(dir, digest, o.VerifyCache); ok {
		return Result{Directory: dir, Manifest: manifest, Cached: true}, nil
	}
	stage, err := os.MkdirTemp(o.Root, ".vg-"+digest[:16]+".tmp-")
	if err != nil {
		return Result{}, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(stage)
		}
	}()

	tasks := buildTasks(c)
	entries, err := runTasks(ctx, c, stage, o.Workers, tasks, o.Progress)
	if err != nil {
		return Result{}, err
	}
	roundTrip := make(map[string]bool, len(c.Sources))
	for _, source := range c.Sources {
		record, renderErr := Render(c, source, 0, 0)
		if renderErr != nil {
			return Result{}, renderErr
		}
		if renderErr = RoundTripCheck(c, source, 0, record.Raw); renderErr != nil {
			return Result{}, renderErr
		}
		roundTrip[source] = true
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	manifest := Manifest{
		ManifestVersion: 1, Generator: GeneratorVersion, ConfigDigest: digest,
		Config: c.canonical(), PayloadEncoding: "zstd-jsonl-envelope-v1",
		Files: entries, RoundTrip: roundTrip, SourceSplits: sourceSplits(c.Sources), Questions: Questions(c),
	}
	for _, entry := range entries {
		switch entry.Kind {
		case "source":
			manifest.Summary.SourceObjects += entry.Records
			manifest.Summary.LogicalSourceBytes += entry.LogicalBytes
			manifest.Summary.CompressedBytes += entry.FileBytes
		case "change":
			manifest.Summary.ChangeOperations += entry.Records
		case "oracle":
			manifest.Summary.OracleRows += entry.Records
			manifest.Summary.OracleBytes += entry.FileBytes
		}
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return Result{}, err
	}
	body = append(body, '\n')
	if err = os.WriteFile(filepath.Join(stage, "manifest.json"), body, 0o644); err != nil {
		return Result{}, err
	}
	if err = writeQuestions(stage, manifest.Questions); err != nil {
		return Result{}, err
	}
	if err = os.Rename(stage, dir); err != nil {
		if existing, ok := validCache(dir, digest, o.VerifyCache); ok {
			return Result{Directory: dir, Manifest: existing, Cached: true}, nil
		}
		return Result{}, fmt.Errorf("publish generated world: %w", err)
	}
	keep = true
	return Result{Directory: dir, Manifest: manifest}, nil
}

func buildTasks(c Config) []generationTask {
	var tasks []generationTask
	for _, source := range c.Sources {
		count := c.SourceCount(source)
		for first, shard := int64(0), int64(0); first < count; first, shard = first+c.ShardRecords, shard+1 {
			tasks = append(tasks, generationTask{kind: "source", source: source, shard: shard, first: first, last: min(count, first+c.ShardRecords)})
			for step := 1; step <= c.ChangeSteps; step++ {
				tasks = append(tasks, generationTask{kind: "change", source: source, step: step, shard: shard, first: first, last: min(count, first+c.ShardRecords)})
			}
		}
	}
	for _, table := range oracleTables(c) {
		for first, shard := int64(0), int64(0); first < table.rows; first, shard = first+c.ShardRecords, shard+1 {
			tasks = append(tasks, generationTask{kind: "oracle", source: table.name, shard: shard, first: first, last: min(table.rows, first+c.ShardRecords)})
		}
	}
	return tasks
}

func runTasks(ctx context.Context, c Config, root string, workers int, tasks []generationTask, progress func(Progress)) ([]FileEntry, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	work := make(chan generationTask)
	results := make(chan FileEntry, workers)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range work {
				entry, err := runTask(ctx, c, root, task)
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					cancel()
					return
				}
				select {
				case results <- entry:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	go func() {
		defer close(work)
		for _, task := range tasks {
			select {
			case work <- task:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() { wg.Wait(); close(results) }()
	entries := make([]FileEntry, 0, len(tasks))
	var records, fileBytes int64
	for entry := range results {
		entries = append(entries, entry)
		records += entry.Records
		fileBytes += entry.FileBytes
		if progress != nil {
			progress(Progress{Completed: len(entries), Total: len(tasks), Records: records, FileBytes: fileBytes})
		}
	}
	select {
	case err := <-errCh:
		return nil, err
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(entries) != len(tasks) {
		return nil, fmt.Errorf("generated %d of %d shards", len(entries), len(tasks))
	}
	return entries, nil
}

func runTask(ctx context.Context, c Config, root string, task generationTask) (FileEntry, error) {
	if task.kind == "oracle" {
		return writeOracleShard(ctx, c, root, task)
	}
	rel := filepath.Join("records", task.source, fmt.Sprintf("part-%06d.jsonl.zst", task.shard))
	if task.kind == "change" {
		rel = filepath.Join("changes", fmt.Sprintf("step-%02d", task.step), task.source, fmt.Sprintf("part-%06d.jsonl.zst", task.shard))
	}
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return FileEntry{}, err
	}
	f, err := os.Create(path)
	if err != nil {
		return FileEntry{}, err
	}
	h := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(f, h)}
	zw, err := zstd.NewWriter(cw, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(true))
	if err != nil {
		_ = f.Close()
		return FileEntry{}, err
	}
	bw := bufio.NewWriterSize(zw, 256<<10)
	var records, logical int64
	for _, index := range taskIndexes(task) {
		if err := ctx.Err(); err != nil {
			_ = f.Close()
			return FileEntry{}, err
		}
		deleteOp := task.kind == "change" && index%101 == int64(task.step-1)%101
		var line []byte
		if deleteOp {
			base, renderErr := Render(c, task.source, index, 0)
			if renderErr != nil {
				return FileEntry{}, renderErr
			}
			line, err = json.Marshal(map[string]any{"id": base.RecordID, "op": "delete", "step": task.step})
		} else {
			record, renderErr := Render(c, task.source, index, task.step)
			if renderErr != nil {
				return FileEntry{}, renderErr
			}
			op := "put"
			if task.kind == "change" {
				op = "replace"
			}
			line = make([]byte, 0, len(record.Raw)+128)
			line = append(line, `{"id":`...)
			id, _ := json.Marshal(record.RecordID)
			line = append(line, id...)
			line = append(line, `,"op":"`...)
			line = append(line, op...)
			line = append(line, `","raw":`...)
			line = append(line, record.Raw...)
			line = append(line, '}')
		}
		if err != nil {
			return FileEntry{}, err
		}
		line = append(line, '\n')
		n, writeErr := bw.Write(line)
		logical += int64(n)
		records++
		if writeErr != nil {
			return FileEntry{}, writeErr
		}
	}
	if err = errors.Join(bw.Flush(), zw.Close(), f.Close()); err != nil {
		return FileEntry{}, err
	}
	return FileEntry{Path: filepath.ToSlash(rel), Kind: task.kind, Source: task.source, Step: task.step, Shard: task.shard, FirstIndex: task.first, LastIndex: task.last - 1, Records: records, LogicalBytes: logical, FileBytes: cw.n, SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}

func taskIndexes(task generationTask) []int64 {
	if task.kind != "change" {
		result := make([]int64, task.last-task.first)
		for i := range result {
			result[i] = task.first + int64(i)
		}
		return result
	}
	selected := make(map[int64]struct{}, (task.last-task.first)/15)
	for _, modulus := range []int64{20, 101} {
		remainder := int64(task.step-1) % modulus
		first := task.first + (remainder-task.first%modulus+modulus)%modulus
		for index := first; index < task.last; index += modulus {
			selected[index] = struct{}{}
		}
	}
	result := make([]int64, 0, len(selected))
	for index := range selected {
		result = append(result, index)
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

func validCache(dir, digest string, verify bool) (Manifest, bool) {
	body, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return Manifest{}, false
	}
	var manifest Manifest
	if json.Unmarshal(body, &manifest) != nil || manifest.Generator != GeneratorVersion || manifest.ConfigDigest != digest {
		return Manifest{}, false
	}
	for _, entry := range manifest.Files {
		path := filepath.Join(dir, filepath.FromSlash(entry.Path))
		info, statErr := os.Stat(path)
		if statErr != nil || !info.Mode().IsRegular() || info.Size() != entry.FileBytes {
			return Manifest{}, false
		}
		if verify {
			f, openErr := os.Open(path)
			if openErr != nil {
				return Manifest{}, false
			}
			h := sha256.New()
			_, copyErr := io.Copy(h, f)
			closeErr := f.Close()
			if copyErr != nil || closeErr != nil || hex.EncodeToString(h.Sum(nil)) != entry.SHA256 {
				return Manifest{}, false
			}
		}
	}
	return manifest, true
}

func LoadManifest(dir string) (Manifest, error) {
	body, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	if err = json.Unmarshal(body, &manifest); err != nil {
		return Manifest{}, err
	}
	if manifest.Generator != GeneratorVersion {
		return Manifest{}, fmt.Errorf("unsupported manifest generator %q", manifest.Generator)
	}
	return manifest, nil
}

func writeQuestions(root string, questions []Question) error {
	if err := os.MkdirAll(filepath.Join(root, "oracle"), 0o755); err != nil {
		return err
	}
	body, err := json.MarshalIndent(questions, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	return os.WriteFile(filepath.Join(root, "oracle", "questions.json"), body, 0o644)
}
