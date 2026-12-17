// runtime-qualify runs on the HOST, not inside the potentially stalled VM.
// It uses only the Go standard library and Docker CLI already in the project.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type profile struct {
	Context, Mode, Image                 string
	Workers, Cycles, Threads, GoMaxProcs int
	Timeout                              time.Duration
	Disposable                           bool
}
type runtimeInfo struct{ ID, ServerVersion, KernelVersion, OperatingSystem, Architecture string }
type report struct {
	Version      int         `json:"version"`
	Started      string      `json:"started_utc"`
	Profile      profile     `json:"profile"`
	Runtime      runtimeInfo `json:"runtime"`
	ImageID      string      `json:"image_id,omitempty"`
	Container    string      `json:"container,omitempty"`
	Status       string      `json:"status"`
	Reason       string      `json:"reason,omitempty"`
	ExitCode     int         `json:"exit_code"`
	TimedOut     bool        `json:"timed_out"`
	LogTruncated bool        `json:"log_truncated"`
	Log          string      `json:"log"`
	Cleanup      string      `json:"cleanup"`
	ElapsedMS    int64       `json:"elapsed_ms"`
}

// Docker may copy stderr/stdout concurrently. Never let output growth consume
// arbitrary host memory, even if the VM cannot be stopped.
type cappedLog struct {
	mu        sync.Mutex
	b         bytes.Buffer
	limit     int
	truncated bool
}

func (w *cappedLog) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := len(p)
	k := min(n, w.limit-w.b.Len())
	w.b.Write(p[:k])
	w.truncated = w.truncated || k < n
	return n, nil
}

func (p profile) validate() error {
	if p.Context == "" || p.Image == "" || strings.HasPrefix(p.Context, "-") || strings.HasPrefix(p.Image, "-") {
		return errors.New("explicit context and existing image required")
	}
	if p.Mode != "process" && p.Mode != "engine" && p.Mode != "extensions" && !p.suite() {
		return errors.New("invalid mode")
	}
	if p.Workers < 1 || p.Workers > 4 || p.Cycles < 1 || p.Cycles > 100 || p.Threads < 1 || p.Threads > 2 || p.GoMaxProcs < 1 || p.GoMaxProcs > 4 || p.Timeout < time.Second || p.Timeout > 10*time.Minute {
		return errors.New("profile exceeds diagnostic bounds")
	}
	if p.suite() && (p.Workers != 4 || p.Cycles != 1 || p.Threads != 2 || p.GoMaxProcs != 4) {
		return errors.New("suite modes use fixed test profiles; require workers=4 cycles=1 threads=2 gomaxprocs=4")
	}
	return nil
}

func (p profile) suite() bool {
	if p.Mode == "segment-rebase" || p.Mode == "segment-load" || p.Mode == "segment-load-control" || p.Mode == "segment-growth" || p.Mode == "segment-gc" || p.Mode == "segment-scan" || p.Mode == "segment-prune" {
		return true
	}
	if p.Mode == "scale-locator" || p.Mode == "scale-locator-mixed" || p.Mode == "scale-index-ranges" || p.Mode == "scale-index-skew" || p.Mode == "scale-index-fresh" || p.Mode == "scale-batch-curve" || p.Mode == "scale-append-overlay" {
		return true
	}
	if p.Mode == "scale-concurrent" || p.Mode == "scale-capacity" || p.Mode == "scale-selective" || p.Mode == "scale-selective-mixed" || p.Mode == "scale-selective-routing" {
		return true
	}
	return p.Mode == "guarded" || p.Mode == "core" || p.Mode == "faults" || p.Mode == "sustained" || p.Mode == "sustained-smoke" || p.Mode == "sustained-compaction" || p.Mode == "churn" || p.Mode == "scale" || p.Mode == "scale-smoke" || p.Mode == "scale-live"
}

func (p profile) completionMarker() string {
	switch p.Mode {
	case "segment-growth":
		return "SEGMENT_GROWTH_COMPLETE"
	case "segment-prune":
		return "SEGMENT_PRUNE_COMPLETE"
	case "segment-scan":
		return "SEGMENT_SCAN_COMPLETE"
	case "segment-load", "segment-load-control":
		return "SEGMENT_LOAD_COMPLETE"
	case "segment-gc":
		return "SEGMENT_GC_COMPLETE"
	case "segment-rebase":
		return "SEGMENT_REBASE_COMPLETE"
	case "scale-append-overlay":
		return "APPEND_OVERLAY_COMPLETE"
	case "scale-batch-curve":
		return "BATCH_CURVE_COMPLETE"
	case "scale-index-skew", "scale-index-fresh":
		return "INDEX_SKEW_COMPLETE"
	case "scale-index-ranges":
		return "INDEX_RANGES_COMPLETE"
	case "scale-locator-mixed":
		return "LOCATED_MIXED_COMPLETE"
	case "scale-locator":
		return "LOCATOR_COMPLETE"
	case "scale-selective-routing":
		return "SELECTIVE_ROUTING_COMPLETE"
	case "scale-selective-mixed":
		return "SELECTIVE_MIXED_COMPLETE"
	case "scale-selective":
		return "SELECTIVE_COMPLETE"
	case "scale-capacity":
		return "CAPACITY_COMPLETE"
	case "scale-concurrent":
		return "CARDINAL_COMPLETE"
	case "scale", "scale-smoke", "scale-live":
		return "SCALE_COMPLETE"
	case "churn":
		return "PUBLICATION_CHURN_COMPLETE"
	case "sustained", "sustained-smoke", "sustained-compaction":
		return "SUSTAINED_COMPLETE"
	case "core":
		return "--- PASS: TestLakeProcessIsolation"
	case "guarded", "faults":
		return "--- PASS: TestAuthorityReaderGuardDedicatedWorker"
	default:
		return "RUNTIME_PROBE_COMPLETE"
	}
}

func runtimeGate(p profile, r runtimeInfo) error {
	if r.ID == "" || r.KernelVersion == "" {
		return errors.New("incomplete runtime identity")
	}
	if p.Mode == "process" {
		return nil
	} // No native engine or extension is opened.
	if !p.Disposable {
		return errors.New("native probes require an explicitly disposable runtime")
	}
	if strings.Contains(r.KernelVersion, "6.10.14-linuxkit") {
		return errors.New("known VM-stalling kernel is blocked for native probes; use another disposable runtime")
	}
	return nil
}

func docker(ctx context.Context, p profile, w io.Writer, args ...string) error {
	cmd := exec.CommandContext(ctx, "docker", append([]string{"--context", p.Context}, args...)...)
	if p.Mode == "scale-live" {
		cmd.Env = append(os.Environ(), "SCALE_PROBE_IMAGE="+p.Image)
	}
	cmd.Stdout, cmd.Stderr = w, w
	cmd.WaitDelay = time.Second
	return cmd.Run()
}

func readDocker(p profile, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	w := &cappedLog{limit: 64 << 10}
	err := docker(ctx, p, w, args...)
	if w.truncated {
		return nil, errors.New("runtime metadata overflow")
	}
	return w.b.Bytes(), err
}

func run(p profile) (r report) {
	start := time.Now()
	r = report{Version: 1, Started: start.UTC().Format(time.RFC3339), Profile: p, Status: "blocked", ExitCode: -1, Cleanup: "nothing started"}
	defer func() { r.ElapsedMS = time.Since(start).Milliseconds() }()
	if err := p.validate(); err != nil {
		r.Reason = err.Error()
		return r
	}
	body, err := readDocker(p, "info", "--format", `{"ID":{{json .ID}},"ServerVersion":{{json .ServerVersion}},"KernelVersion":{{json .KernelVersion}},"OperatingSystem":{{json .OperatingSystem}},"Architecture":{{json .Architecture}}}`)
	if err != nil || json.Unmarshal(body, &r.Runtime) != nil {
		r.Reason = "cannot read Docker runtime identity"
		return r
	}
	if err = runtimeGate(p, r.Runtime); err != nil {
		r.Reason = err.Error()
		return r
	}
	body, err = readDocker(p, "image", "inspect", p.Image, "--format", "{{.Id}}")
	if err != nil {
		r.Reason = "image unavailable; runner never builds or pulls implicitly"
		return r
	}
	r.ImageID = strings.TrimSpace(string(body))
	if !strings.HasPrefix(r.ImageID, "sha256:") {
		r.Reason = "unresolved image digest"
		return r
	}
	r.Container = fmt.Sprintf("json-runtime-probe-%d", time.Now().UnixNano())
	args := []string{"run", "--name", r.Container, "--label", "json-storage.runtime-probe=true", "--init", "--cpus", "4", "--memory", "2g", "--pids-limit", "256",
		"-e", "ARCHITECTURE_PROBE=1", "-e", fmt.Sprintf("GOMAXPROCS=%d", p.GoMaxProcs)}
	if p.suite() {
		if p.Mode == "segment-growth" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_SKEW=1", "-e", "ARCHITECTURE_SEGMENT_GROWTH=1")
		}
		if p.Mode == "segment-load-control" {
			args = append(args, "-e", "ARCHITECTURE_SEGMENT_UNPRUNED=1")
		}
		if p.Mode == "segment-prune" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_SKEW=1", "-e", "ARCHITECTURE_SEGMENT_PRUNE=1")
		}
		if p.Mode == "segment-scan" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_SKEW=1", "-e", "ARCHITECTURE_SEGMENT_SCAN=1")
		}
		if p.Mode == "segment-load" || p.Mode == "segment-load-control" || p.Mode == "segment-gc" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_SKEW=1")
			if p.Mode == "segment-load" || p.Mode == "segment-load-control" {
				args = append(args, "-e", "ARCHITECTURE_SEGMENT_LOAD=1")
			} else {
				args = append(args, "-e", "ARCHITECTURE_SEGMENT_GC=1")
			}
		}
		if p.Mode == "segment-rebase" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_SKEW=1", "-e", "ARCHITECTURE_SEGMENT_REBASE=1")
		}
		if p.Mode == "scale-index-skew" || p.Mode == "scale-index-fresh" || p.Mode == "scale-batch-curve" || p.Mode == "scale-append-overlay" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_SKEW=1")
		}
		if p.Mode == "scale-index-fresh" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_FRESH=1")
		}
		if p.Mode == "scale-batch-curve" {
			args = append(args, "-e", "ARCHITECTURE_BATCH_CURVE=1")
		}
		if p.Mode == "scale-append-overlay" {
			args = append(args, "-e", "ARCHITECTURE_APPEND_OVERLAY=1")
		}
		if p.Mode == "scale-index-ranges" {
			args = append(args, "-e", "ARCHITECTURE_INDEX_RANGES=1", "-e", "ARCHITECTURE_SCALE_LOCATOR_MIXED=1")
		}
		if p.Mode == "scale-locator-mixed" {
			args = append(args, "-e", "ARCHITECTURE_SCALE_LOCATOR_MIXED=1")
		}
		if p.Mode == "scale-locator" {
			args = append(args, "-e", "ARCHITECTURE_SCALE_LOCATOR=1")
		}
		if p.Mode == "scale-selective" || p.Mode == "scale-selective-mixed" || p.Mode == "scale-selective-routing" {
			args = append(args, "-e", "ARCHITECTURE_SCALE_SELECTIVE=1")
			if p.Mode == "scale-selective-mixed" || p.Mode == "scale-selective-routing" {
				args = append(args, "-e", "ARCHITECTURE_SELECTIVE_MIXED=1")
			}
			if p.Mode == "scale-selective-routing" {
				args = append(args, "-e", "ARCHITECTURE_SELECTIVE_ROUTING=1")
			}
		}
		if p.Mode == "scale-capacity" {
			args = append(args, "-e", "ARCHITECTURE_SCALE_CAPACITY=1", "-e", "SCALE_CAPACITY_BINDING="+os.Getenv("SCALE_CAPACITY_BINDING"))
		}
		if p.Mode == "scale-concurrent" {
			args = append(args, "-e", "ARCHITECTURE_SCALE_CONCURRENT=1")
		}
		// Dependencies must already exist on the chosen daemon. Never start or
		// migrate a database, create buckets, or print secrets implicitly here.
		if p.Mode == "scale" || p.Mode == "scale-smoke" {
			args = append(args, "-e", "ARCHITECTURE_SCALE=1")
			if p.Mode == "scale" {
				args = append(args, "-e", "SCALE_PROFILE=large")
			}
		}
		if p.Mode == "churn" {
			args = append(args, "-e", "ARCHITECTURE_PUBLICATION_CHURN=1")
		}
		if p.Mode == "sustained" || p.Mode == "sustained-smoke" || p.Mode == "sustained-compaction" {
			selected := "sustained"
			if p.Mode == "sustained-smoke" {
				selected = "smoke"
			}
			if p.Mode == "sustained-compaction" {
				args = append(args, "-e", "ARCHITECTURE_AUTO_COMPACTION=1")
			}
			args = append(args, "-e", "ARCHITECTURE_SUSTAINED_LOAD=1", "-e", "PROBE_SUSTAINED_PROFILE="+selected)
		}
		args = append(args, "--network", "json-storage-architecture_default", "-e", "PROBE_PG_DSN=host=postgres port=5432 dbname=architecture user=probe password=local-probe-only", "-e", "PROBE_S3_ENDPOINT=minio:9000", "-e", "PROBE_S3_KEY=architecture-probe", "-e", "PROBE_S3_SECRET=local-probe-only", r.ImageID, "-test.v")
		switch p.Mode {
		case "segment-growth":
			args = append(args, "-test.run=^TestSegmentGrowthNative$", "-test.timeout=500s")
		case "segment-prune":
			args = append(args, "-test.run=^TestSegmentPruningNative$", "-test.timeout=500s")
		case "segment-scan":
			args = append(args, "-test.run=^TestSegmentScanNative$", "-test.timeout=500s")
		case "segment-load", "segment-load-control":
			args = append(args, "-test.run=^TestSegmentLoadNative$", "-test.timeout=500s")
		case "segment-gc":
			args = append(args, "-test.run=^TestSegmentGCNative$", "-test.timeout=500s")
		case "segment-rebase":
			args = append(args, "-test.run=^TestSegmentLifecycleNative$", "-test.timeout=500s")
		case "scale-index-skew", "scale-index-fresh", "scale-batch-curve", "scale-append-overlay":
			args = append(args, "-test.run=^TestScaleIndexSkew$", "-test.timeout=500s")
		case "scale-index-ranges":
			args = append(args, "-test.run=^TestScaleIndexRanges$", "-test.timeout=500s")
		case "scale-locator-mixed":
			args = append(args, "-test.run=^TestScaleLocatorMixed$", "-test.timeout=500s")
		case "scale-locator":
			args = append(args, "-test.run=^TestScaleLocator$", "-test.timeout=500s")
		case "scale-selective", "scale-selective-mixed", "scale-selective-routing":
			args = append(args, "-test.run=^TestScaleSelective$", "-test.timeout=500s")
		case "scale-capacity":
			args = append(args, "-test.run=^TestScale(Capacity|SemiJoinRegression)$", "-test.timeout=500s")
		case "scale-concurrent":
			args = append(args, "-test.run=^TestScaleConcurrent$", "-test.timeout=500s")
		case "scale", "scale-smoke":
			args = append(args, "-test.run=^TestScaleAccuracy$", "-test.timeout=500s")
		case "churn":
			args = append(args, "-test.run=^TestPublicationChurn$", "-test.timeout=120s")
		case "sustained", "sustained-smoke", "sustained-compaction":
			args = append(args, "-test.run=^TestSustainedWorkload$", "-test.timeout=200s")
		case "core":
			args = append(args, "-test.run=^Test(LakeProcessIsolation|Authority)", "-test.skip=^TestAuthority(ReaderGuard|GuardReaderProcess)", "-test.timeout=240s")
		case "faults":
			args = append(args, "-test.run=^TestAuthority(ReaderGuard|GuardReaderProcess)", "-test.timeout=120s")
		default:
			args = append(args, "-test.run=^TestAuthorityReaderGuardDedicatedWorker$", "-test.timeout=90s")
		}
	} else {
		args = append(args, "--network", "none", "-e", "ARCHITECTURE_RUNTIME_PROBE=1", "-e", "PROBE_RUNTIME_MODE="+p.Mode, "-e", fmt.Sprintf("PROBE_RUNTIME_WORKERS=%d", p.Workers), "-e", fmt.Sprintf("PROBE_RUNTIME_CYCLES=%d", p.Cycles), "-e", fmt.Sprintf("PROBE_RUNTIME_THREADS=%d", p.Threads), r.ImageID, "-test.run=^TestRuntimeProbe$", "-test.v", "-test.timeout=150s")
	}
	if p.Mode == "scale-live" {
		// Compose reads only the selected model settings from the existing .env;
		// values never enter command arguments or the evidence report. The exact
		// already-resolved image is pinned, and dependencies are not modified.
		args = []string{"compose", "--env-file", ".env", "-f", "tests/architecture/compose.yaml", "-f", "tests/architecture/compose.scale-model.yaml", "run", "--no-deps", "--name", r.Container, "--label", "json-storage.runtime-probe=true", "-T", "probe"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.Timeout)
	log := &cappedLog{limit: 4 << 20}
	execution := p
	execution.Image = r.ImageID
	err = docker(ctx, execution, log, args...)
	r.TimedOut = errors.Is(ctx.Err(), context.DeadlineExceeded)
	cancel()
	r.Log, r.LogTruncated = log.b.String(), log.truncated
	r.Status = "failed"
	if err == nil {
		r.ExitCode = 0
	} else {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			r.ExitCode = exit.ExitCode()
		}
	}
	if r.TimedOut {
		r.Reason = "host deadline expired; Docker client stopped, VM/container termination not implied"
	} else if err != nil {
		r.Reason = "probe failed"
	} else if log.truncated {
		r.Reason = "incomplete evidence: log cap exceeded"
	} else if !strings.Contains(r.Log, p.completionMarker()) {
		r.Reason = "completion marker missing"
	} else {
		r.Status = "passed"
	}
	// Remove only this uniquely named, labeled, disposable container. No volumes
	// are attached by the reduction modes; guarded-mode fixtures are retained.
	if label, inspectErr := readDocker(p, "inspect", "--format", "{{index .Config.Labels \"json-storage.runtime-probe\"}}", r.Container); inspectErr == nil && strings.TrimSpace(string(label)) == "true" {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		cleanupLog := &cappedLog{limit: 16 << 10}
		cleanupErr := docker(cleanupCtx, p, cleanupLog, "rm", "--force", r.Container)
		stop()
		if cleanupErr != nil {
			r.Cleanup = "termination/removal unconfirmed; runtime recovery may be required"
			r.Status = "failed"
		} else {
			r.Cleanup = "probe container removed; data volumes untouched"
		}
	} else {
		r.Cleanup = "container ownership unverified; removal refused, termination unconfirmed"
		r.Status = "failed"
	}
	return r
}

func main() {
	p := profile{}
	flag.StringVar(&p.Context, "context", "", "explicit Docker context; never changes active context")
	flag.StringVar(&p.Mode, "mode", "process", "process, engine, extensions, guarded, core, faults, sustained-smoke, sustained, sustained-compaction, churn, scale-smoke, scale, scale-concurrent, scale-capacity, scale-selective, scale-selective-mixed, scale-selective-routing, scale-locator, scale-locator-mixed, scale-index-ranges, scale-index-skew, scale-index-fresh, scale-batch-curve, scale-append-overlay, segment-rebase, segment-load, segment-load-control, segment-growth, segment-gc, segment-scan, segment-prune, scale-live (paid model calls)")
	flag.StringVar(&p.Image, "image", "json-storage-architecture-probe", "existing probe image")
	flag.IntVar(&p.Workers, "workers", 1, "simultaneous workers (1-4)")
	flag.IntVar(&p.Cycles, "cycles", 1, "repeated cycles (1-100)")
	flag.IntVar(&p.Threads, "threads", 2, "native threads per engine (1-2)")
	flag.IntVar(&p.GoMaxProcs, "gomaxprocs", 4, "Go scheduler limit (1-4)")
	flag.DurationVar(&p.Timeout, "timeout", 2*time.Minute, "independent host deadline")
	flag.BoolVar(&p.Disposable, "disposable", false, "operator confirms runtime can be lost/restarted")
	output := flag.String("output", "", "new evidence JSON file (will not overwrite)")
	flag.Parse()
	if *output == "" {
		fmt.Fprintln(os.Stderr, "-output is required")
		os.Exit(2)
	}
	// Reserve the evidence path BEFORE starting any external work. O_EXCL also
	// protects an existing file/symlink from accidental replacement.
	f, err := os.OpenFile(filepath.Clean(*output), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot create new evidence file")
		os.Exit(2)
	}
	r := run(p)
	err = json.NewEncoder(f).Encode(r)
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		fmt.Fprintln(os.Stderr, "cannot save qualification evidence")
		os.Exit(2)
	}
	fmt.Printf("%s: %s\n", r.Status, r.Reason)
	if r.Status != "passed" {
		os.Exit(1)
	}
}
