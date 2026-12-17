package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"jsonstorage/tests/distributed"
)

func main() {
	output := flag.String("output", "", "new measurement report path (never overwritten)")
	sourceReport := flag.String("source-report", "", "successful fileplane soak report for fileplane-layout (read-only)")
	disposable := flag.Bool("disposable", false, "authorize isolated local qualification writes")
	mode := flag.String("mode", "capabilities", "capabilities, recovery, receipts, cohort-recovery (restarts isolated engines), pruning, routing, native-scan, cohort, cohort-capacity, cohort-soak, fileplane-smoke, fileplane-soak, fileplane-layout, fileplane-maintenance, fileplane-native-maintenance, fileplane-maintenance-adoption, fileplane-partition-rebuild, fileplane-lifecycle, fileplane-mixed-smoke, fileplane-mixed-soak, fileplane-routed, fileplane-split, fileplane-collections, fileplane-profile-jobs, fileplane-profile-units, fileplane-profile-load, fileplane-ingest-growth, fileplane-admission, fileplane-catalog, fileplane-relational, fileplane-relational-model, fileplane-relational-projected, fileplane-projected-growth, fileplane-federated, fileplane-ownership, fileplane-migration, fileplane-activation, fileplane-migration-growth, or fileplane-profile")
	child := flag.String("recovery-child", "", "internal isolated fault child domain")
	fault := flag.String("fault", "", "internal fault injection mode")
	flag.Parse()
	if *disposable && *child != "" {
		os.Exit(distributed.RecoveryChild(*child, *fault))
	}
	if *mode != "capabilities" && *mode != "recovery" && *mode != "receipts" && *mode != "pruning" && *mode != "routing" && *mode != "native-scan" && *mode != "cohort" && *mode != "cohort-capacity" && *mode != "cohort-recovery" && *mode != "cohort-soak" && *mode != "fileplane-smoke" && *mode != "fileplane-soak" && *mode != "fileplane-layout" && *mode != "fileplane-maintenance" && *mode != "fileplane-native-maintenance" && *mode != "fileplane-maintenance-adoption" && *mode != "fileplane-partition-rebuild" && *mode != "fileplane-lifecycle" && *mode != "fileplane-mixed-smoke" && *mode != "fileplane-mixed-soak" && *mode != "fileplane-routed" && *mode != "fileplane-split" && *mode != "fileplane-profile" && *mode != "fileplane-collections" && *mode != "fileplane-profile-jobs" && *mode != "fileplane-admission" && *mode != "fileplane-catalog" {
		if *mode != "fileplane-ingest-growth" && *mode != "fileplane-profile-units" && *mode != "fileplane-relational" && *mode != "fileplane-relational-model" && *mode != "fileplane-relational-projected" && *mode != "fileplane-projected-growth" && *mode != "fileplane-federated" && *mode != "fileplane-ownership" && *mode != "fileplane-migration" && *mode != "fileplane-activation" && *mode != "fileplane-migration-growth" && *mode != "fileplane-profile-load" {
			fmt.Fprintln(os.Stderr, "unsupported qualification mode")
			os.Exit(2)
		}
	}
	if !*disposable || *output == "" {
		fmt.Fprintln(os.Stderr, "require -disposable and an unused -output path")
		os.Exit(2)
	}
	f, err := os.OpenFile(*output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	timeout := 8 * time.Minute
	if *mode == "pruning" || *mode == "routing" || *mode == "native-scan" || *mode == "cohort" || *mode == "cohort-capacity" {
		timeout = 12 * time.Minute
	}
	if *mode == "cohort-soak" || (strings.HasPrefix(*mode, "fileplane-") && *mode != "fileplane-smoke") {
		timeout = 25 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// Read only selected identity/resource fields, never container environments.
	cmd := exec.CommandContext(ctx, "docker", "--context", "colima-json-qualification", "inspect", "json-storage-distributed-coordinator-1", "json-storage-distributed-worker-1", "json-storage-distributed-worker-2", "--format", `{"name":{{json .Name}},"project":{{json (index .Config.Labels "com.docker.compose.project")}},"image":{{json .Image}},"memory":{{.HostConfig.Memory}},"nano_cpus":{{.HostConfig.NanoCpus}},"running":{{.State.Running}}}`)
	runtime, err := cmd.Output()
	report := distributed.Report{Started: time.Now().UTC().Format(time.RFC3339), Status: "blocked", Reason: "isolated cluster identity unavailable; no SQL submitted"}
	if err == nil {
		var manifest json.RawMessage
		manifest, err = validateRuntime(runtime)
		if err == nil {
			var finishMemory func() memoryEvidence
			if *mode == "cohort-capacity" || *mode == "cohort-soak" || strings.HasPrefix(*mode, "fileplane-") {
				finishMemory = monitorMemory(ctx)
			}
			if strings.HasPrefix(*mode, "fileplane-") {
				report = runFileplane(ctx, *mode, *sourceReport)
			} else if *mode == "cohort-recovery" {
				executable, e := os.Executable()
				if e == nil {
					report = distributed.RunCohortRecovery(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable", executable)
				}
			} else if *mode == "cohort-soak" {
				report = distributed.RunCohortSoak(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable")
			} else if *mode == "cohort-capacity" {
				report = distributed.RunCohortCapacity(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable")
			} else if *mode == "cohort" {
				report = distributed.RunCohort(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable")
			} else if *mode == "native-scan" {
				report = distributed.RunNativeScan(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable")
			} else if *mode == "routing" {
				report = distributed.RunRouting(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable")
			} else if *mode == "pruning" {
				report = distributed.RunPruning(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable")
			} else if *mode == "recovery" || *mode == "receipts" {
				executable, e := os.Executable()
				if e == nil {
					if *mode == "receipts" {
						report = distributed.RunReceipts(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable", executable)
					} else {
						report = distributed.RunRecovery(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable", executable)
					}
				}
			} else {
				report = distributed.Run(ctx, "http://127.0.0.1:18083", "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable")
			}
			report.Runtime = manifest
			if finishMemory != nil {
				memory := finishMemory()
				report.Memory, _ = json.Marshal(memory)
				if err := memory.validate(); err != nil {
					if report.Reason != "" {
						report.Reason += "; "
					}
					report.Reason += err.Error()
					report.Status = "failed"
				}
			}
		}
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	err = enc.Encode(report)
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		fmt.Fprintln(os.Stderr, "report write failed", err, closeErr)
		os.Exit(1)
	}
	fmt.Println(report.Status, report.Reason)
	if report.Status != "capabilities_passed" {
		os.Exit(1)
	}
}

func validateRuntime(b []byte) (json.RawMessage, error) {
	names := map[string]bool{
		"/json-storage-distributed-coordinator-1": false,
		"/json-storage-distributed-worker-1":      false,
		"/json-storage-distributed-worker-2":      false,
	}
	var manifest []json.RawMessage
	for _, line := range bytes.Split(bytes.TrimSpace(b), []byte{'\n'}) {
		var identity struct {
			Name, Project, Image string
			Memory               int64
			NanoCPUs             int64 `json:"nano_cpus"`
			Running              bool
		}
		if err := json.Unmarshal(line, &identity); err != nil {
			return nil, err
		}
		seen, exists := names[identity.Name]
		if !exists || seen || !identity.Running || identity.Project != "json-storage-distributed" || identity.Image == "" || identity.Memory != 1536<<20 || identity.NanoCPUs != 1_000_000_000 {
			return nil, fmt.Errorf("isolated cluster identity/resource mismatch")
		}
		names[identity.Name] = true
		manifest = append(manifest, json.RawMessage(line))
	}
	if len(manifest) != len(names) {
		return nil, fmt.Errorf("incomplete isolated cluster identity")
	}
	return json.Marshal(manifest)
}
