package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"jsonstorage/tests/distributed"
)

// The nested module stays in its pinned Compose image. The host runner reuses
// the existing engine identity and cgroup gates; it never imports Iceberg Go.
func runFileplane(ctx context.Context, mode, source string) distributed.Report {
	at := time.Now()
	r := distributed.Report{Started: at.UTC().Format(time.RFC3339), Status: "failed"}
	profile := "15m"
	if mode == "fileplane-smoke" {
		profile = "smoke"
	}
	args := []string{"--context", "colima-json-qualification", "compose", "-f", "tests/fileplane/compose.yaml", "run", "--rm"}
	if mode == "fileplane-relational-model" {
		args = []string{"--context", "colima-json-qualification", "compose", "--env-file", ".env", "-f", "tests/fileplane/compose.yaml", "-f", "tests/fileplane/compose.model.yaml", "run", "--rm", "-e", "FILEPLANE_RELATIONAL_MODEL=1"}
	}
	test := "TestComposeFilePlaneSoak"
	var input []byte
	if mode == "fileplane-layout" {
		info, statErr := os.Stat(source)
		if source == "" || statErr != nil || !info.Mode().IsRegular() || info.Size() > 4<<20 {
			r.Reason = "fileplane-layout requires a regular -source-report file of at most 4 MiB"
			return r
		}
		var err error
		input, err = os.ReadFile(source)
		if err != nil {
			r.Reason = err.Error()
			return r
		}
		// Pass evidence through stdin: the isolated Colima daemon need not
		// share the host workspace's filesystem or create bind-mount paths.
		args = append(args, "-T", "-e", "FILEPLANE_LAYOUT_SOURCE=/dev/stdin")
		test = "TestComposeFilePlaneLayout"
	} else if mode == "fileplane-migration-growth" {
		args = append(args, "-e", "FILEPLANE_MIGRATION_GROWTH=1")
		test = "TestComposeMigrationGrowth"
	} else if mode == "fileplane-migration" || mode == "fileplane-activation" {
		args = append(args, "-e", "FILEPLANE_MIGRATION_TEST=1")
		if mode == "fileplane-activation" {
			args = append(args, "-e", "FILEPLANE_MIGRATION_ACTIVATION=1")
		}
		test = "TestComposeDomainMigration"
	} else if mode == "fileplane-ownership" {
		args = append(args, "-e", "FILEPLANE_OWNERSHIP=1")
		test = "TestComposeOwnershipPins"
	} else if mode == "fileplane-federated" {
		args = append(args, "-e", "FILEPLANE_FEDERATED=1")
		test = "TestComposeFederatedQuery"
	} else if mode == "fileplane-projected-growth" {
		args = append(args, "-e", "FILEPLANE_PROJECTED_GROWTH=1")
		if os.Getenv("FILEPLANE_PROJECTED_PRUNING") == "1" {
			args = append(args, "-e", "FILEPLANE_PROJECTED_PRUNING=1")
		}
		test = "TestComposeProjectedGrowth"
	} else if mode == "fileplane-relational" || mode == "fileplane-relational-model" || mode == "fileplane-relational-projected" {
		args = append(args, "-e", "FILEPLANE_RELATIONAL=1")
		if mode == "fileplane-relational-projected" {
			args = append(args, "-e", "FILEPLANE_PROJECTED=1")
		}
		test = "TestComposeRelational"
	} else if mode == "fileplane-catalog" {
		args = append(args, "-e", "FILEPLANE_CATALOG=1")
		test = "TestComposeCatalog"
	} else if mode == "fileplane-admission" {
		args = append(args, "-e", "FILEPLANE_ADMISSION=1")
		test = "TestComposeCollectionAdmission"
	} else if mode == "fileplane-ingest-growth" {
		args = append(args, "-e", "FILEPLANE_INGEST_GROWTH=1")
		test = "TestComposeIngestGrowth"
	} else if mode == "fileplane-profile-load" {
		args = append(args, "-e", "FILEPLANE_PROFILE_LOAD=1")
		test = "TestComposeProfileLoad"
	} else if mode == "fileplane-profile-units" {
		args = append(args, "-e", "FILEPLANE_PROFILE_UNITS=1")
		test = "TestComposeProfileUnits"
	} else if mode == "fileplane-profile-jobs" {
		args = append(args, "-e", "FILEPLANE_PROFILE_JOBS=1")
		test = "TestComposeProfileJobs"
	} else if mode == "fileplane-collections" {
		args = append(args, "-e", "FILEPLANE_COLLECTIONS=1")
		test = "TestComposeCollections"
	} else if mode == "fileplane-profile" {
		args = append(args, "-e", "FILEPLANE_PROFILE=1")
		test = "TestComposeCollectionProfiles"
	} else if mode == "fileplane-split" {
		args = append(args, "-e", "FILEPLANE_SPLIT=1")
		test = "TestComposeAtomicSplit"
	} else if mode == "fileplane-routed" {
		args = append(args, "-e", "FILEPLANE_ROUTED=1")
		test = "TestComposeRoutedSlices"
	} else if mode == "fileplane-mixed-smoke" || mode == "fileplane-mixed-soak" {
		mixedProfile := "5m"
		if mode == "fileplane-mixed-smoke" {
			mixedProfile = "smoke"
		}
		args = append(args, "-e", "FILEPLANE_MIXED="+mixedProfile)
		test = "TestComposeMixedMaintenance"
	} else if mode == "fileplane-partition-rebuild" {
		args = append(args, "-e", "FILEPLANE_PARTITION_REBUILD=1")
		test = "TestComposePartitionRebuildGrowth"
	} else if mode == "fileplane-lifecycle" {
		args = append(args, "-e", "FILEPLANE_LIFECYCLE=1")
		if os.Getenv("FILEPLANE_LIFECYCLE_REBUILD") == "1" {
			args = append(args, "-e", "FILEPLANE_LIFECYCLE_REBUILD=1")
		}
		if cycles := os.Getenv("FILEPLANE_LIFECYCLE_CYCLES"); cycles != "" {
			args = append(args, "-e", "FILEPLANE_LIFECYCLE_CYCLES="+cycles)
		}
		test = "TestComposeLifecycle"
	} else if mode == "fileplane-maintenance-adoption" {
		args = append(args, "-e", "FILEPLANE_MAINTENANCE_ADOPTION=1")
		test = "TestComposeMaintenanceAdoption"
	} else if mode == "fileplane-native-maintenance" {
		args = append(args, "-e", "FILEPLANE_NATIVE_MAINTENANCE=1")
		test = "TestComposeFilePlaneNativeMaintenance"
	} else if mode == "fileplane-maintenance" {
		args = append(args, "-e", "FILEPLANE_MAINTENANCE=1")
		test = "TestComposeFilePlaneMaintenance"
	} else {
		args = append(args, "-e", "FILEPLANE_SOAK="+profile)
	}
	args = append(args, "qualification", "/fileplane.test", "-test.run=^"+test+"$", "-test.v", "-test.timeout=24m")
	cmd := exec.CommandContext(ctx, "docker", args...)
	if input != nil {
		cmd.Stdin = bytes.NewReader(input)
	}
	var log bytes.Buffer
	output := io.MultiWriter(&log, os.Stdout)
	cmd.Stdout = output
	cmd.Stderr = output
	err := cmd.Run()
	r.ElapsedMS = time.Since(at).Milliseconds()
	evidence, parseErr := fileplaneEvidence(log.Bytes())
	r.FilePlane = evidence
	if err != nil {
		r.Reason = fmt.Sprintf("fileplane Compose job: %v", err)
	} else if parseErr != nil {
		r.Reason = parseErr.Error()
	} else {
		finishFileplaneReport(&r, evidence)
	}
	return r
}

func finishFileplaneReport(r *distributed.Report, evidence json.RawMessage) {
	r.Status = "failed"
	var result struct {
		Status, Namespace string
		BoundedPrepare    *bool `json:"bounded_prepare_gate_passed"`
	}
	if err := json.Unmarshal(evidence, &result); err != nil || result.Status != "passed" {
		r.Reason = "fileplane probe assertions did not pass"
		return
	}
	r.Fixture = result.Namespace
	if result.BoundedPrepare != nil && !*result.BoundedPrepare {
		r.Reason = "bounded maintenance preparation gate failed; correctness assertions passed"
		return
	}
	r.Status = "capabilities_passed"
}

func fileplaneEvidence(log []byte) (json.RawMessage, error) {
	var found json.RawMessage
	s := bufio.NewScanner(bytes.NewReader(log))
	s.Buffer(make([]byte, 4096), 4<<20)
	for s.Scan() {
		line := s.Text()
		at := strings.Index(line, "SOAK_EVIDENCE ")
		if at < 0 {
			continue
		}
		b := []byte(line[at+len("SOAK_EVIDENCE "):])
		if found != nil || !json.Valid(b) {
			return nil, fmt.Errorf("ambiguous/invalid fileplane report")
		}
		found = append(json.RawMessage(nil), b...)
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	if found == nil {
		return nil, fmt.Errorf("missing fileplane report")
	}
	return found, nil
}
