//go:build linux

package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// TestLakeQueryRuntimeDeployment is the isolated Compose entrypoint, not a new
// product service or query protocol. Only seed provisions a directory/database.
// Every other mode uses the production runtime lifecycle and original volume.
func TestLakeQueryRuntimeDeployment(t *testing.T) {
	mode := os.Getenv("LAKE_RUNTIME_MODE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || mode == "" {
		t.Skip("explicit runtime deployment qualification")
	}
	fixture := os.Getenv("LAKE_RUNTIME_FIXTURE")
	if !regexp.MustCompile(`^runtime_[0-9]+$`).MatchString(fixture) {
		t.Fatal("invalid isolated fixture identity")
	}
	root := filepath.Join("/var/lib/lake-query-runtime", fixture)
	directory := filepath.Join(root, "guards")
	manifest := filepath.Join(root, "fixture.json")
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	if mode == "seed" {
		if err := os.Mkdir(root, 0700); err != nil {
			t.Fatal(err) // Existing fixture is never overwritten/reprovisioned.
		}
		if err := os.Mkdir(directory, 0700); err != nil {
			t.Fatal(err)
		}
		warehouse, _, _, a, c := queueFixture(t)
		startQueueWorker(t, a)
		key := jsonprofile.RecordKey{Collection: c, RecordID: "one"}
		w := lakerecords.Write{Key: key, OperationID: issueOperation(t, a, key), Raw: []byte(` {"value":9007199254740993} `)}
		if _, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil {
			t.Fatal(err)
		}
		waitReceipt(t, a, w, 1)
		wire, _ := json.Marshal(warehouse)
		f, err := os.OpenFile(manifest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := f.Write(wire)
		if err = errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
			t.Fatal(err)
		}
		fmt.Printf("RUNTIME_SEEDED %s\n", warehouse)
		return
	}
	wire, err := os.ReadFile(manifest)
	var warehouse string
	if err != nil || json.Unmarshal(wire, &warehouse) != nil || warehouse == "" {
		t.Fatal("missing fixture manifest", err)
	}
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if mode == "check" {
		want, err := strconv.Atoi(os.Getenv("LAKE_RUNTIME_EXPECTED"))
		if err != nil || want < 0 || want > 1 {
			t.Fatal("invalid expected count")
		}
		var owners, uses int
		err = db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1),(SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1)`, warehouse).Scan(&owners, &uses)
		files, fileErr := filepath.Glob(filepath.Join(directory, "*.guard"))
		if err != nil || fileErr != nil || owners != want || uses != want || len(files) != want {
			t.Fatalf("owners/uses/guards=%d/%d/%d want=%d errors=%v/%v", owners, uses, len(files), want, err, fileErr)
		}
		fmt.Printf("RUNTIME_COUNTS %d %d %d\n", owners, uses, len(files))
		return
	}
	if mode == "missing" {
		directory = filepath.Join(root, "not-provisioned")
	}
	options := lakerecords.QueryRuntimeOptions{Directory: directory, Domain: fixture, MaxChildren: 1, RecoveryInterval: 20 * time.Millisecond}
	busy, retired, failed := false, false, false
	options.ObserveRecovery = func(r lakerecords.QueryGuardRecovery, e error) {
		if r.Busy > 0 && !busy {
			busy = true
			fmt.Println("RUNTIME_BUSY")
		}
		if r.Retired > 0 && !retired {
			retired = true
			fmt.Println("RUNTIME_RETIRED")
		}
		if e != nil && !failed {
			failed = true
			fmt.Println("RUNTIME_RECOVERY_ERROR", e)
		}
	}
	runtime, err := lakerecords.StartQueryRuntime(ctx, a, options)
	if mode == "missing" {
		if err == nil {
			runtime.Close()
			t.Fatal("missing volume directory was accepted")
		}
		if _, e := os.Stat(directory); !errors.Is(e, os.ErrNotExist) {
			t.Fatal("missing directory was recreated", e)
		}
		fmt.Println("RUNTIME_MISSING_REFUSED")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	child := func(mode string) *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLakeQueryGuardHelper$", "-test.timeout=90s")
		cmd.Env = append(os.Environ(), "LAKE_QUERY_GUARD_HELPER="+mode, "LAKE_QUERY_GUARD_WAREHOUSE="+warehouse)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd
	}
	switch mode {
	case "serve", "exact":
		workerMode := "worker"
		if mode == "exact" {
			workerMode = "complete"
		}
		process, err := runtime.Start(ctx, child(workerMode))
		if err != nil {
			t.Fatal(err)
		}
		if mode == "exact" {
			if err = process.Wait(); err != nil {
				t.Fatal(err)
			}
			fmt.Println("RUNTIME_EXACT")
			return
		}
		if p, e := runtime.Start(ctx, child("complete")); p != nil || !errors.Is(e, lakerecords.ErrBackpressure) {
			t.Fatal("worker bound not enforced", e)
		}
		fmt.Println("RUNTIME_CAPACITY_REFUSED")
	case "recover":
		fmt.Println("RUNTIME_RECOVERY_STARTED")
	default:
		t.Fatal("invalid runtime mode")
	}
	<-ctx.Done()
	if err = runtime.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = runtime.Start(context.Background(), child("complete")); !errors.Is(err, lakerecords.ErrQueryCut) {
		t.Fatal("shutdown runtime accepted work", err)
	}
	fmt.Println("RUNTIME_DRAINED")
}
