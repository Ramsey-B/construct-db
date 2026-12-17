package lakerecords

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"jsonstorage/internal/jsonprofile"
	"os"
	"strings"
	"testing"
	"time"
)

// Test executable doubles as a protocol peer, without shell scripts/dependencies.
func init() {
	mode := os.Getenv("LAKE_UNIT_PEER")
	if mode == "" {
		return
	}
	if strings.HasPrefix(mode, "physical-") {
		os.Stdout.WriteString(`{"Kind":"data","Operation":"op","Before":8,"After":9,"DataLayout":"postings-sorted-v2","InputBytes":123}`)
		if mode == "physical-failure" {
			os.Stderr.WriteString("injected physical failure")
			os.Exit(1)
		}
		if mode == "physical-superseded" {
			os.Exit(3)
		}
		os.Exit(0)
	}
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var q maintenanceFrame
		if json.Unmarshal(scanner.Bytes(), &q) != nil {
			os.Exit(2)
		}
		if mode == "death" {
			os.Exit(3)
		}
		if mode == "late" {
			time.Sleep(2 * time.Second)
		}
		if mode == "oversize" {
			os.Stdout.WriteString(strings.Repeat("x", (1<<20)+1))
			continue
		}
		if mode == "malformed" {
			os.Stdout.WriteString("{\n")
			continue
		}
		if mode == "commit-permit" {
			checkpoint := `{"requirements":[],"updates":[]}`
			if q.Replay {
				if !scanner.Scan() || string(scanner.Bytes()) != checkpoint {
					os.Exit(5)
				}
			}
			_ = json.NewEncoder(os.Stdout).Encode(maintenanceReply{Request: q, Commit: true, Prepared: checkpoint})
			var approval struct {
				ID      uint64
				Allow   bool
				Discard bool
			}
			if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &approval) != nil || approval.ID != q.ID {
				os.Exit(4)
			}
			if approval.Discard != (q.Operation == "expect-discard") {
				os.Exit(6)
			}
			if !approval.Allow {
				_ = json.NewEncoder(os.Stdout).Encode(maintenanceReply{Request: q, Error: "denied", Result: json.RawMessage(`{}`)})
				continue
			}
		}
		layout := q.DataLayout
		if mode == "wronglayout" {
			layout = "unrequested"
		}
		result, _ := json.Marshal(map[string]any{"Kind": q.Kind, "Operation": q.Operation, "Before": q.Snapshot, "After": q.Snapshot + 1, "DataLayout": layout})
		r := maintenanceReply{Request: q, OK: true, Result: result}
		if mode == "mismatch" {
			r.Request.Snapshot++
		}
		if mode == "error" {
			r.OK = false
			r.Error = "committed response lost"
		}
		if mode == "superseded" {
			r.OK, r.Error, r.ErrorCode = false, "base superseded", "base_superseded"
		}
		if mode == "contradiction" {
			r.Error = "not successful"
		}
		if mode == "badresult" {
			r.Result = json.RawMessage(`{"After":9}`)
		}
		_ = json.NewEncoder(os.Stdout).Encode(r)
	}
	os.Exit(0)
}

func TestPhysicalMaintenanceReportsSuccessAndFailure(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"physical-success", "physical-failure", "physical-superseded"} {
		failed := mode != "physical-success"
		t.Run(mode, func(t *testing.T) {
			var observed []byte
			var observeErr error
			var elapsed, first time.Duration
			m, err := NewMaintenanceCommand(MaintenanceCommandConfig{Binary: binary, Catalog: "unused", Warehouse: "w", Namespace: "generic",
				Env:     append(os.Environ(), "LAKE_UNIT_PEER="+mode),
				Observe: func(_ MaintenanceJob, b []byte, e error) { observed, observeErr = b, e },
				Timing:  func(total, firstByte time.Duration) { elapsed, first = total, firstByte },
			}, func(context.Context, string) (TableSnapshot, error) { return TableSnapshot{}, nil })
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			out, err := m.CompactFieldValue(ctx, "occurrences_v4_s0000_p", "op", 1, TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 8, MetadataLocation: "s3://fixture/table/metadata/v1.metadata.json"})
			if (err != nil) != failed || (observeErr != nil) != failed || len(observed) == 0 || elapsed <= 0 || first <= 0 || first > elapsed {
				t.Fatal("lost physical cost report", out, err, observeErr, string(observed), elapsed, first)
			}
			if !failed && (out.Snapshot != 9 || out.InputBytes != 123) {
				t.Fatal(out)
			}
			if errors.Is(err, errMaintenanceBaseSuperseded) != (mode == "physical-superseded") {
				t.Fatal("unsafe physical error classification", mode, err)
			}
		})
	}
}

func TestMaintenanceProcess(t *testing.T) {
	for _, spec := range []MaintenanceSpec{{Version: 1, Kind: "bucket-manifests"}, {Version: 2, Kind: "data", DataLayout: "larger-v1"}, {Version: 2, Kind: "manifests"}, {Version: 3, Kind: "data", DataLayout: "larger-v2"}} {
		t.Run(spec.Kind+spec.DataLayout, func(t *testing.T) { testMaintenanceProcess(t, spec) })
	}
}

func TestMaintenanceProcessCommitPermit(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	config := MaintenanceCommandConfig{Binary: binary, Catalog: "unused", Warehouse: "w", Namespace: "generic",
		Env: append(os.Environ(), "LAKE_UNIT_PEER=commit-permit"), ReuseProcess: true}
	m, err := NewMaintenanceCommand(config, func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{}, ErrEvidence
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	job := MaintenanceJob{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "collection"},
		Generation: 1, Operation: "op", Spec: MaintenanceSpec{Version: 2, Kind: "manifests"},
		Base: MaintenanceBase{TableUUID: "00000000-0000-0000-0000-000000000001", Snapshot: 8}}
	calls := 0
	for i, approval := range []error{ErrBackpressure, errMaintenanceNotPrepared, context.DeadlineExceeded, nil, nil, errMaintenanceNotPrepared} {
		job.Operation = "op"
		if i == 1 {
			job.Operation = "expect-discard"
		}
		before := calls
		out, err := m.executeWithCommitPermit(context.Background(), job, func(_ context.Context, prepared string) error {
			calls++
			if prepared != `{"requirements":[],"updates":[]}` {
				t.Fatal("invalid commit checkpoint")
			}
			if i == 3 {
				job.active, job.prepared = true, prepared
			}
			return approval
		})
		if calls != before+1 || errors.Is(err, io.EOF) || !errors.Is(err, approval) || approval == nil && out.Snapshot != 9 {
			t.Fatal("commit permit exchange", approval, calls, out, err)
		}
	}
}

func testMaintenanceProcess(t *testing.T, spec MaintenanceSpec) {
	binary, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	j := MaintenanceJob{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Generation: 1, Operation: "op", Spec: spec, Base: MaintenanceBase{TableUUID: "00000000-0000-0000-0000-000000000001", Snapshot: 8}}
	for _, mode := range []string{"success", "death", "late", "oversize", "malformed", "mismatch", "error", "superseded", "contradiction", "badresult", "wronglayout"} {
		t.Run(mode, func(t *testing.T) {
			var observed []byte
			m, e := NewMaintenanceCommand(MaintenanceCommandConfig{Binary: binary, Catalog: "unused", Warehouse: "w", Namespace: "generic", ReuseProcess: true, Env: append(os.Environ(), "LAKE_UNIT_PEER="+mode), Observe: func(_ MaintenanceJob, b []byte, _ error) { observed = b }}, func(context.Context, string) (TableSnapshot, error) { return TableSnapshot{}, nil })
			if e != nil {
				t.Fatal(e)
			}
			defer m.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			got, e := m.Execute(ctx, j)
			if mode == "success" {
				if e != nil || got.Snapshot != 9 {
					t.Fatal(got, e)
				}
				session := m.session
				if _, e = m.Execute(context.Background(), j); e != nil || m.session != session {
					t.Fatal("not reused", e)
				}
				m.gate <- struct{}{}
				blocked, cancelWait := context.WithTimeout(context.Background(), 10*time.Millisecond)
				_, waitErr := m.Execute(blocked, j)
				cancelWait()
				<-m.gate
				if !errors.Is(waitErr, context.DeadlineExceeded) || m.session != session {
					t.Fatal("queue wait deadline", waitErr)
				}
				if e = m.Close(); e != nil {
					t.Fatal(e)
				}
				if _, e = m.Execute(context.Background(), j); e == nil {
					t.Fatal("closed executor accepted job")
				}
			} else {
				if e == nil || got.Snapshot != 0 || m.session != nil {
					t.Fatal("failed session accepted/retained", got, e)
				}
				if mode == "late" && !errors.Is(e, context.DeadlineExceeded) {
					t.Fatal(e)
				}
				if mode == "error" && len(observed) == 0 {
					t.Fatal("failed IO lost")
				}
				if errors.Is(e, errMaintenanceBaseSuperseded) != (mode == "superseded") {
					t.Fatal("unsafe error classification", mode, e)
				}
				// The same executor reconnects with the SAME job; no late frame can leak.
				m.c.Env = append(os.Environ(), "LAKE_UNIT_PEER=success")
				if _, e = m.Execute(context.Background(), j); e != nil {
					t.Fatal("reconnect", e)
				}
			}
		})
	}
}
