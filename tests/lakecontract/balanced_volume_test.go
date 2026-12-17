package lakecontract

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func TestLakeBalancedVolumeGrow(t *testing.T) {
	runBalancedVolumeGrow(t, 8240, 4*1024*1024)
}

// One explicit continuation after the retained-receipt sizing failure. Do not
// infer a new start from the current count and silently rerun a partial fixture.
func TestLakeBalancedVolumeResume(t *testing.T) {
	runBalancedVolumeGrow(t, 9968, 3*1024*1024)
}

func TestLakeBalancedVolumeWorkerResume(t *testing.T) {
	runBalancedVolumeGrow(t, 12976, 3*1024*1024)
}

func runBalancedVolumeGrow(t *testing.T, initial int, initialFreeKiB int64) {
	receipts := 0
	if initial == 9968 {
		receipts = 20000
	}
	runBalancedVolumeGrowth(t, initial, 16384, 4, initialFreeKiB, 10*time.Minute, initial == 12976, receipts)
}

func TestLakeTwoGiBVolumeGrow(t *testing.T) {
	runBalancedVolumeGrowth(t, 16480, 32768, 6, 8<<20, 15*time.Minute, true, 40000)
}

func runBalancedVolumeGrowth(t *testing.T, initial, target, cpu int, initialFreeKiB int64, timeout time.Duration, workerPublication bool, receipts int) {
	runBalancedVolumeGrowthPhysical(t, initial, target, cpu, initialFreeKiB, timeout, workerPublication, receipts, false)
}

func runBalancedVolumeGrowthPhysical(t *testing.T, initial, target, cpu int, initialFreeKiB int64, timeout time.Duration, workerPublication bool, receipts int, subtree bool) {
	warehouse := os.Getenv("LAKE_LAYOUT_CAPACITY_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained volume growth")
	}
	if capacityFile("cpu.max") != strconv.Itoa(cpu)+"00000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("resource mismatch")
	}
	if volumeDiskKiB(t) < initialFreeKiB {
		t.Fatal("insufficient initial disk headroom", initialFreeKiB)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	db := queueControl(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	if subtree {
		s = s.WithSubtreeProjections()
		if err := s.EnsureCollection(ctx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}); err != nil {
			t.Fatal(err)
		}
	}
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	requireLayoutPopulation(t, ctx, db, warehouse, initial)
	if receipts > 0 {
		// Configure receipt count only: pending-work limits and token lifetime
		// stay at the same defaults used by the failed growth attempt.
		p := lakerecords.DefaultAdmissionPolicy()
		p.Receipts = receipts
		if err := a.Configure(ctx, p); err != nil {
			t.Fatal(err)
		}
		t.Logf("fixture receipt policy=%d; retry window=24h; pending limits unchanged", receipts)
	}
	if workerPublication {
		worker, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			failures := 0
			done <- a.Run(worker, 20*time.Millisecond, func(err error) {
				if errors.Is(err, context.Canceled) {
					return
				}
				failures++
				t.Logf("volume_growth_worker_error attempt=%d error=%v", failures, err)
				if !errors.Is(err, lakerecords.ErrUnknown) || failures > 1 {
					t.Error("worker exceeded frozen recovery allowance", err)
					stop()
				}
			})
		}()
		defer func() { stop(); <-done }()
	}
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}
	start := time.Now()
	var bytes int64
	for begin := initial; begin < target; begin += 64 {
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		if volumeDiskKiB(t) < 2*1024*1024 {
			t.Fatal("disk stop limit;retain partial population")
		}
		var writes []lakerecords.Write
		for i := begin; i < min(begin+64, target); i++ {
			raw := coldArrayRaw(i)
			bytes += int64(len(raw))
			writes = append(writes, newQueueWrite(t, a, c, fmt.Sprintf("r%06d", i), raw))
		}
		if workerPublication {
			publishBalancedWorkerBatch(t, ctx, db, a, warehouse, writes)
		} else {
			publishQueue(t, a, writes...)
		}
		if (begin-initial)%512 == 0 || begin+64 >= target {
			t.Logf("volume_growth rows=%d added_raw_bytes=%d elapsed_ms=%d free_kib=%d", min(begin+64, target), bytes, time.Since(start).Milliseconds(), volumeDiskKiB(t))
		}
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	// Fixture preparation only: subsequent queries never wait for inference.
	settle := time.Now()
	for {
		b, err := sampleIngest(ctx, h, map[string]*ingestQueueAge{})
		if err != nil {
			t.Fatal(err)
		}
		if b.Pending == 0 && b.SchemaPending == 0 {
			break
		}
		if time.Since(settle) > 90*time.Second {
			t.Fatal("fixture schema preparation did not settle", b)
		}
		if err := workloadWait(ctx, time.Now().Add(200*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
	}
	requireLayoutPopulation(t, ctx, db, warehouse, target)
	t.Logf("volume_growth_complete rows=%d added_raw_bytes=%d elapsed_ms=%d schema_settle_ms=%d free_kib=%d", target, bytes, time.Since(start).Milliseconds(), time.Since(settle).Milliseconds(), volumeDiskKiB(t))
}

func publishBalancedWorkerBatch(t *testing.T, ctx context.Context, db *sql.DB, a *lakerecords.Admission, warehouse string, writes []lakerecords.Write) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if _, err := a.Submit(ctx, writes); err != nil {
		t.Fatal(err)
	}
	for {
		var pending int
		if err := db.QueryRowContext(ctx, `SELECT pending FROM lake_admission.collections WHERE namespace=$1 AND tenant='acceptance-primary' AND collection='exhibitions'`, warehouse).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		if err := workloadWait(ctx, time.Now().Add(50*time.Millisecond)); err != nil {
			t.Fatal("worker batch did not reconcile within30s", err)
		}
	}
	for _, w := range writes {
		r, err := a.Receipt(ctx, w.Key, w.OperationID)
		if err != nil || !r.Complete || r.Revision != 1 || r.PayloadRevision != 1 || r.Unchanged {
			t.Fatal("worker batch receipt mismatch", err)
		}
	}
}

// Receipts are retry history, not a population inventory: they can expire and
// multiple receipts can describe one record. Verify every durable identity and
// published revision; the separate bucket-query oracle still grades the data.
func requireLayoutPopulation(t *testing.T, ctx context.Context, db *sql.DB, warehouse string, n int) {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT h.record_id,h.admitted_revision,h.published_revision FROM lake_admission.heads h JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace=$1 AND c.collection='exhibitions' AND c.tenant='acceptance-primary' ORDER BY h.record_id`, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	i := 0
	for rows.Next() {
		var id string
		var admitted, published int64
		if err := rows.Scan(&id, &admitted, &published); err != nil {
			t.Fatal(err)
		}
		if id != fmt.Sprintf("r%06d", i) || admitted != published || published < 1 {
			t.Fatal("retained identity/publication mismatch", i, id, admitted, published)
		}
		i++
	}
	if err := rows.Err(); err != nil || i != n {
		t.Fatal("retained population mismatch", i, n, err)
	}
}

func volumeDiskKiB(t *testing.T) int64 {
	t.Helper()
	b, err := exec.Command("df", "-Pk", "/tmp").Output()
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 4 {
		t.Fatal("invalid df output")
	}
	n, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestLakeBalancedVolumeCold(t *testing.T)     { runLayoutCapacity(t, true, true, 16384) }
func TestLakeBalancedVolumeBaseline(t *testing.T) { runLayoutCapacity(t, false, false, 16384) }
func TestLakeBalancedVolumeCapacity(t *testing.T) { runLayoutCapacity(t, false, false, 16396) }
