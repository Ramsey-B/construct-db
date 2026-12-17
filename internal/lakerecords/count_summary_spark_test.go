package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func countReply(request []byte, files ...[]byte) []byte {
	h := sha256.Sum256(request)
	var buf bytes.Buffer
	buf.Write(h[:])
	for _, data := range files {
		_ = binary.Write(&buf, binary.BigEndian, int64(len(data)))
		buf.Write(data)
		h = sha256.Sum256(data)
		buf.Write(h[:])
	}
	return buf.Bytes()
}

func TestSparkCountFrameRejectsWrongCutOrCorruption(t *testing.T) {
	wire := []byte("source-bound task")
	response := countReply(wire, []byte("first"), []byte("next"))
	broken := bytes.Clone(response)
	broken[41] ^= 1
	for name, input := range map[string][]byte{
		"stale": countReply([]byte("other"), []byte("first"), []byte("next")),
		"short": response[:len(response)-1], "corrupt": broken,
		"extra": append(bytes.Clone(response), 0), "budget": countReply(wire, []byte("first"), []byte("oversize")),
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if receiveCountFiles(bytes.NewReader(input), sha256.Sum256(wire), filepath.Join(dir, "v"), filepath.Join(dir, "f"), 9) == nil {
				t.Fatal("accepted invalid count result")
			}
		})
	}
}

func TestSparkCountUnitRetry(t *testing.T) {
	root, _, plan := partitionedSummaryFixture(t)
	unit := countSummaryBuildUnit{Collection: plan.Sources[0].Coverage.Collection, Source: plan.Sources[0], InputProof: strings.Repeat("a", 64), SourceSQL: "SELECT nonexistent", table: "occurrences_v1"}
	dir := countSummaryUnitDir(filepath.Join(root, "checkpoints"), unit.Collection)
	read := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	values, fields := read("values.parquet"), read("fields.parquet")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/counts" || r.Header.Get("Authorization") != "Bearer test" {
			t.Error("wrong request")
		}
		body, _ := io.ReadAll(r.Body)
		reply := countReply(body, values, fields)
		if calls.Add(1) == 1 {
			reply = reply[:len(reply)-2]
		}
		_, _ = w.Write(reply)
	}))
	defer server.Close()
	unit.spark = &projectionPreparation{endpoint: server.URL + "/prepare", token: "test", http: server.Client()}
	checkpoints := t.TempDir()
	options := MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, TempDir: t.TempDir()}
	build := func() error {
		_, err := loadOrBuildCountSummaryUnit(context.Background(), openCountCheckpointTest, checkpoints, unit, options)
		return err
	}
	if err := build(); err == nil {
		t.Fatal("published a partial response")
	}
	if _, err := os.Stat(countSummaryUnitDir(checkpoints, unit.Collection)); !os.IsNotExist(err) {
		t.Fatal("partial checkpoint retained")
	}
	if err := build(); err != nil {
		t.Fatal(err)
	}
	if err := build(); err != nil || calls.Load() != 2 {
		t.Fatal("did not reuse sealed unit", err, calls.Load())
	}
	unit.InputProof = strings.Repeat("b", 64)
	if err := build(); err == nil {
		t.Fatal("stale retry accepted")
	}
	unit.Source.Coverage.Tenant = "other"
	checkpoints = t.TempDir()
	if err := build(); err == nil {
		t.Fatal("foreign artifact accepted")
	}
}
