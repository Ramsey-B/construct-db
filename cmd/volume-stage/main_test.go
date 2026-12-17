package main

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"

	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/volumeworld"
)

func TestStreamSourceFilesParallelIsCompleteAndBounded(t *testing.T) {
	root := t.TempDir()
	var files []volumeworld.FileEntry
	for shard := 0; shard < 5; shard++ {
		rel := filepath.Join("sources", "items", "part-"+string(rune('a'+shard))+".jsonl.zst")
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		zw, err := zstd.NewWriter(f, zstd.WithEncoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		bw := bufio.NewWriter(zw)
		for row := 0; row < 3; row++ {
			envelope := volumeworld.Envelope{ID: string(rune('a'+shard)) + string(rune('0'+row)), Op: "put", Raw: json.RawMessage(`{"value":1}`)}
			if err = json.NewEncoder(bw).Encode(envelope); err != nil {
				t.Fatal(err)
			}
		}
		if err = bw.Flush(); err != nil {
			t.Fatal(err)
		}
		if err = zw.Close(); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
		files = append(files, volumeworld.FileEntry{Path: filepath.ToSlash(rel), Kind: "source", Source: "items", Shard: int64(shard), Records: 3})
	}

	seen := map[string]lakerecords.BulkInput{}
	var mu sync.Mutex
	progress := 0
	rows, err := streamSourceFiles(context.Background(), root, "config", files, 3, func(input lakerecords.BulkInput) error {
		mu.Lock()
		defer mu.Unlock()
		seen[input.RecordID] = input
		return nil
	}, func(done int) { progress = done })
	if err != nil {
		t.Fatal(err)
	}
	if rows != 15 || len(seen) != 15 || progress != len(files) {
		t.Fatalf("rows=%d unique=%d progress=%d", rows, len(seen), progress)
	}
	for id, input := range seen {
		if input.OperationID == "" || string(input.Raw) != `{"value":1}` || !input.RawValidated || input.Revision != 1 {
			t.Fatalf("bad input %s: %+v", id, input)
		}
	}
}
