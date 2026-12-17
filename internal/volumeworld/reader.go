package volumeworld

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
)

// Envelope is one source or change operation in a packed volume-world shard.
// Raw is kept as bytes so a baseline run exercises the public API without
// normalizing the generated source document.
type Envelope struct {
	ID   string          `json:"id"`
	Op   string          `json:"op"`
	Step int             `json:"step,omitempty"`
	Raw  json.RawMessage `json:"raw,omitempty"`
}

// SourceFiles returns source shards in deterministic shard/collection order.
// Consumers that take a bounded workload should assign per-source quotas; merely
// taking a prefix of this list would consume one packed shard at a time.
func SourceFiles(manifest Manifest) []FileEntry {
	files := make([]FileEntry, 0)
	for _, file := range manifest.Files {
		if file.Kind == "source" {
			files = append(files, file)
		}
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].Shard != files[j].Shard {
			return files[i].Shard < files[j].Shard
		}
		if files[i].Source != files[j].Source {
			return files[i].Source < files[j].Source
		}
		return files[i].Path < files[j].Path
	})
	return files
}

// ReadEnvelopes streams and validates a packed shard. The callback may return
// io.EOF to stop cleanly after a bounded prefix.
func ReadEnvelopes(ctx context.Context, dataset string, file FileEntry, yield func(Envelope) error) error {
	cleanRoot, err := filepath.Abs(dataset)
	if err != nil {
		return err
	}
	path, err := filepath.Abs(filepath.Join(cleanRoot, filepath.FromSlash(file.Path)))
	if err != nil {
		return err
	}
	if path == cleanRoot || !strings.HasPrefix(path, cleanRoot+string(filepath.Separator)) {
		return errors.New("volume-world shard escapes dataset directory")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	zr, err := zstd.NewReader(f, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return err
	}
	defer zr.Close()
	decoder := json.NewDecoder(bufio.NewReaderSize(zr, 256<<10))
	var seen int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var envelope Envelope
		err := decoder.Decode(&envelope)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("decode %s record %d: %w", file.Path, seen, err)
		}
		if envelope.ID == "" || (envelope.Op != "put" && envelope.Op != "replace" && envelope.Op != "delete") ||
			(envelope.Op == "delete" && len(envelope.Raw) != 0) || (envelope.Op != "delete" && (!utf8.Valid(envelope.Raw) || !json.Valid(envelope.Raw))) {
			return fmt.Errorf("invalid envelope in %s record %d", file.Path, seen)
		}
		seen++
		if err := yield(envelope); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
	if seen != file.Records {
		return fmt.Errorf("shard %s contains %d records, manifest declares %d", file.Path, seen, file.Records)
	}
	return nil
}
