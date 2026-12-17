package fileplane

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"strings"
	"sync"

	iceio "github.com/apache/iceberg-go/io"
)

type FileEvidence struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// Hash while writing and read back before committing. No table-wide file scan.
// UUID object names come from the library; storage-level overwrite prevention
// and persisted staging GC are still production qualification requirements.
type auditIO struct {
	iceio.WriteFileIO
	mu     sync.Mutex
	Files  []FileEvidence
	Opened []string
}

func (a *auditIO) Open(path string) (iceio.File, error) {
	a.mu.Lock()
	a.Opened = append(a.Opened, path)
	a.mu.Unlock()
	return a.WriteFileIO.Open(path)
}

func (a *auditIO) PriorDataReads() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	newFiles := map[string]bool{}
	for _, f := range a.Files {
		newFiles[f.Path] = true
	}
	count := 0
	for _, path := range a.Opened {
		if strings.HasSuffix(path, ".parquet") && !newFiles[path] {
			count++
		}
	}
	return count
}

type auditWriter struct {
	iceio.FileWriter
	owner *auditIO
	path  string
	sum   hash.Hash
	size  int64
}

func (a *auditIO) Create(path string) (iceio.FileWriter, error) {
	w, err := a.WriteFileIO.Create(path)
	if err != nil {
		return nil, err
	}
	return &auditWriter{FileWriter: w, owner: a, path: path, sum: sha256.New()}, nil
}
func (w *auditWriter) Write(b []byte) (int, error) {
	n, err := w.FileWriter.Write(b)
	w.sum.Write(b[:n])
	w.size += int64(n)
	return n, err
}
func (w *auditWriter) ReadFrom(r io.Reader) (int64, error) { return io.Copy(struct{ io.Writer }{w}, r) }
func (w *auditWriter) Close() error {
	if err := w.FileWriter.Close(); err != nil {
		return err
	}
	w.owner.mu.Lock()
	defer w.owner.mu.Unlock()
	w.owner.Files = append(w.owner.Files, FileEvidence{w.path, w.size, hex.EncodeToString(w.sum.Sum(nil))})
	return nil
}
func (a *auditIO) WriteFile(path string, b []byte) error {
	w, err := a.Create(path)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	closeErr := w.Close()
	if err != nil {
		return err
	}
	return closeErr
}
func (a *auditIO) Verify() error {
	a.mu.Lock()
	files := append([]FileEvidence(nil), a.Files...)
	a.mu.Unlock()
	for _, f := range files {
		r, err := a.Open(f.Path)
		if err != nil {
			return err
		}
		h := sha256.New()
		n, err := io.Copy(h, io.LimitReader(r, f.Bytes+1))
		closeErr := r.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if n != f.Bytes || hex.EncodeToString(h.Sum(nil)) != f.SHA256 {
			return fmt.Errorf("staged checksum mismatch: %s", f.Path)
		}
	}
	return nil
}
