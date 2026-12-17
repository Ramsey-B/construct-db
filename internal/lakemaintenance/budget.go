package lakemaintenance

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"

	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"gocloud.dev/blob"
)

var ErrBudget = errors.New("maintenance work budget exhausted")

// Budgets apply before I/O, including planning, not after a whole-table walk.
// Exceeding a budget refuses this job. It does not silently compact a partial scan.
type Budgets struct {
	Opens                                int
	ReadBytes, MetadataBytes, WriteBytes int64
	DataFiles, DeleteFiles               int
	InputBytes                           int64
}

func DefaultBudgets() Budgets {
	return Budgets{Opens: 256, ReadBytes: 64 << 20, MetadataBytes: 8 << 20, WriteBytes: 32 << 20, DataFiles: 32, DeleteFiles: 64, InputBytes: 8 << 20}
}
func (b Budgets) valid() bool {
	return b.within(DefaultBudgets())
}
func (b Budgets) within(d Budgets) bool {
	return b.Opens > 0 && b.Opens <= d.Opens && b.ReadBytes > 0 && b.ReadBytes <= d.ReadBytes && b.MetadataBytes > 0 && b.MetadataBytes <= d.MetadataBytes && b.WriteBytes > 0 && b.WriteBytes <= d.WriteBytes && b.DataFiles >= 2 && b.DataFiles <= d.DataFiles && b.DeleteFiles > 0 && b.DeleteFiles <= d.DeleteFiles && b.InputBytes > 0 && b.InputBytes <= d.InputBytes
}

type IOStats struct {
	MetadataCacheHits                    int
	Opens                                int
	ReadBytes, MetadataBytes, WriteBytes int64
	ManifestListBytes                    int64
}
type budget struct {
	manifests    *manifestCache
	mu           sync.Mutex
	limits       Budgets
	stats        IOStats
	payloads     map[string]bool // nil: unscoped; otherwise exact authorized input paths
	exclusive    map[string]bool // nil: ordinary writes; true only after conditional creation closes
	manifestList string
	attemptID    string
}

func (b *budget) snapshot() IOStats { b.mu.Lock(); defer b.mu.Unlock(); return b.stats }
func (b *budget) open() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stats.Opens >= b.limits.Opens {
		return ErrBudget
	}
	b.stats.Opens++
	return nil
}

// Reserve first so parallel readers cannot collectively exceed the cap. Refund
// short reads afterwards. Reserving a too-large request fails before allocation/I/O.
func (b *budget) reserve(n int64, metadata, write bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n < 0 {
		return ErrBudget
	}
	if write {
		if n > b.limits.WriteBytes-b.stats.WriteBytes {
			return ErrBudget
		}
		b.stats.WriteBytes += n
	} else {
		if n > b.limits.ReadBytes-b.stats.ReadBytes || metadata && n > b.limits.MetadataBytes-b.stats.MetadataBytes {
			return ErrBudget
		}
		b.stats.ReadBytes += n
		if metadata {
			b.stats.MetadataBytes += n
		}
	}
	return nil
}
func (b *budget) refund(n int64, metadata, write bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if write {
		b.stats.WriteBytes -= n
	} else {
		b.stats.ReadBytes -= n
		if metadata {
			b.stats.MetadataBytes -= n
		}
	}
}

type boundedIO struct {
	icebergio.IO
	ctx          context.Context
	b            *budget
	metadataOnly bool
	readOnly     bool
}

func (f boundedIO) openUncached(name string) (icebergio.File, error) {
	if strings.HasSuffix(name, ".parquet") {
		f.b.mu.Lock()
		allowed := f.b.payloads == nil || f.b.payloads[name]
		f.b.mu.Unlock()
		if !allowed {
			return nil, errors.New("scoped maintenance cannot read unselected payload")
		}
	}
	if f.metadataOnly && !strings.HasSuffix(name, ".avro") {
		return nil, errors.New("manifest maintenance cannot open payload files")
	}
	if err := f.ctx.Err(); err != nil {
		return nil, err
	}
	if err := f.b.open(); err != nil {
		return nil, err
	}
	r, err := f.IO.Open(name)
	if err != nil {
		return nil, err
	}
	return &boundedFile{File: r, ctx: f.ctx, b: f.b, metadata: !strings.HasSuffix(name, ".parquet"), manifestList: name == f.b.manifestList}, nil
}

// Neither rollback nor unknown outcome permits deleting possibly referenced files.
// Expiry/orphan collection is intentionally not exposed by this component.
func (f boundedIO) Remove(string) error { return errors.New("maintenance file deletion disabled") }

// ExclusiveRewriteOutput is trusted FileIO provenance for the optional upstream
// patch. A UUID or a successful preflight HEAD is not proof of exclusive creation.
func (f boundedIO) ExclusiveRewriteOutput(name string) bool {
	f.b.mu.Lock()
	defer f.b.mu.Unlock()
	return f.b.exclusive[name]
}

func (f boundedIO) Create(name string) (icebergio.FileWriter, error) {
	if f.readOnly {
		return nil, errors.New("inspection cannot create files")
	}
	if f.metadataOnly && !strings.HasSuffix(name, ".avro") {
		return nil, errors.New("manifest maintenance cannot create payload files")
	}
	if err := f.ctx.Err(); err != nil {
		return nil, err
	}
	w, ok := f.IO.(icebergio.WriteFileIO)
	if !ok {
		return nil, errors.New("writable Iceberg IO required")
	}
	var out icebergio.FileWriter
	var err error
	if f.b.exclusive != nil {
		cloud, ok := f.IO.(*blobfs.FileIO)
		if !ok {
			return nil, errors.New("conditional creation requires qualified bucket FileIO")
		}
		// overwrite=true avoids a racy HEAD-then-PUT; IfNotExist supplies the
		// atomic condition on the actual upload, including multipart completion.
		opts := &blob.WriterOptions{IfNotExist: true}
		if f.b.attemptID != "" {
			opts.Metadata = map[string]string{attemptMetadata: f.b.attemptID}
		}
		out, err = cloud.NewWriter(f.ctx, name, true, opts)
	} else {
		out, err = w.Create(name)
	}
	if err != nil {
		return nil, err
	}
	return &boundedWriter{FileWriter: out, ctx: f.ctx, b: f.b, name: name}, nil
}
func (f boundedIO) WriteFile(name string, p []byte) error {
	w, err := f.Create(name)
	if err != nil {
		return err
	}
	_, err = w.Write(p)
	return errors.Join(err, w.Close())
}

type boundedFile struct {
	icebergio.File
	ctx          context.Context
	b            *budget
	metadata     bool
	manifestList bool
}

func (f *boundedFile) Read(p []byte) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	if err := f.b.reserve(int64(len(p)), f.metadata, false); err != nil {
		return 0, err
	}
	n, err := f.File.Read(p)
	f.b.refund(int64(len(p)-n), f.metadata, false)
	if f.manifestList {
		f.b.mu.Lock()
		f.b.stats.ManifestListBytes += int64(n)
		f.b.mu.Unlock()
	}
	return n, err
}
func (f *boundedFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	if err := f.b.reserve(int64(len(p)), f.metadata, false); err != nil {
		return 0, err
	}
	n, err := f.File.ReadAt(p, off)
	f.b.refund(int64(len(p)-n), f.metadata, false)
	if f.manifestList {
		f.b.mu.Lock()
		f.b.stats.ManifestListBytes += int64(n)
		f.b.mu.Unlock()
	}
	return n, err
}

type boundedWriter struct {
	icebergio.FileWriter
	ctx      context.Context
	b        *budget
	name     string
	failed   bool
	closed   bool
	closeErr error
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		w.failed = true
		return 0, err
	}
	if err := w.b.reserve(int64(len(p)), false, true); err != nil {
		w.failed = true
		return 0, err
	}
	n, err := w.FileWriter.Write(p)
	if err != nil || n != len(p) {
		w.failed = true
	}
	w.b.refund(int64(len(p)-n), false, true)
	return n, err
}
func (w *boundedWriter) Close() error {
	if w.closed {
		return w.closeErr
	}
	w.closed = true
	w.closeErr = w.FileWriter.Close()
	if w.closeErr == nil && !w.failed && w.ctx.Err() == nil && w.b.exclusive != nil {
		w.b.mu.Lock()
		w.b.exclusive[w.name] = true
		w.b.mu.Unlock()
	}
	return w.closeErr
}
func (w *boundedWriter) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{w}, r)
}
