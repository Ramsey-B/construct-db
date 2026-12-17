package lakemaintenance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// Disposable, job-local disk copies of exactly the selected inputs and
// successfully uploaded outputs. The rewrite and exact verifier share these
// bytes; neither performs another full bucket read. No cache survives the job,
// and commit still uses the original, metered catalog/FileIO.
type rewriteScratch struct {
	iceio.IO
	ctx         context.Context
	dir         string
	mu          sync.Mutex
	paths       map[string]string
	used, limit int64
}

func stageRecordRewrite(ctx context.Context, tbl *table.Table, selected []table.FileScanTask, limits Budgets, layout ...string) (*table.Table, func(), error) {
	if !recordContentSchema(tbl.Schema()) && (len(layout) == 0 || layout[0] != OccurrenceDataLayoutV1) {
		return tbl, func() {}, nil
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, nil, err
	}
	dir, err := os.MkdirTemp("", "lake-record-rewrite-")
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	scratch := &rewriteScratch{IO: fs, ctx: ctx, dir: dir, paths: map[string]string{}, limit: limits.InputBytes + limits.WriteBytes}
	seen := map[string]int64{}
	for _, task := range selected {
		for _, f := range append([]iceberg.DataFile{task.File}, task.DeleteFiles...) {
			if size, ok := seen[f.FilePath()]; ok {
				if size != f.FileSizeBytes() {
					cleanup()
					return nil, nil, errors.New("inconsistent rewrite input size")
				}
				continue
			}
			size := f.FileSizeBytes()
			if size < 0 || size > limits.InputBytes-scratch.used {
				cleanup()
				return nil, nil, ErrBudget
			}
			if err = scratch.stage(f.FilePath(), size); err != nil {
				cleanup()
				return nil, nil, err
			}
			seen[f.FilePath()] = size
		}
	}
	return table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), func(context.Context) (iceio.IO, error) { return scratch, nil }, nil), cleanup, nil
}

func (s *rewriteScratch) stage(name string, size int64) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	in, err := s.IO.Open(name)
	if err != nil {
		return err
	}
	out, err := os.CreateTemp(s.dir, "input-*.parquet")
	if err != nil {
		in.Close()
		return err
	}
	n, copyErr := io.Copy(out, io.LimitReader(in, size+1))
	err = errors.Join(copyErr, out.Close(), in.Close(), s.ctx.Err())
	if err != nil {
		return err
	}
	if n != size {
		return errors.New("rewrite input size differs from manifest")
	}
	s.paths[name], s.used = out.Name(), s.used+n
	return nil
}

func (s *rewriteScratch) localRewritePath(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paths[name]
}

func (s *rewriteScratch) Open(name string) (iceio.File, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if path := s.localRewritePath(name); path != "" {
		return os.Open(path)
	}
	return s.IO.Open(name)
}

func (s *rewriteScratch) Create(name string) (iceio.FileWriter, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if !strings.HasSuffix(name, ".parquet") {
		return nil, errors.New("rewrite scratch only accepts Parquet outputs")
	}
	if s.localRewritePath(name) != "" {
		return nil, errors.New("rewrite cannot overwrite an input")
	}
	writable, ok := s.IO.(iceio.WriteFileIO)
	if !ok {
		return nil, errors.New("rewrite requires writable FileIO")
	}
	local, err := os.CreateTemp(s.dir, "output-*.parquet")
	if err != nil {
		return nil, err
	}
	remote, err := writable.Create(name)
	if err != nil {
		local.Close()
		return nil, err
	}
	return &rewriteOutput{scratch: s, name: name, local: local, remote: remote}, nil
}

func (s *rewriteScratch) WriteFile(name string, data []byte) error {
	w, err := s.Create(name)
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	return errors.Join(err, w.Close())
}

// Preserve conditional-creation provenance; a scratch copy is not authority to
// overwrite any remote file or to remove it during rollback.
func (s *rewriteScratch) ExclusiveRewriteOutput(name string) bool {
	p, ok := s.IO.(interface{ ExclusiveRewriteOutput(string) bool })
	return ok && p.ExclusiveRewriteOutput(name)
}

type rewriteOutput struct {
	scratch *rewriteScratch
	name    string
	local   *os.File
	remote  iceio.FileWriter
	err     error
	closed  bool
}

func (w *rewriteOutput) Write(p []byte) (int, error) {
	if w.closed {
		return 0, os.ErrClosed
	}
	if w.err != nil {
		return 0, w.err
	}
	if w.err = w.scratch.ctx.Err(); w.err != nil {
		return 0, w.err
	}
	w.scratch.mu.Lock()
	if int64(len(p)) > w.scratch.limit-w.scratch.used {
		w.err = ErrBudget
	} else {
		w.scratch.used += int64(len(p))
	}
	w.scratch.mu.Unlock()
	if w.err != nil {
		return 0, w.err
	}
	n, err := w.remote.Write(p)
	if err != nil || n != len(p) {
		w.err = errors.Join(err, io.ErrShortWrite)
		return n, w.err
	}
	n, err = w.local.Write(p)
	if err != nil || n != len(p) {
		w.err = errors.Join(err, io.ErrShortWrite)
	}
	return n, w.err
}

func (w *rewriteOutput) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{w}, r)
}

func (w *rewriteOutput) Close() error {
	if w.closed {
		return w.err
	}
	w.closed = true
	w.err = errors.Join(w.err, w.remote.Close(), w.local.Close(), w.scratch.ctx.Err())
	if w.err != nil {
		return fmt.Errorf("rewrite output not acknowledged: %w", w.err)
	}
	w.scratch.mu.Lock()
	w.scratch.paths[w.name] = w.local.Name()
	w.scratch.mu.Unlock()
	return nil
}
