package lakemaintenance

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"strings"
	"sync"

	iceio "github.com/apache/iceberg-go/io"
)

// One snapshot-bound job, immutable Avro objects only. This is neither a catalog
// cache nor a payload cache. Every miss consumes the existing physical IO budget;
// hits are reported separately. No cache survives a job or its snapshot binding.
type manifestCache struct {
	mu          sync.Mutex
	limit, size int64
	entries     map[string]manifestBytes
}
type manifestBytes struct {
	data []byte
	info fs.FileInfo
}
type manifestReader struct {
	reader *bytes.Reader
	info   fs.FileInfo
	ctx    context.Context
}

func (r *manifestReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.reader.Read(p)
}
func (r *manifestReader) ReadAt(p []byte, off int64) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.reader.ReadAt(p, off)
}
func (r *manifestReader) Seek(off int64, whence int) (int64, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.reader.Seek(off, whence)
}

func (r *manifestReader) Stat() (fs.FileInfo, error) { return r.info, nil }
func (r *manifestReader) Close() error               { return nil }

func (f boundedIO) Open(name string) (iceio.File, error) {
	if err := f.ctx.Err(); err != nil {
		return nil, err
	}
	c := f.b.manifests
	if c == nil || !strings.HasSuffix(name, ".avro") {
		return f.openUncached(name)
	}
	// Serialize cold metadata loads to bound both resident and in-flight bytes.
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := f.ctx.Err(); err != nil {
		return nil, err
	}
	if e, ok := c.entries[name]; ok {
		f.b.mu.Lock()
		f.b.stats.MetadataCacheHits++
		f.b.mu.Unlock()
		return &manifestReader{bytes.NewReader(e.data), e.info, f.ctx}, nil
	}
	source, err := f.openUncached(name)
	if err != nil {
		return nil, err
	}
	info, err := source.Stat()
	if err != nil {
		source.Close()
		return nil, err
	}
	if info.Size() < 0 || info.Size() > c.limit-c.size {
		return source, nil
	}
	data, err := io.ReadAll(io.LimitReader(source, info.Size()+1))
	err = errors.Join(err, source.Close(), f.ctx.Err())
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != info.Size() {
		return nil, errors.New("immutable manifest size changed")
	}
	if c.entries == nil {
		c.entries = map[string]manifestBytes{}
	}
	c.entries[name] = manifestBytes{data, info}
	c.size += int64(len(data))
	return &manifestReader{bytes.NewReader(data), info, f.ctx}, nil
}
