package lakemaintenance

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	iceio "github.com/apache/iceberg-go/io"
)

func TestManifestCacheBoundaries(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "a.avro")
	payload := filepath.Join(dir, "a.parquet")
	for _, p := range []string{manifest, payload} {
		if e := os.WriteFile(p, []byte("abcde"), 0600); e != nil {
			t.Fatal(e)
		}
	}
	b := &budget{limits: DefaultBudgets(), manifests: &manifestCache{limit: 5}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := boundedIO{IO: iceio.LocalFS{}, ctx: ctx, b: b}
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, e := f.Open(manifest)
			if e != nil {
				t.Error(e)
				return
			}
			defer r.Close()
			got, e := io.ReadAll(r)
			if e != nil || string(got) != "abcde" {
				t.Error(string(got), e)
			}
		}()
	}
	wg.Wait()
	if got := b.snapshot(); got.Opens != 1 || got.MetadataCacheHits != 11 || got.ReadBytes != 5 || b.manifests.size != 5 {
		t.Fatal(got)
	}
	first, _ := f.Open(manifest)
	second, _ := f.Open(manifest)
	var x [1]byte
	first.Read(x[:])
	if x[0] != 'a' {
		t.Fatal(x)
	}
	first.Read(x[:])
	if x[0] != 'b' {
		t.Fatal(x)
	}
	second.Read(x[:])
	if x[0] != 'a' {
		t.Fatal("shared reader position")
	}
	first.Close()
	second.Close()
	for i := 0; i < 2; i++ {
		r, e := f.Open(payload)
		if e != nil {
			t.Fatal(e)
		}
		io.ReadAll(r)
		r.Close()
	}
	if b.snapshot().Opens != 3 {
		t.Fatal("payload cached")
	}
	cached, _ := f.Open(manifest)
	cancel()
	if _, e := cached.Read(x[:]); !errors.Is(e, context.Canceled) {
		t.Fatal("cached read ignored cancellation", e)
	}
	cached.Close()
	if _, e := f.Open(manifest); !errors.Is(e, context.Canceled) {
		t.Fatal("cached hit ignored cancellation", e)
	}
	// A job with a smaller cache falls back to budgeted IO, not more memory.
	b = &budget{limits: DefaultBudgets(), manifests: &manifestCache{limit: 4}}
	f = boundedIO{IO: iceio.LocalFS{}, ctx: context.Background(), b: b}
	for i := 0; i < 2; i++ {
		r, e := f.Open(manifest)
		if e != nil {
			t.Fatal(e)
		}
		io.ReadAll(r)
		r.Close()
	}
	if b.snapshot().Opens != 2 || b.manifests.size != 0 {
		t.Fatal("cache cap bypassed")
	}
	b = &budget{limits: DefaultBudgets(), manifests: &manifestCache{limit: 5}}
	b.limits.ReadBytes = 4
	f = boundedIO{IO: iceio.LocalFS{}, ctx: context.Background(), b: b}
	if _, e := f.Open(manifest); !errors.Is(e, ErrBudget) || len(b.manifests.entries) != 0 {
		t.Fatal("failed read cached/budget bypassed", e)
	}
}
