package lakemaintenance

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
)

func TestBudget(t *testing.T) {
	b := &budget{limits: DefaultBudgets()}
	b.limits.ReadBytes = 10
	b.limits.MetadataBytes = 6
	b.limits.Opens = 1
	if b.open() != nil || !errors.Is(b.open(), ErrBudget) {
		t.Fatal("open cap")
	}
	if b.reserve(6, true, false) != nil || !errors.Is(b.reserve(1, true, false), ErrBudget) {
		t.Fatal("metadata cap")
	}
	b.refund(2, true, false)
	if b.reserve(6, false, false) != nil || !errors.Is(b.reserve(1, false, false), ErrBudget) {
		t.Fatal("total read cap")
	}
	if b.snapshot().ReadBytes != 10 || b.snapshot().MetadataBytes != 4 {
		t.Fatal(b.snapshot())
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !errors.Is(b.reserve(1, false, false), ErrBudget) {
				t.Error("concurrent overrun")
			}
		}()
	}
	wg.Wait()
}

type namedFormat struct {
	iceberg.DataFile
	format iceberg.FileFormat
}

func (f namedFormat) FileFormat() iceberg.FileFormat { return f.format }

func TestParquetNormalization(t *testing.T) {
	for _, name := range []iceberg.FileFormat{"parquet", "PARQUET", "Parquet"} {
		f, err := normalizeParquet(namedFormat{format: name})
		if err != nil || f.FileFormat() != iceberg.ParquetFile {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for _, name := range []iceberg.FileFormat{"", "avro", "orc", "parquet "} {
		if _, err := normalizeParquet(namedFormat{format: name}); err == nil {
			t.Fatalf("unqualified format accepted: %q", name)
		}
	}
	if _, err := normalizeParquet(nil); err == nil {
		t.Fatal("nil file accepted")
	}
}
func TestCatalogBodyBound(t *testing.T) {
	r := &catalogBody{ReadCloser: io.NopCloser(bytes.NewReader([]byte("abcd"))), left: 3}
	b, err := io.ReadAll(r)
	if string(b) != "abc" || !errors.Is(err, ErrBudget) {
		t.Fatalf("%q %v", b, err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCatalogTransportObservesTopLevelIdempotency(t *testing.T) {
	transport := &catalogTransport{base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := []byte(`{"defaults":{"prefix":"warehouse"},"overrides":{},"idempotency-key-lifetime":"PT30M"}`)
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: r}, nil
	})}
	req, _ := http.NewRequest(http.MethodGet, "http://catalog/v1/config", nil)
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := io.ReadAll(resp.Body)
	if err != nil || !transport.idempotency.Load() || !bytes.Contains(wire, []byte(`"PT30M"`)) {
		t.Fatal("catalog idempotency capability was not preserved", transport.idempotency.Load(), string(wire), err)
	}
}
func TestBudgetConfiguration(t *testing.T) {
	b := DefaultBudgets()
	if !b.valid() {
		t.Fatal("defaults")
	}
	b.DataFiles++
	if b.valid() {
		t.Fatal("raising cap")
	}
	b = DefaultBudgets()
	b.MetadataBytes = 1
	if !b.valid() {
		t.Fatal("lowering cap")
	}
}

func TestBoundedFileIO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "manifest.avro")
	if err := os.WriteFile(path, []byte("abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	b := &budget{limits: DefaultBudgets()}
	b.limits.MetadataBytes = 3
	b.limits.WriteBytes = 3
	fs := boundedIO{IO: icebergio.LocalFS{}, ctx: context.Background(), b: b}
	r, err := fs.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	buf := make([]byte, 3)
	if n, e := r.ReadAt(buf, 1); n != 3 || e != nil || string(buf) != "bcd" {
		t.Fatalf("read: %d %v %q", n, e, buf)
	}
	if _, e := r.Read(buf[:1]); !errors.Is(e, ErrBudget) {
		t.Fatal("read bypassed metadata budget", e)
	}
	w, err := fs.Create(filepath.Join(filepath.Dir(path), "output"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, e := w.Write([]byte("abc")); e != nil {
		t.Fatal(e)
	}
	if _, e := io.Copy(w, bytes.NewReader([]byte("d"))); !errors.Is(e, ErrBudget) {
		t.Fatal("copy bypassed write budget", e)
	}
	if fs.Remove(path) == nil {
		t.Fatal("physical deletion allowed")
	}
	if b.snapshot().WriteBytes != 3 || b.snapshot().ReadBytes != 3 {
		t.Fatal(b.snapshot())
	}
}
