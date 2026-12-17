package fileplane

import (
	"os"
	"path/filepath"
	"testing"

	iceio "github.com/apache/iceberg-go/io"
)

func TestStagedChecksumReadback(t *testing.T) {
	a := &auditIO{WriteFileIO: iceio.LocalFS{}}
	path := filepath.Join(t.TempDir(), "batch.parquet")
	if err := a.WriteFile(path, []byte("original")); err != nil {
		t.Fatal(err)
	}
	if err := a.Verify(); err != nil {
		t.Fatal(err)
	}
	if len(a.Files) != 1 || a.Files[0].Bytes != 8 {
		t.Fatal("incorrect staged evidence")
	}
	if err := os.WriteFile(path, []byte("changed!"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.Verify(); err == nil {
		t.Fatal("corrupt same-size staged file accepted")
	}
}
