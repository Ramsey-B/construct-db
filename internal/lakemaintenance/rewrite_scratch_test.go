package lakemaintenance

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	iceio "github.com/apache/iceberg-go/io"
)

type failedRewriteClose struct{ iceio.FileWriter }

func (w failedRewriteClose) Close() error {
	return errors.Join(w.FileWriter.Close(), errors.New("upload not acknowledged"))
}

type failedRewriteIO struct{ iceio.LocalFS }

func (f failedRewriteIO) Create(name string) (iceio.FileWriter, error) {
	w, err := f.LocalFS.Create(name)
	if err != nil {
		return nil, err
	}
	return failedRewriteClose{w}, nil
}

func TestRewriteScratchPublicationAndBounds(t *testing.T) {
	for _, mode := range []string{"acknowledged", "failed-upload", "over-budget", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var remote iceio.IO = iceio.LocalFS{}
			if mode == "failed-upload" {
				remote = failedRewriteIO{}
			}
			s := &rewriteScratch{IO: remote, ctx: ctx, dir: t.TempDir(), paths: map[string]string{}, limit: 3}
			name := filepath.Join(t.TempDir(), "output.parquet")
			w, err := s.Create(name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = io.Copy(w, bytes.NewBufferString("abc")); err != nil {
				t.Fatal(err)
			}
			if s.localRewritePath(name) != "" {
				t.Fatal("unacknowledged output admitted")
			}
			if mode == "over-budget" {
				if _, err = w.Write([]byte("d")); !errors.Is(err, ErrBudget) {
					t.Fatal(err)
				}
			}
			if mode == "cancelled" {
				cancel()
			}
			err = w.Close()
			if mode != "acknowledged" {
				if err == nil || s.localRewritePath(name) != "" {
					t.Fatal("failed output admitted", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(s.localRewritePath(name))
			if err != nil || string(data) != "abc" {
				t.Fatal(string(data), err)
			}
			if _, err = s.Create(name); err == nil {
				t.Fatal("immutable staged output overwritten")
			}
			if s.used != 3 {
				t.Fatal(s.used)
			}
		})
	}
}
