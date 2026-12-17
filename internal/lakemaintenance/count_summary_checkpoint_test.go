package lakemaintenance

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func writeCheckpointFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range countSummaryCheckpointFiles {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("test-"+name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestCountSummaryCheckpointTransport(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var object []byte
	var puts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/bucket/warehouse/jsonstorage-count-checkpoints/v1/"+strings.Repeat("a", 64)+".tar" {
			t.Error("unexpected object key", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		switch r.Method {
		case "HEAD", "GET":
			if object == nil {
				w.WriteHeader(404)
				_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
				return
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(object)))
			if r.Method == "GET" {
				_, _ = w.Write(object)
			}
		case "PUT":
			if r.Header.Get("If-None-Match") != "*" {
				t.Error("checkpoint upload was not conditional")
			}
			if object != nil {
				w.WriteHeader(412)
				_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
				return
			}
			var err error
			object, err = io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			puts++
			w.Header().Set("ETag", `"fixture"`)
		default:
			w.WriteHeader(405)
		}
	}))
	defer server.Close()
	c := Config{S3Endpoint: server.URL, S3Region: "us-east-1", S3Key: "local", S3Secret: "local"}
	source := writeCheckpointFixture(t)
	q := CountSummaryCheckpointRequest{Action: "restore", Prefix: "s3://bucket/warehouse/jsonstorage-count-checkpoints/v1",
		Key: strings.Repeat("a", 64), Directory: filepath.Join(t.TempDir(), "restored")}
	if result, err := TransferCountSummaryCheckpoint(ctx, c, q); err != nil || result.Found {
		t.Fatal("missing checkpoint", result, err)
	}
	q.Action, q.Directory = "save", source
	for range 2 {
		if result, err := TransferCountSummaryCheckpoint(ctx, c, q); err != nil || !result.Found {
			t.Fatal("save/retry", result, err)
		}
	}
	q.Action, q.Directory = "restore", filepath.Join(t.TempDir(), "fresh-host")
	if result, err := TransferCountSummaryCheckpoint(ctx, c, q); err != nil || !result.Found {
		t.Fatal("restore", result, err)
	}
	for _, name := range countSummaryCheckpointFiles {
		wire, err := os.ReadFile(filepath.Join(q.Directory, name))
		if err != nil || string(wire) != "test-"+name {
			t.Fatal("restored bytes differ", name, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if puts != 1 {
		t.Fatal("retry rewrote immutable object", puts)
	}
}

func TestCountSummaryCheckpointArchiveRejectsUnsafeOrPartial(t *testing.T) {
	for _, mode := range []string{"truncated", "traversal", "symlink", "duplicate", "extra"} {
		t.Run(mode, func(t *testing.T) {
			var wire bytes.Buffer
			writer := tar.NewWriter(&wire)
			names := append([]string(nil), countSummaryCheckpointFiles...)
			if mode == "traversal" {
				names[0] = "../manifest.json"
			} else if mode == "duplicate" {
				names[1] = names[0]
			} else if mode == "extra" {
				names = append(names, "extra")
			}
			for _, name := range names {
				header := &tar.Header{Name: name, Typeflag: tar.TypeReg, Size: 1}
				if mode == "symlink" {
					header.Typeflag, header.Linkname, header.Size = tar.TypeSymlink, "elsewhere", 0
				}
				if err := writer.WriteHeader(header); err != nil {
					t.Fatal(err)
				}
				if mode != "symlink" {
					_, _ = writer.Write([]byte{'x'})
				}
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			payload := wire.Bytes()
			if mode == "truncated" {
				payload = payload[:600]
			}
			destination := filepath.Join(t.TempDir(), "checkpoint")
			if err := restoreCountSummaryArchive(context.Background(), bytes.NewReader(payload), destination); err == nil {
				t.Fatal("invalid archive accepted")
			}
			if _, err := os.Stat(destination); !os.IsNotExist(err) {
				t.Fatal("partial checkpoint became visible", err)
			}
		})
	}
}

func TestCountSummaryCheckpointMinIOOrS3(t *testing.T) {
	if os.Getenv("COUNT_CHECKPOINT_INTEGRATION") != "1" {
		t.Skip("explicit bucket checkpoint qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c := Config{S3Endpoint: os.Getenv("LAKE_MAINTENANCE_S3_ENDPOINT"), S3Region: os.Getenv("LAKE_MAINTENANCE_S3_REGION"),
		S3Key: os.Getenv("LAKE_MAINTENANCE_S3_KEY"), S3Secret: os.Getenv("LAKE_MAINTENANCE_S3_SECRET")}
	source := writeCheckpointFixture(t)
	// Cross the 8-MiB multipart boundary without retaining the payload in RAM.
	file, err := os.OpenFile(filepath.Join(source, "values.parquet"), os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, err = io.CopyN(file, strings.NewReader(strings.Repeat("p", 1<<20)), 1<<20); err != nil {
			t.Fatal(err)
		}
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	q := CountSummaryCheckpointRequest{Action: "save", Prefix: os.Getenv("COUNT_CHECKPOINT_PREFIX"),
		Key: fmt.Sprintf("%064x", time.Now().UnixNano()), Directory: source}
	bucket, key, err := countSummaryCheckpointLocation(q)
	if err != nil {
		t.Fatal(err)
	}
	client, err := objectClient(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	}()
	for range 2 {
		if result, err := TransferCountSummaryCheckpoint(ctx, c, q); err != nil || !result.Found {
			t.Fatal("multipart save/retry", result, err)
		}
	}
	q.Action, q.Directory = "restore", filepath.Join(t.TempDir(), "fresh-host")
	if result, err := TransferCountSummaryCheckpoint(ctx, c, q); err != nil || !result.Found {
		t.Fatal("multipart restore", result, err)
	}
	for _, name := range countSummaryCheckpointFiles {
		before, _ := os.ReadFile(filepath.Join(source, name))
		after, err := os.ReadFile(filepath.Join(q.Directory, name))
		if err != nil || !bytes.Equal(before, after) {
			t.Fatal("multipart exact bytes", name, err)
		}
	}
	t.Log("CHECKPOINT_MULTIPART_EXACT save_retry=true restored_bytes_exact=true")
}
