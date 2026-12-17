package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
)

func TestVerifiedExternalBodyWithholdsFinalChunk(t *testing.T) {
	want := "0123456789"
	for _, test := range []struct {
		name, object string
		valid        bool
	}{
		{"exact", want, true},
		{"changed", "0123456788", false},
		{"short", "012345678", false},
		{"long", want + "a", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader := &verifiedExternalBody{
				body: strings.NewReader(test.object), want: externalPayload{size: int64(len(want)), digest: sha256.Sum256([]byte(want))},
				remaining: int64(len(want)), hash: sha256.New(),
			}
			prefix := make([]byte, 4)
			if _, err := io.ReadFull(reader, prefix); err != nil || string(prefix) != want[:4] {
				t.Fatalf("prefix %q: %v", prefix, err)
			}
			tail, err := io.ReadAll(reader)
			if test.valid && (err != nil || string(tail) != want[4:]) {
				t.Fatalf("exact tail %q: %v", tail, err)
			}
			if !test.valid && (!errors.Is(err, ErrEvidence) || len(tail) != 0) {
				t.Fatalf("unverified tail %q: %v", tail, err)
			}
		})
	}
}

// This control uses the normal Iceberg batch MERGE and actual PostgreSQL cut
// execution tracking. External input here is prepared below HTTP admission.
func TestExternalPayloadIcebergLifecycle(t *testing.T) {
	if os.Getenv("LARGE_STREAM_ICEBERG_TEST") != "1" {
		t.Skip("explicit local bucket and Iceberg qualification required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	namespace := fmt.Sprintf("external_payload_%d", time.Now().UnixNano())
	load, err := indexCostLoader(ctx, namespace)
	must(err)
	store, err := New(completeQueryWriterOpen, "lake", namespace)
	must(err)
	store, err = store.WithPublicationSnapshotLoader(load)
	must(err)
	makeClient := func(key, secret string) *s3.Client {
		return s3.NewFromConfig(aws.Config{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider(key, secret, "")}, func(o *s3.Options) {
			o.BaseEndpoint = aws.String("http://objects:9000")
			o.UsePathStyle = true
		})
	}
	writer := makeClient("count-task-test", "count-task-local-test")
	bucket := "trino-application"
	store, err = store.WithProjectionObjectWriter(writer, bucket)
	must(err)
	store.externalPayloads = makeClient("constructdb-reader-test", "constructdb-reader-local-test")
	control, err := sql.Open("pgx", "postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable")
	must(err)
	defer control.Close()
	admission, err := NewAdmission(control, store, namespace)
	must(err)
	must(admission.Init(ctx))
	reader, err := NewQueryReader(admission, load, QueryReaderOptions{ProtectCuts: true, ReuseEngine: true, Open: completeQueryReaderOpen})
	must(err)
	defer reader.Close()
	api := &CollectionAPI{admission: admission, reader: reader}
	collection := jsonprofile.Collection{TenantID: "stream-test", CollectionID: "records"}
	must(store.EnsureCollection(ctx, collection))
	key := jsonprofile.RecordKey{Collection: collection, RecordID: "one"}
	input := Mutation{Key: key, OperationID: "original"}
	physical, err := tableName(collection)
	must(err)
	initial, err := load(ctx, physical)
	must(err)
	objectKey := externalPayloadKey(initial.TableUUID, key, 1, input.OperationID)
	defer func() {
		// Only this test's exact object. No reachability cleanup is being tested.
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := writer.DeleteObject(clean, &s3.DeleteObjectInput{Bucket: &bucket, Key: &objectKey}); err != nil {
			t.Errorf("clean isolated payload fixture: %v", err)
		}
	}()
	if _, err := store.prepareExternalMutation(ctx, input, strings.NewReader(`{"short":true}`), 1<<30); !errors.Is(err, ErrEvidence) {
		t.Fatalf("short valid JSON accepted as one GiB: %v", err)
	}
	unchanged, err := load(ctx, physical)
	must(err)
	if unchanged.SnapshotID != initial.SnapshotID {
		t.Fatal("invalid upload advanced the Iceberg snapshot")
	}
	document := largeStreamDocument{size: 1 << 30, prefix: `{"payload":"`, suffix: `","tail":[{"owner":"red","n":9007199254740993}]}`}
	prepared, err := store.prepareExternalMutation(ctx, input, document, document.size)
	must(err)
	if len(prepared.Raw) != 0 || prepared.external.payload.size != document.size {
		t.Fatal("oversized original reached buffered staging")
	}
	differentOperation := prepared
	differentOperation.OperationID = "different-operation"
	if _, err := store.Apply(ctx, differentOperation); !errors.Is(err, ErrEvidence) {
		t.Fatalf("prepared upload reused under a different operation: %v", err)
	}
	result, err := store.Apply(ctx, prepared)
	must(err)
	if result.Revision != 1 || result.Replayed || result.verifiedSnapshot == nil {
		t.Fatal("first commit not independently verified", result)
	}
	replay, err := store.Apply(ctx, prepared)
	must(err)
	if !replay.Replayed || replay.Revision != 1 {
		t.Fatal("identical replay did not reuse the same revision", replay)
	}
	changed := prepared
	wrongPayload := *prepared.external
	wrongPayload.payload.digest[0] ^= 1
	changed.external = &wrongPayload
	if _, err := store.Apply(ctx, changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("different digest accepted under original operation: %v", err)
	}
	afterRetry, err := load(ctx, physical)
	must(err)
	if afterRetry.SnapshotID != result.verifiedSnapshot.SnapshotID {
		t.Fatal("replay or conflict wrote a new snapshot")
	}
	t.Logf("prepared and published %d bytes in %s", document.size, time.Since(start))
	capture := func() QueryCut {
		t.Helper()
		cut, err := reader.Capture(ctx, key.TenantID, []string{key.CollectionID}, nil)
		must(err)
		return cut
	}
	retained := capture()
	defer reader.ReleaseCut(context.Background(), retained)
	replacement := []byte(`{"tail":[{"owner":"blue","n":17}]}`)
	var digest [sha256.Size]byte
	must(api.readRawBody(ctx, retained, key, func(revision, size int64, body io.Reader) error {
		if revision != 1 || size != document.size {
			return errors.New("pinned lookup resolved a different row")
		}
		var uses int
		if err := control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1 AND token=$2`, namespace, retained.pin).Scan(&uses); err != nil || uses != 1 {
			return fmt.Errorf("body has no active use: %d (%v)", uses, err)
		}
		h := sha256.New()
		if _, err := io.CopyN(h, body, 64<<10); err != nil {
			return err
		}
		// Concurrent with the original transfer. The query engine has already
		// returned its lease, while the retained cut's execution remains active.
		if _, err := store.Apply(ctx, Mutation{Key: key, OperationID: "replace", ExpectedRevision: 1, Raw: replacement}); err != nil {
			return err
		}
		if n, err := io.Copy(h, body); err != nil || n != size-(64<<10) {
			return fmt.Errorf("original stream tail %d: %v", n, err)
		}
		h.Sum(digest[:0])
		return nil
	}))
	if digest != prepared.external.payload.digest {
		t.Fatal("pinned read after replacement returned different bytes")
	}
	current := capture()
	row, err := api.readRaw(ctx, current, key)
	must(err)
	must(reader.ReleaseCut(ctx, current))
	if row.Revision != 2 || !bytes.Equal(row.Raw, replacement) {
		t.Fatal("current point lookup did not return the inline replacement")
	}
	_, err = store.Apply(ctx, Mutation{Key: key, OperationID: "delete", ExpectedRevision: 2, Delete: true})
	must(err)
	deleted := capture()
	_, err = api.readRaw(ctx, deleted, key)
	must(reader.ReleaseCut(ctx, deleted))
	if !errors.Is(err, collectionapi.ErrMissing) {
		t.Fatalf("current lookup after deletion: %v", err)
	}
	must(api.readRawBody(ctx, retained, key, func(revision, size int64, body io.Reader) error {
		n, err := io.Copy(io.Discard, body)
		if revision != 1 || n != size || size != document.size {
			return errors.New("missing original bytes on retained cut after delete")
		}
		return err
	}))
	var uses int
	must(control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1 AND token=$2`, namespace, retained.pin).Scan(&uses))
	if uses != 0 {
		t.Fatal("finished read retained a live execution", uses)
	}
	t.Logf("replay, digest conflict, inline replacement and delete verified; original pinned bytes survived both changes in %s", time.Since(start))
}
