package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

type largeStreamDocument struct {
	size           int64
	prefix, suffix string
}

type interruptedStreamDocument struct{ largeStreamDocument }

func (d interruptedStreamDocument) ReadAt(buf []byte, offset int64) (int, error) {
	if offset >= projectionPartBytes {
		return 0, errors.New("synthetic upload interruption")
	}
	return d.largeStreamDocument.ReadAt(buf, offset)
}

func (d largeStreamDocument) ReadAt(buf []byte, offset int64) (int, error) {
	if offset >= d.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(buf)), d.size-offset))
	for i := range buf[:n] {
		buf[i] = 'x'
	}
	if offset < int64(len(d.prefix)) {
		copy(buf[:n], d.prefix[offset:])
	}
	tail := d.size - int64(len(d.suffix))
	if offset+int64(n) > tail {
		copy(buf[max(0, tail-offset):n], d.suffix[max(0, offset-tail):])
	}
	if n < len(buf) {
		return n, io.EOF
	}
	return n, nil
}

// This transport and preparation control keeps the tested data off heap.
// Production publication, pins and API query routing are separate obligations.
func TestLargeStreamBucketPreparation(t *testing.T) {
	if os.Getenv("LARGE_STREAM_BUCKET_TEST") != "1" {
		t.Skip("explicit local object-store qualification required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := s3.NewFromConfig(aws.Config{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("count-task-test", "count-task-local-test", "")}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("http://objects:9000")
		o.UsePathStyle = true
	})
	bucket := "trino-application"
	prefix := fmt.Sprintf("stream-preparation-test/%d/", time.Now().UnixNano())
	rawKey, factsKey := prefix+"record.json", prefix+"facts.parquet"
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		for _, key := range []string{rawKey, factsKey} {
			if _, err := client.DeleteObject(clean, &s3.DeleteObjectInput{Bucket: &bucket, Key: aws.String(key)}); err != nil {
				t.Errorf("clean up synthetic fixture: %v", err)
			}
		}
	}()
	document := largeStreamDocument{size: 1 << 30, prefix: `{"payload":"`,
		suffix: `","tail":[{"owner":"red","n":9007199254740993},{"owner":"blue","n":17}]}`}
	hash := sha256.New()
	if err := jsonprofile.ValidateReader(ctx, io.TeeReader(io.NewSectionReader(document, 0, document.size), hash)); err != nil {
		t.Fatal("raw admission validation", err)
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	publisher := &projectionPublisher{client: client, bucket: bucket}
	if err := publisher.publishVerifiedBytes(ctx, rawKey, interruptedStreamDocument{document}, document.size, hash.Sum(nil)); err == nil {
		t.Fatal("interrupted stream became visible")
	}
	remaining, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: &bucket, Prefix: &rawKey})
	if err != nil || len(remaining.Uploads) != 0 {
		t.Fatal("interrupted upload was not aborted", err)
	}
	if _, err = client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &bucket, Key: &rawKey}); err == nil {
		t.Fatal("interrupted upload left a readable object")
	}
	start := time.Now()
	if err := publisher.publishVerifiedBytes(ctx, rawKey, document, document.size, hash.Sum(nil)); err != nil {
		t.Fatal(err)
	}
	t.Logf("uploaded %d bytes in %s", document.size, time.Since(start))

	openRaw := func() io.ReadCloser {
		t.Helper()
		out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &rawKey})
		if err != nil || aws.ToInt64(out.ContentLength) != document.size || out.Metadata[projectionDigestKey] != digest {
			t.Fatalf("raw object binding: %v", err)
		}
		t.Cleanup(func() { _ = out.Body.Close() })
		return out.Body
	}
	scope := fieldvalue.Scope{Tenant: "stream-test", Namespace: "test", Collection: "records"}
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: scope.Tenant, CollectionID: scope.Collection}, Slice: "record", Snapshot: digest}
	profile, err := jsonprofile.New(source, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	hash.Reset()
	body := openRaw()
	err = profile.ObserveReader(ctx, io.TeeReader(body, hash))
	closeErr := body.Close()
	if err != nil || closeErr != nil || hex.EncodeToString(hash.Sum(nil)) != digest {
		t.Fatal("streamed profiling and original byte verification", err, closeErr)
	}
	catalog, err := fieldvalue.CatalogFromSummary(scope.Namespace, profile.Summary())
	if err != nil {
		t.Fatal(err)
	}
	numberPath, ownerPath := `$["tail"][]["n"]`, `$["tail"][]["owner"]`
	number, owner := catalog.Fields[numberPath], catalog.Fields[ownerPath]
	catalog.Fields = map[string]fieldvalue.FieldSpec{numberPath: number, ownerPath: owner}
	local := filepath.Join(t.TempDir(), "facts.parquet")
	sink, err := newFieldValueOccurrenceSink(local, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.abort()
	record := fieldvalue.Record{Scope: scope, ID: "one", Revision: 1, ContentProof: digest,
		Source: fieldvalue.SourceCut{TableUUID: "stream-control", Snapshot: digest}}
	extractor := fieldvalue.Extractor{DigestKeyID: "fixture", DigestKey: []byte("0123456789abcdef0123456789abcdef"), RetainValues: true}
	body = openRaw()
	hash.Reset()
	err = extractor.ExtractSelectedReader(ctx, catalog, record, io.TeeReader(body, hash),
		func(o fieldvalue.Occurrence) error { return appendFieldValueOccurrence(sink, o) })
	closeErr = body.Close()
	if err != nil || closeErr != nil || hex.EncodeToString(hash.Sum(nil)) != digest {
		t.Fatal("streamed typed preparation and original byte verification", err, closeErr)
	}
	file, err := sink.finish()
	if err != nil || file.Rows != 4 {
		t.Fatal("typed rows", file.Rows, err)
	}
	facts := "s3://" + bucket + "/" + factsKey
	if err = publisher.publish(ctx, facts, local); err != nil {
		t.Fatal(err)
	}
	db, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var sum string
	var count int64
	err = db.QueryRowContext(ctx, `WITH facts AS (
 SELECT * FROM read_parquet(?) WHERE tenant=? AND collection=? AND content_proof=? AND source_snapshot=? AND record_revision=1
) SELECT count(*),CAST(sum(CAST(n.canonical_value AS HUGEINT)) AS VARCHAR)
FROM facts n JOIN facts o USING(record_id,array_field_lineage,array_ordinal_lineage)
WHERE n.field_id=? AND n.value_type='integer' AND o.field_id=? AND o.canonical_value='red'`,
		facts, scope.Tenant, scope.Collection, digest, digest, number.ID, owner.ID).Scan(&count, &sum)
	if err != nil || count != 1 || sum != "9007199254740993" {
		t.Fatal("late correlated aggregate", count, sum, err)
	}
	t.Logf("verified original digest and exact late-array sum %s from %d Parquet occurrences in %s", sum, file.Rows, time.Since(start))
}
