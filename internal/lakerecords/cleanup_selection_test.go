package lakerecords

import (
	"bytes"
	"compress/gzip"
	"errors"
	"testing"
)

func TestRetentionPayloadPath(t *testing.T) {
	metadata := "s3://bucket/table/metadata/v1.metadata.json"
	if !retentionPayloadPath(metadata, "s3://bucket/table/data/a.parquet") {
		t.Fatal("valid table path rejected")
	}
	for _, file := range []string{"s3://other/table/data/a.parquet", "s3://bucket/other/data/a.parquet", "s3://bucket/table/data/../data/a.parquet", "s3://bucket/table/data/%2e%2e/a.parquet", "s3://bucket/table/data/a.parquet?versionId=x", "s3://bucket/table/data/a.parquet#x", "s3://user@bucket/table/data/a.parquet", "file:///table/data/a.parquet", "s3://bucket/table/metadata/v1.metadata.json", "s3://bucket/table/data/a.parquet\n", "s3://bucket/table/data//a.parquet", "s3://bucket/table/data/\\a.parquet"} {
		if retentionPayloadPath(metadata, file) {
			t.Fatal("unsafe path accepted", file)
		}
	}
}

func TestRetentionMetadataDecoding(t *testing.T) {
	raw := []byte(`{"format-version":2}`)
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	_, _ = w.Write(raw)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, input := range [][]byte{raw, b.Bytes()} {
		got, err := retentionMetadataJSON(input, 1024)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatal(got, err)
		}
	}
	if _, err := retentionMetadataJSON(b.Bytes()[:len(b.Bytes())-2], 1024); err == nil {
		t.Fatal("truncated gzip accepted")
	}
	var bomb bytes.Buffer
	w = gzip.NewWriter(&bomb)
	_, _ = w.Write(bytes.Repeat([]byte("x"), 4096))
	_ = w.Close()
	if _, err := retentionMetadataJSON(bomb.Bytes(), 128); !errors.Is(err, ErrQueryBudget) {
		t.Fatal("decompression exceeded budget", err)
	}
	if _, err := retentionMetadataJSON(raw, 2); !errors.Is(err, ErrQueryBudget) {
		t.Fatal("raw metadata exceeded budget", err)
	}
	if retentionPayloadPath("s3://bucket/table/metadata/v1.metadata.json", "s3://bucket/table/data/space name.parquet") {
		t.Fatal("noncanonical path accepted")
	}
}
