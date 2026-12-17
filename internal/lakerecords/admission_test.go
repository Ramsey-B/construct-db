package lakerecords

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func TestAdmissionValidationBeforeDatabase(t *testing.T) {
	store := &Store{limits: jsonprofile.DefaultLimits()}
	a, err := NewAdmission(new(sql.DB), store, "test")
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range [][]Write{nil, make([]Write, MaxBatchRecords+1), {{OperationID: "x", Raw: []byte(`{}`)}}} {
		if _, err = a.Submit(context.Background(), input); err == nil {
			t.Fatal("invalid admission accepted")
		}
	}
	if err = a.Run(context.Background(), 0, nil); err == nil {
		t.Fatal("invalid polling interval accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = a.Run(ctx, time.Millisecond*10, nil); err != context.Canceled {
		t.Fatalf("cancelled worker: %v", err)
	}
	if _, err = NewAdmission(nil, store, "test"); err == nil {
		t.Fatal("nil control accepted")
	}
	if _, err = NewAdmission(new(sql.DB), store, "not/a/schema"); err == nil {
		t.Fatal("invalid namespace accepted")
	}
}

func TestAdmissionLookupsOmitRawPayload(t *testing.T) {
	entry := admissionEntry{RecordID: "id", Raw: []byte("sensitive-payload")}
	encoded := encodeEntries([]admissionEntry{entry})
	if !strings.Contains(encoded, `"raw":null`) || strings.Contains(encoded, "c2Vuc2l0aXZl") {
		t.Fatal("metadata statement carries payload")
	}
	if string(entry.Raw) != "sensitive-payload" {
		t.Fatal("lookup encoding changed caller data")
	}
}
