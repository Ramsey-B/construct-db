package schemacatalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type truncatedRecord struct {
	delivered bool
	failure   error
}

func (r *truncatedRecord) Read(p []byte) (int, error) {
	if r.delivered {
		return 0, r.failure
	}
	r.delivered = true
	return copy(p, `{"n":17}`), nil
}

func TestProfilePageStreamedRecordRequiresVerifiedEOF(t *testing.T) {
	ctx := context.Background()
	source := jsonprofile.Source{Collection: testCollection, Slice: RangeUnitSlice, Snapshot: "stream"}
	limits := jsonprofile.DefaultLimits()
	fail := errors.New("object digest mismatch")
	record := InferenceRecord{ID: "one", Version: "original", OpenRaw: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(&truncatedRecord{failure: fail}), nil
	}}
	if result, err := profilePage(ctx, source, limits, nil, "", true, []InferenceRecord{record}); !errors.Is(err, fail) || result != nil {
		t.Fatal("bad object was eligible for publication", result, err)
	}
	record.OpenRaw = func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(`{"n":17}`)), nil
	}
	evidence, err := profilePage(ctx, source, limits, nil, "", false, []InferenceRecord{record})
	if err != nil || !evidence.Summary().Complete || evidence.Summary().RecordsProfiled != 1 {
		t.Fatal("streamed record was not eligible for inference", err)
	}
}

func TestProfilePageParallelEqualsSerialEvidence(t *testing.T) {
	source := jsonprofile.Source{Collection: testCollection, Slice: RangeUnitSlice, Snapshot: "page-profile"}
	limits := jsonprofile.DefaultLimits()
	records := make([]InferenceRecord, 2048)
	for i := range records {
		records[i].Raw = []byte(fmt.Sprintf(`{"id":"%08d","owner":"tenant-%02d","values":[%d,%d],"nested":{"enabled":%t}}`, i, i%17, i, i+1, i%2 == 0))
	}
	parallel, err := profilePage(context.Background(), source, limits, &jsonprofile.FieldRange{}, "", false, records)
	if err != nil {
		t.Fatal(err)
	}
	p, err := jsonprofile.NewRange(source, limits, jsonprofile.FieldRange{})
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if err = p.Observe(record.Raw); err != nil {
			t.Fatal(err)
		}
	}
	serial, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(parallel.Summary(), serial.Summary()) {
		t.Fatalf("parallel summary differs from serial\nparallel=%#v\nserial=%#v", parallel.Summary(), serial.Summary())
	}
	parallelWire, err := parallel.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	serialWire, err := serial.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	if string(parallelWire) != string(serialWire) {
		t.Fatal("parallel private evidence differs from serial evidence")
	}
}
