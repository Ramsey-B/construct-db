package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestReaderFrames(t *testing.T) {
	var stream bytes.Buffer
	for _, body := range []string{`{"a":1}`, `{"b":2}`} {
		if err := writeReaderFrame(&stream, []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{`{"a":1}`, `{"b":2}`} {
		got, err := readReaderFrame(&stream, 100)
		if err != nil || string(got) != want {
			t.Fatal(string(got), err)
		}
	}
	if _, err := readReaderFrame(&stream, 100); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	for _, n := range []uint32{0, 101, ^uint32(0)} {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], n)
		if _, err := readReaderFrame(bytes.NewReader(b[:]), 100); !errors.Is(err, ErrReaderOutputLimit) {
			t.Fatal(n, err)
		}
	}
	for _, b := range [][]byte{{0}, {0, 0, 0, 2, 'x'}} {
		if _, err := readReaderFrame(bytes.NewReader(b), 100); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
	}
}

func TestPooledWorkerRejectsBeforeAdmission(t *testing.T) {
	want := ErrReaderProtocol
	if referenceReadersEnabled {
		want = ErrReferenceWorker
	}
	for _, change := range []func(*pooledReaderRequest){
		func(r *pooledReaderRequest) { r.Sequence = 2 },
		func(r *pooledReaderRequest) { r.Request.Binding = "wrong" },
		func(r *pooledReaderRequest) { r.Deadline = 0 },
		func(r *pooledReaderRequest) { r.Deadline = time.Now().Add(time.Hour).UnixNano() },
	} {
		r := pooledReaderRequest{Sequence: 1, Deadline: time.Now().Add(time.Second).UnixNano(), Request: readerQueryRequest{readerQueryVersion, "a", "slice_test", smallReaderQuery()}}
		change(&r)
		body, _ := json.Marshal(r)
		var input, output bytes.Buffer
		_ = writeReaderFrame(&input, body)
		err := RunPooledReaderWorker(context.Background(), workerTestConfig(), strings.Repeat("a", 64), &input, &output)
		if !errors.Is(err, want) || output.Len() != 0 {
			t.Fatal(err)
		}
	}
}

func TestReaderPoolClosedAndCapacity(t *testing.T) {
	g := &ReaderGuard{s: &Store{Binding: "binding"}, cfg: DefaultReaderGuardConfig()}
	p, err := NewReaderPool(g, ReaderProcess{Path: "/fixed/worker", Env: []string{}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	p.slots[0].busy = true
	if _, err = p.Query(context.Background(), "a", smallReaderQuery()); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	p.slots[0].busy = false
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = p.Query(context.Background(), "a", smallReaderQuery()); !errors.Is(err, ErrReaderAdmissionClosed) {
		t.Fatal(err)
	}
}
