package authority

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func workerTestConfig() ReaderWorkerConfig {
	return ReaderWorkerConfig{PostgresDSN: "host=localhost", Namespace: "authority_test", Binding: "slice_test", DataPath: "s3://bucket/prefix/", S3Endpoint: "localhost:9000", S3Region: "us-east-1", S3Key: "read", S3Secret: "test", Engine: DefaultLakeEngineLimits(), Budget: DefaultQueryBudget()}
}

func TestReaderWorkerConfiguration(t *testing.T) {
	if err := workerTestConfig().validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*ReaderWorkerConfig){
		"namespace":       func(c *ReaderWorkerConfig) { c.Namespace = "x; DROP SCHEMA public" },
		"binding":         func(c *ReaderWorkerConfig) { c.Binding = "lake'" },
		"no prefix":       func(c *ReaderWorkerConfig) { c.DataPath = "s3://bucket" },
		"local path":      func(c *ReaderWorkerConfig) { c.DataPath = "/tmp/" },
		"url credentials": func(c *ReaderWorkerConfig) { c.S3Endpoint = "key:secret@localhost" },
		"endpoint path":   func(c *ReaderWorkerConfig) { c.S3Endpoint = "localhost:9000/extra" },
		"bad engine":      func(c *ReaderWorkerConfig) { c.Engine.Threads = 1000 },
		"bad budget":      func(c *ReaderWorkerConfig) { c.Budget.Operations = 1000 },
	} {
		t.Run(name, func(t *testing.T) {
			c := workerTestConfig()
			change(&c)
			if c.validate() == nil {
				t.Fatal("invalid worker configuration accepted")
			}
		})
	}
	var out bytes.Buffer
	want := ErrReaderAdmissionClosed
	if referenceReadersEnabled {
		want = ErrReferenceWorker
	}
	for _, token := range []string{"", "caller-token", strings.Repeat("x", 64)} {
		if err := RunReaderWorker(context.Background(), workerTestConfig(), token, strings.NewReader("{}"), &out); !errors.Is(err, want) || out.Len() != 0 {
			t.Fatal("unregistered startup accepted", err)
		}
	}
}

func TestReaderClientLocalAdmission(t *testing.T) {
	c, err := NewReaderClient(&ReaderGuard{}, ReaderProcess{Path: "/fixed/worker", Env: []string{}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	c.slots <- struct{}{}
	if _, err = c.Query(context.Background(), "a", smallReaderQuery()); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = c.Query(ctx, "a", smallReaderQuery()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err = NewReaderClient(&ReaderGuard{}, ReaderProcess{Path: "/fixed/worker"}, 1); !errors.Is(err, ErrInvalid) {
		t.Fatal("implicit environment allowed", err)
	}
}
