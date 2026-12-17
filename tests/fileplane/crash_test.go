package fileplane

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
)

type childInput struct {
	Plan  Plan
	Stage string
	Epoch int64
}
type crashCatalog struct{ table.CatalogIO }

func (c crashCatalog) CommitTable(ctx context.Context, id table.Identifier, req []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	m, loc, err := c.CatalogIO.CommitTable(ctx, id, req, updates)
	if err == nil {
		os.Exit(86)
	} // actual catalog commit succeeded; no caller response/state survives
	return m, loc, err
}

func TestFilePlaneCrashChild(t *testing.T) {
	mode := os.Getenv("FILEPLANE_CHILD")
	if mode == "" {
		t.Skip("fault child only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var in childInput
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		t.Fatal(err)
	}
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	if mode == "commit" {
		p.commitHook = func(c table.CatalogIO) table.CatalogIO { return crashCatalog{c} }
		r, err := p.Prepare(ctx, in.Plan, in.Stage, in.Epoch)
		if err != nil {
			t.Fatal(err)
		}
		defer r.DB.Close()
		_, err = r.Tx.Commit(ctx)
		t.Fatalf("expected injected process exit, got %v", err)
	}
	if mode != "recover" {
		t.Fatal("unknown child mode")
	}
	// Only receipt lookup, immutable metadata reads and pair publication.
	// No Prepare, Parquet writes, engine query or catalog CommitTable call.
	if err := p.Publish(ctx, in.Plan, in.Epoch); err != nil {
		t.Fatal(err)
	}
}
