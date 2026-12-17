package architecture

import (
	"context"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func TestAuthorityReaderGuardPointReads(t *testing.T) {
	for _, pooled := range []bool{false, true} {
		name := "oneshot"
		if pooled {
			name = "pooled"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()
			f, p, g, spec, _ := poolFixture(t, ctx)
			var reader authority.GuardedReader
			closeReader := func() error { return nil }
			if pooled {
				client, err := authority.NewReaderPool(g, spec, 1)
				if err != nil {
					t.Fatal(err)
				}
				reader, closeReader = client, client.Close
			} else {
				client, err := authority.NewReaderClient(g, spec, 1)
				if err != nil {
					t.Fatal(err)
				}
				reader = client
			}
			defer closeReader()
			check := func(tenant, id, data string, resident bool) {
				t.Helper()
				want, err := records.CanonicalJSON([]byte(data))
				if err != nil {
					t.Fatal(err)
				}
				h, err := authority.Read(ctx, f.s, reader, tenant, id)
				if err != nil || h.Data != string(want) || h.DataResident != resident {
					t.Fatalf("point read mismatch: tenant=%s id=%s resident=%v error=%v", tenant, id, h.DataResident, err)
				}
			}
			for _, tenant := range []string{"a", "b"} {
				raw, _ := loadDocument(tenant, 0, 0)
				check(tenant, "r", raw, false)
			}
			raw := `{"numbers":[9007199254740993,0.123456789123456781],"software":[null,{"name":"example"}]}`
			mustWrite(t, ctx, f.s, "a", []records.Input{put("r", raw)}, false, "replace")
			check("a", "r", raw, true)
			drain(t, ctx, p, "a")
			check("a", "r", raw, false)
			if _, err := authority.Read(ctx, f.s, reader, "a", "missing"); !errors.Is(err, authority.ErrNotFound) {
				t.Fatal("missing read", err)
			}
			mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "r"}}, true, "delete")
			for i := 0; i < 2; i++ {
				if _, err := authority.Read(ctx, f.s, reader, "a", "r"); !errors.Is(err, authority.ErrNotFound) {
					t.Fatal("deleted read", err)
				}
				drain(t, ctx, p, "a")
			}
			// Close before drain: a warm pool deliberately retains its registration.
			if err := closeReader(); err != nil {
				t.Fatal(err)
			}
			d, err := g.BeginDrain(ctx)
			if err != nil {
				t.Fatal(err)
			}
			status, err := g.DrainStatus(ctx, d)
			if err != nil || !status.Quiescent || status.Registered != 0 {
				t.Fatal(status, err)
			}
			// A fresh point client cannot bypass the closed durable gate.
			blocked, err := authority.NewReaderClient(g, spec, 1)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = authority.Read(ctx, f.s, blocked, "b", "r"); !errors.Is(err, authority.ErrReaderAdmissionClosed) {
				t.Fatal("point read bypassed drain", err)
			}
			mustWrite(t, ctx, f.s, "a", []records.Input{put("resident", raw)}, false, "pending")
			// No native access for a PostgreSQL-resident head, even during drain.
			h, err := authority.Read(ctx, f.s, blocked, "a", "resident")
			want, canonicalErr := records.CanonicalJSON([]byte(raw))
			if err != nil || canonicalErr != nil || !h.DataResident || h.Data != string(want) {
				t.Fatal("resident head blocked", err)
			}
			if err = g.EndDrain(ctx, d); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAuthorityReaderGuardPointIntegrity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	f, _, g, spec, _ := poolFixture(t, ctx)
	client, err := authority.NewReaderPool(g, spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	// Missing exact revision is distinct from a missing authoritative record.
	result, err := client.Query(ctx, "a", authority.ReaderQuery{Point: &authority.ReaderPointQuery{ID: "r", Revision: 999}})
	if err != nil || result.Point == nil || result.Point.Found {
		t.Fatal("missing revision", err)
	}
	for _, mode := range []string{"hash", "duplicate", "oversize", "envelope", "missing"} {
		t.Run(mode, func(t *testing.T) {
			tx, err := f.lake.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			// Test-only corruption in this isolated synthetic fixture.
			stmt := ""
			switch mode {
			case "hash":
				stmt = `UPDATE lake.current_records SET hash='corrupt' WHERE tenant='a' AND id='r'`
			case "duplicate":
				stmt = `INSERT INTO lake.current_records SELECT * FROM lake.current_records WHERE tenant='a' AND id='anchor'`
			case "oversize":
				stmt = `UPDATE lake.current_records SET data=repeat('x',9000000) WHERE tenant='b' AND id='r'`
			case "envelope":
				stmt = `UPDATE lake.current_records SET data=repeat('x',2200000) WHERE tenant='b' AND id='anchor'`
			case "missing":
				stmt = `DELETE FROM lake.current_records WHERE tenant='b' AND id='anchor'`
			}
			if _, err = tx.ExecContext(ctx, stmt); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			tenant, id := "a", "r"
			if mode == "duplicate" || mode == "envelope" || mode == "missing" {
				id = "anchor"
			}
			if mode == "oversize" || mode == "envelope" || mode == "missing" {
				tenant = "b"
			}
			h, err := authority.Read(ctx, f.s, client, tenant, id)
			if err == nil || h.Data != "" {
				t.Fatal("corrupt point read returned data", mode, err)
			}
			if mode == "missing" && !errors.Is(err, authority.ErrInvariant) {
				t.Fatal("unchanged missing head", err)
			}
		})
	}
}
