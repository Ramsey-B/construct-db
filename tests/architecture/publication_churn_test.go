package architecture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

// Bounded reduction of the sustained publication failure: same small replacement
// and delete shapes, but no readers, queues, supervisor retries or simultaneous
// writes. Never opens or repairs a previous fixture.
func TestPublicationChurn(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PUBLICATION_CHURN") != "1" {
		t.Skip("explicit disposable-runtime reduction")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	for _, tenant := range []string{"a", "b"} {
		seed := []records.Input{loadInput("anchor", `{"values":[null,{"n":`+exactValue+`}]}`)}
		for i := 0; i < 64; i++ {
			raw, _ := loadDocument(tenant, i, 0)
			seed = append(seed, loadInput(assetID(i), raw))
		}
		mustWrite(t, ctx, f.s, tenant, seed, false, "seed")
		drain(t, ctx, p, tenant)
	}
	for round := 0; round < 400; round++ {
		tenant := "a"
		if round%4 == 3 {
			tenant = "b"
		}
		deleting := round%5 == 4
		batch := []records.Input{}
		for j := 0; j < 16; j++ {
			i := (round*16 + j) % 64
			id := assetID(i)
			if deleting {
				batch = append(batch, records.Input{RecordID: id})
			} else {
				raw, _ := loadDocument(tenant, i, round+1)
				batch = append(batch, loadInput(id, raw))
			}
		}
		r := mustWrite(t, ctx, f.s, tenant, batch, deleting, fmt.Sprint(round))
		t.Logf("CHURN_BEFORE round=%d tenant=%s token=%d deleting=%t", round, tenant, r.Token, deleting)
		_, err := p.Publish(ctx, tenant)
		if err != nil {
			var native *duckdb.Error
			kind := -1
			if errors.As(err, &native) {
				kind = int(native.Type)
			}
			t.Fatalf("CHURN_FAILED round=%d native_error_type=%d namespace=%s binding=%s", round, kind, f.ns, f.binding)
		}
		s, err := f.s.Status(ctx, tenant)
		if err != nil || s.Accepted != s.Published {
			t.Fatal("publication reduction did not drain", s, err)
		}
	}
	t.Log("PUBLICATION_CHURN_COMPLETE")
}
