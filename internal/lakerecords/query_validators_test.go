package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"testing"
)

func TestQueryJSONValidator(t *testing.T) {
	exec := (&queryRawValidator{}).Executor().RowContextExecutor
	for _, tc := range []struct {
		raw   string
		valid bool
	}{
		{`null`, true}, {`{"x":9007199254740993}`, true}, {`[true,{},null]`, true},
		{`{"x":}`, false}, {`{"x":1,}`, false}, {`NaN`, false}, {`Infinity`, false},
		{"{\"x\":\"\xff\"}", false}, {`{"x":1} {}`, false},
	} {
		hash := sha256.Sum256([]byte(tc.raw))
		got, err := exec(context.Background(), []driver.Value{[]byte(tc.raw), hex.EncodeToString(hash[:]), false})
		if err != nil || got != tc.valid {
			t.Fatalf("raw=%q got=%v err=%v", tc.raw, got, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := exec(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestQueryContractPlanIsolation(t *testing.T) {
	exec := (&queryContractValidator{}).Executor().RowContextExecutor
	var wg sync.WaitGroup
	for _, typ := range []string{"integer", "string"} {
		wg.Add(1)
		go func(typ string) {
			defer wg.Done()
			spec, _ := json.Marshal([]QueryField{{Path: []string{"x"}, Type: typ}})
			for i := 0; i < 30; i++ {
				got, err := exec(context.Background(), []driver.Value{`{"x":9007199254740993}`, string(spec)})
				if err != nil || got != (typ == "integer") {
					t.Errorf("%s %v %v", typ, got, err)
				}
			}
		}(typ)
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := exec(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
