package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

var errRangeBatchCrash = errors.New("injected aggregate checkpoint crash")

type batchRangeSource struct {
	id    jsonprofile.Source
	units []schemacatalog.SourceUnit
	docs  map[string][]byte
	reads int
}

func (s *batchRangeSource) Discover(context.Context, string, int) ([]jsonprofile.Collection, string, error) {
	return []jsonprofile.Collection{s.id.Collection}, "", nil
}
func (s *batchRangeSource) Open(context.Context, jsonprofile.Collection) (schemacatalog.Snapshot, error) {
	return s, nil
}
func (s *batchRangeSource) Identity() jsonprofile.Source { return s.id }
func (s *batchRangeSource) Close() error                 { return nil }
func (s *batchRangeSource) Walk(context.Context, int64, func([]byte) error) (bool, error) {
	return false, errors.New("range test unexpectedly used whole-record fallback")
}
func (s *batchRangeSource) Units(context.Context) ([]schemacatalog.SourceUnit, bool, error) {
	return s.units, true, nil
}
func (s *batchRangeSource) ExactPopulation(context.Context) (int64, error) {
	return int64(len(s.units)), nil
}
func (s *batchRangeSource) UnitPage(_ context.Context, u schemacatalog.SourceUnit, after string, limit int) (schemacatalog.RecordPage, error) {
	if after != "" || limit < 1 || s.docs[u.ID] == nil {
		return schemacatalog.RecordPage{}, errors.New("unexpected unit page")
	}
	s.reads++
	return schemacatalog.RecordPage{Done: true, Records: []schemacatalog.InferenceRecord{{ID: u.ID, Raw: s.docs[u.ID]}}}, nil
}

type batchRangeRepo struct {
	*schemapg.Repository
	fault *string
	saves *[]int
}

func (r *batchRangeRepo) SaveRange(ctx context.Context, b schemacatalog.RangeBuild, from int, w schemacatalog.RangeWork) error {
	bad := w
	bad.Evidence = []byte(`{"invalid":true}`)
	if err := r.Repository.SaveRange(ctx, b, from, bad); err == nil {
		return errors.New("corrupt aggregate accepted")
	}
	if err := r.Repository.SaveRange(ctx, b, from+1, w); err == nil {
		return errors.New("checkpoint gap accepted")
	}
	bad = w
	bad.Unit = from + schemacatalog.RangeStepsPerTurn + 1
	if err := r.Repository.SaveRange(ctx, b, from, bad); !errors.Is(err, schemacatalog.ErrNotReady) {
		return fmt.Errorf("oversized advance accepted: %w", err)
	}
	if *r.fault == "before" {
		*r.fault = ""
		return errRangeBatchCrash
	}
	if err := r.Repository.SaveRange(ctx, b, from, w); err != nil {
		return err
	}
	*r.saves = append(*r.saves, w.Unit-from)
	// A successful batch still rejects replay of its stale expected revision.
	if err := r.Repository.SaveRange(ctx, b, from, w); !errors.Is(err, schemacatalog.ErrConflict) {
		return fmt.Errorf("stale batch accepted: %w", err)
	}
	if *r.fault == "after" {
		*r.fault = ""
		return errRangeBatchCrash
	}
	return nil
}

func TestLakeRangeBatchedCheckpointRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL checkpoint and schema oracle")
	}
	db := queueControl(t)
	for _, crash := range []string{"none", "before", "after", "warm", "warm-before", "warm-after"} {
		t.Run(crash, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			ns := fmt.Sprintf("range-batch-%s-%d", crash, time.Now().UnixNano())
			c := jsonprofile.Collection{TenantID: "batch", CollectionID: "records"}
			src := &batchRangeSource{id: jsonprofile.Source{Collection: c, Slice: "current", Snapshot: "immutable"}, docs: map[string][]byte{}}
			oracle, _ := jsonprofile.New(src.id, jsonprofile.DefaultLimits())
			for i := 0; i < 33; i++ {
				id := fmt.Sprintf("%064x", i+1)
				raw := []byte(fmt.Sprintf(`{"n":%d,"members":[{"id":"member-%d"},{"id":"shared"}],"nullable":null}`, 9007199254740993+int64(i), i))
				src.units = append(src.units, schemacatalog.SourceUnit{ID: id, Version: schemacatalog.UnitDigest(string(raw)), MaxRecords: 1})
				src.docs[id] = raw
				if err := oracle.Observe(raw); err != nil {
					t.Fatal(err)
				}
			}
			warm := strings.HasPrefix(crash, "warm")
			if warm {
				primed, _ := schemapg.New(db, ns)
				if err := primed.Init(ctx); err != nil {
					t.Fatal(err)
				}
				for _, u := range src.units {
					p, _ := jsonprofile.NewRange(jsonprofile.Source{Collection: c, Slice: schemacatalog.RangeUnitSlice, Snapshot: u.Version}, jsonprofile.DefaultLimits(), jsonprofile.FieldRange{})
					if err := p.Observe(src.docs[u.ID]); err != nil {
						t.Fatal(err)
					}
					e, _ := p.Evidence("")
					h, _ := e.Checkpoint()
					if err := primed.SaveRangeUnit(ctx, u.ID, 0, schemacatalog.RangeUnit{Source: e.Header().Source, Done: true, Evidence: h.Bytes(), Checkpoint: h}); err != nil {
						t.Fatal(err)
					}
				}
			}
			fault, saves := strings.TrimPrefix(crash, "warm-"), []int{}
			var g schemacatalog.Generation
			var repo *schemapg.Repository
			for turn := 0; turn < 10; turn++ {
				// Restart service and repository, discarding every aggregate handle.
				repo, _ = schemapg.New(db, ns)
				if err := repo.Init(ctx); err != nil {
					t.Fatal(err)
				}
				svc, err := schemacatalog.New(src, &batchRangeRepo{repo, &fault, &saves}, jsonprofile.DefaultLimits())
				if err != nil {
					t.Fatal(err)
				}
				g, err = svc.Refresh(ctx, c)
				if err == nil {
					break
				}
				if !errors.Is(err, schemacatalog.ErrPending) && !errors.Is(err, errRangeBatchCrash) {
					t.Fatal(err)
				}
				if _, err := repo.Header(ctx, c); !errors.Is(err, schemacatalog.ErrNotFound) {
					t.Fatal("unfinished batch published schema", err)
				}
			}
			total := 0
			for _, n := range saves {
				if n < 1 || n > schemacatalog.RangeStepsPerTurn {
					t.Fatal("unbounded checkpoint", saves)
				}
				total += n
			}
			wantReads := 33
			if warm {
				wantReads = 0
			}
			if g.Revision != 1 || !g.Profile.Complete || src.reads != wantReads || total != 33 || len(saves) >= 33 || warm && !reflect.DeepEqual(saves, []int{16, 16, 1}) {
				t.Fatal("recovery or bounded checkpoint count", g.Revision, src.reads, saves)
			}
			got, err := repo.Load(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			want := oracle.Summary()
			for i := range got.Profile.Fields {
				got.Profile.Fields[i].Examples = nil
				got.Profile.Fields[i].Domain = nil
			}
			for i := range want.Fields {
				want.Fields[i].Examples = nil
				want.Fields[i].Domain = nil
			}
			gotWire, _ := json.Marshal(got.Profile)
			wantWire, _ := json.Marshal(want)
			if string(gotWire) != string(wantWire) {
				t.Fatalf("batched/restarted schema differs from full-record oracle\ngot: %+v\nwant: %+v", got.Profile, want)
			}
			t.Logf("33 exact units, bounded durable aggregate saves %v, raw reads=%d, crash=%s", saves, src.reads, crash)
		})
	}
}
