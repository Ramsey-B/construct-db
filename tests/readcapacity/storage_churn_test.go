package readcapacity

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"jsonstorage/internal/collectionapi"
)

// Inventory is read-only. Neither age nor absence from the latest checkpoint
// proves that an object is safe to delete.
type churnSize struct {
	Objects int
	Bytes   int64
}

type churnShard struct {
	Table, State                        string
	Commits, Generation, Bound, Deleted int
	Expired, Retained, Protected        int
	Avro                                int
	MetadataJSON                        int `json:",omitempty"`
}

type churnSample struct {
	InventoryAttempts                                     int `json:",omitempty"`
	Round                                                 int
	Objects, Auxiliary, Outside                           int
	Bytes, AuxiliaryBytes, OutsideBytes                   int64
	Count, PinnedRecords                                  int64
	Sum                                                   string
	ElapsedMS                                             int64
	StartMS, WriteMS                                      int64
	Timing                                                *churnTiming `json:",omitempty"`
	Current, Noncurrent                                   map[string]churnSize
	Markers                                               int
	Shards, Raw                                           []churnShard
	Between                                               []churnShard `json:",omitempty"`
	Eligible, RawEligible                                 churnSize
	ProjectionQueued, ProjectionRoots, ProjectionAttempts int64
	ProjectionRemoved                                     churnSize
	projections                                           map[churnVersion]int64
}

func churnKind(key string) string {
	switch {
	case strings.Contains(key, "/digest-stats/"):
		return "statistics"
	case strings.Contains(key, "/metadata/") && strings.HasSuffix(key, ".avro"):
		return "manifest"
	case strings.Contains(key, "/metadata/"):
		return "metadata"
	case strings.Contains(key, "/data/digest/"):
		return "digest"
	case strings.Contains(key, "/jsonstorage-projection-artifacts/"):
		return "projection"
	case strings.Contains(key, "/data/bulk/field_values_"), strings.Contains(key, "/data/bucket_"):
		return "field"
	case strings.HasSuffix(key, ".parquet"):
		return "parquet"
	default:
		return "other"
	}
}

type churnVersion struct{ Path, VersionID string }

type churnBinding struct{ deleted, raw bool }

// The durable cursor advances only after deletion. Read it before listing so
// concurrent progress can remove pending versions but cannot explain seeing a
// version the worker already acknowledged as absent.
func churnBindings(ctx context.Context, db *sql.DB, tenant string, s *churnSample) (map[churnVersion]churnBinding, error) {
	rows, err := db.QueryContext(ctx, `SELECT false,s.table_name,s.commits_since_reclaim,
COALESCE(r.state,'none'),COALESCE(r.generation,0),COALESCE(r.deleted_objects,0),r.frozen
FROM lake_admission.field_value_shards s LEFT JOIN lake_admission.field_value_reclaims r
USING(namespace,table_name) WHERE s.namespace=$1
UNION ALL
SELECT true,c.collection,c.next_batch-1,j.state,j.generation,j.deleted_objects,j.frozen
FROM lake_admission.cleanup_jobs j JOIN lake_admission.collections c USING(namespace,scope)
WHERE j.namespace=$1 AND j.automatic ORDER BY 1,2`, tenant)
	if err != nil {
		return nil, err
	}
	return readChurnBindings(rows, tenant, s)
}

func readChurnBindings(rows *sql.Rows, tenant string, s *churnSample) (map[churnVersion]churnBinding, error) {
	defer rows.Close()
	versions := map[churnVersion]churnBinding{}
	for rows.Next() {
		var shard churnShard
		var frozen []byte
		var raw bool
		if err := rows.Scan(&raw, &shard.Table, &shard.Commits, &shard.State, &shard.Generation, &shard.Deleted, &frozen); err != nil {
			return nil, err
		}
		if shard.State == "retained" || shard.State == "deleting" || shard.State == "settled" {
			var job struct {
				Objects   *struct{ Objects []churnVersion }
				Selection struct{ ExpireSnapshots, RetainedSnapshots []int64 }
				Protected []struct {
					SnapshotID int64 `json:"snapshot_id"`
				}
			}
			if err := json.Unmarshal(frozen, &job); err != nil {
				return nil, err
			}
			if job.Objects == nil {
				return nil, fmt.Errorf("missing expiration binding")
			}
			shard.Expired = len(job.Selection.ExpireSnapshots)
			shard.Retained = len(job.Selection.RetainedSnapshots)
			shard.Protected = len(job.Protected)
			for _, p := range job.Protected {
				for _, id := range job.Selection.ExpireSnapshots {
					if id == p.SnapshotID {
						return nil, fmt.Errorf("expired a protected snapshot")
					}
				}
			}
			shard.Bound = len(job.Objects.Objects)
			if shard.Deleted > shard.Bound || shard.State == "settled" && shard.Deleted != shard.Bound {
				return nil, fmt.Errorf("invalid deletion cursor")
			}
			for i, v := range job.Objects.Objects {
				if !strings.HasPrefix(v.Path, "s3://trino-application/"+tenant+"/") || v.VersionID == "" || v.VersionID == "null" {
					return nil, fmt.Errorf("invalid object identity")
				}
				if strings.HasSuffix(v.Path, ".avro") {
					shard.Avro++
				} else if strings.HasSuffix(v.Path, ".metadata.json") {
					shard.MetadataJSON++
				} else if !strings.HasSuffix(v.Path, ".parquet") {
					return nil, fmt.Errorf("unexpected bound file family")
				}
				if _, duplicate := versions[v]; duplicate {
					return nil, fmt.Errorf("duplicate version in cleanup bindings")
				}
				versions[v] = churnBinding{i < shard.Deleted, raw}
			}
		}
		if raw {
			s.Raw = append(s.Raw, shard)
		} else {
			s.Shards = append(s.Shards, shard)
		}
	}
	return versions, rows.Err()
}

// A shard's next job replaces the previous row. Capture finished bindings
// between bursts without changing the writer or issuing additional S3 scans.
// A settlement counts only after a later complete listing verifies absence.
type churnObserver struct {
	mu       sync.Mutex
	shards   []churnShard
	versions map[churnVersion]bool
	err      error
}

func (o *churnObserver) poll(ctx context.Context, db *sql.DB, tenant string) {
	seen := map[string]int{}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		since, err := json.Marshal(seen)
		var s churnSample
		var versions map[churnVersion]churnBinding
		if err == nil {
			var rows *sql.Rows
			rows, err = db.QueryContext(ctx, `SELECT false,table_name,0,state,generation,deleted_objects,frozen
FROM lake_admission.field_value_reclaims
WHERE namespace=$1 AND state='settled' AND deleted_objects>0
AND generation>COALESCE(($2::jsonb->>table_name)::bigint,0) ORDER BY table_name`, tenant, string(since))
			if err == nil {
				versions, err = readChurnBindings(rows, tenant, &s)
			}
		}
		o.mu.Lock()
		if err == nil && len(o.shards)+len(s.Shards) > 128 {
			err = fmt.Errorf("too many settlements between inventories")
		}
		if err != nil {
			o.err = err
			o.mu.Unlock()
			return
		}
		for _, sh := range s.Shards {
			seen[sh.Table] = sh.Generation
			o.shards = append(o.shards, sh)
		}
		if o.versions == nil {
			o.versions = map[churnVersion]bool{}
		}
		for v := range versions {
			o.versions[v] = true
		}
		o.mu.Unlock()
	}
}

func (o *churnObserver) drain(s *churnSample, versions map[churnVersion]churnBinding) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return o.err
	}
	for v := range o.versions {
		versions[v] = churnBinding{deleted: true}
	}
	s.Between = o.shards
	o.shards, o.versions = nil, nil
	return nil
}

func activeStats(ctx context.Context, db *sql.DB, tenant string) (map[churnVersion]bool, error) {
	var wire []byte
	if err := db.QueryRowContext(ctx, "SELECT manifest FROM lake_admission.digest_range_manifests WHERE namespace=$1 AND tenant=$1", tenant).Scan(&wire); err != nil {
		return nil, err
	}
	var m struct {
		Collections map[string]struct {
			Stats struct {
				Source    string `json:"source"`
				VersionID string `json:"version_id"`
			}
		}
	}
	if err := json.Unmarshal(wire, &m); err != nil {
		return nil, err
	}
	current := map[churnVersion]bool{}
	for _, c := range m.Collections {
		if c.Stats.Source == "" || c.Stats.VersionID == "" || c.Stats.VersionID == "null" {
			return nil, fmt.Errorf("unversioned statistics receipt")
		}
		current[churnVersion{c.Stats.Source, c.Stats.VersionID}] = true
	}
	if len(current) != 3 || len(m.Collections) != 3 {
		return nil, fmt.Errorf("expected three distinct active statistics files")
	}
	return current, nil
}

func inventoryChurn(ctx context.Context, db *sql.DB, store *s3.Client, tenant string, s *churnSample, observer *churnObserver) error {
	// "reclaim" includes shared files. Report unreferenced roots separately,
	// without treating either group as deletion authority.
	if err := db.QueryRowContext(ctx, `SELECT count(*),
 count(*) FILTER (WHERE unit_id='' AND NOT EXISTS (
    SELECT 1 FROM lake_admission.projection_artifact_files f
    WHERE f.namespace=o.namespace AND f.location=o.location)),
 COALESCE(sum(attempt),0)
 FROM lake_admission.projection_artifact_objects o
 WHERE o.namespace=$1 AND state IN ('reclaim','deleting')`, tenant).Scan(&s.ProjectionQueued, &s.ProjectionRoots, &s.ProjectionAttempts); err != nil {
		return err
	}
	versions, err := churnBindings(ctx, db, tenant, s)
	if err != nil {
		return err
	}
	if err = observer.drain(s, versions); err != nil {
		return err
	}
	// A checkpoint can retire an old stats object during a multi-page
	// listing. Keep the captured deletion bindings and settlement observer
	// across retries. Accept only a stable set of exact version receipts.
	return stableInventory(s, func() (map[churnVersion]bool, error) { return activeStats(ctx, db, tenant) },
		func(sample *churnSample, missing map[churnVersion]bool) error {
			return listChurn(ctx, store, tenant, sample, versions, missing)
		})
}

func stableInventory(s *churnSample, read func() (map[churnVersion]bool, error), list func(*churnSample, map[churnVersion]bool) error) error {
	before, err := read()
	if err != nil {
		return err
	}
	for attempt := 1; attempt <= 4; attempt++ {
		sample := *s
		missing := maps.Clone(before)
		if err = list(&sample, missing); err != nil {
			return err
		}
		after, err := read()
		if err != nil {
			return err
		}
		if maps.Equal(before, after) {
			if len(missing) > 0 {
				return fmt.Errorf("missing %d active statistics versions at stable checkpoint", len(missing))
			}
			sample.InventoryAttempts = attempt
			*s = sample
			return nil
		}
		before = after
	}
	return fmt.Errorf("statistics checkpoint changed during all four inventories")
}

func listChurn(ctx context.Context, store *s3.Client, tenant string, s *churnSample, versions map[churnVersion]churnBinding, current map[churnVersion]bool) error {
	const bucket = "trino-application"
	s.projections = map[churnVersion]int64{}
	s.Current, s.Noncurrent = map[string]churnSize{}, map[string]churnSize{}
	pages := s3.NewListObjectVersionsPaginator(store, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(tenant + "/")})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return err
		}
		s.Markers += len(page.DeleteMarkers)
		for _, marker := range page.DeleteMarkers {
			if churnKind(aws.ToString(marker.Key)) == "projection" {
				return fmt.Errorf("projection delete marker instead of exact-version removal")
			}
		}
		for _, file := range page.Versions {
			key, size := aws.ToString(file.Key), aws.ToInt64(file.Size)
			uri := "s3://" + bucket + "/" + key
			if binding, ok := versions[churnVersion{uri, aws.ToString(file.VersionId)}]; ok {
				if binding.deleted {
					return fmt.Errorf("acknowledged deleted version still present")
				}
				remaining := &s.Eligible
				if binding.raw {
					remaining = &s.RawEligible
				}
				remaining.Objects++
				remaining.Bytes += size
			}
			m := s.Current
			if !aws.ToBool(file.IsLatest) {
				m = s.Noncurrent
			}
			kind := churnKind(key)
			if kind == "projection" {
				id := aws.ToString(file.VersionId)
				if id == "" || id == "null" {
					return fmt.Errorf("requires a versioned local warehouse")
				}
				s.projections[churnVersion{uri, id}] = size
			}
			total := m[kind]
			total.Objects++
			total.Bytes += size
			m[kind] = total
			if !aws.ToBool(file.IsLatest) {
				continue
			}
			s.Objects++
			s.Bytes += size
			if strings.Contains(key, "/digest-stats/") {
				s.Auxiliary++
				s.AuxiliaryBytes += size
				v := churnVersion{uri, aws.ToString(file.VersionId)}
				if current[v] {
					delete(current, v)
				} else {
					s.Outside++
					s.OutsideBytes += size
				}
			}
		}
	}
	return nil
}

const retentionBursts = 72

func churnBatch(n int) []struct{ col, id, raw string } {
	ops := capacityBatch(n)
	if n >= 16 {
		ops[2].id = fmt.Sprintf("new%d", n-16)
	}
	o, g := n%32, n%8
	ops[3].id = fmt.Sprintf("o%02d", o)
	ops[3].raw = fmt.Sprintf(`{"id":"u%d","realm":"r%d","team":"g%d"}`, o, o%2, (o+1+n/32)%8)
	ops[4].id = fmt.Sprintf("g%d", g)
	ops[4].raw = fmt.Sprintf(`{"code":"g%d","active":%t}`, g, (g%2 != 0) != (n/8%2 != 0))
	return ops
}

func TestChurnPopulation(t *testing.T) {
	d := fixture()
	for n := 0; n < retentionBursts; n++ {
		for i, op := range churnBatch(n) {
			old, exists := d[op.col][op.id]
			if exists == (i == 1) || old == op.raw {
				t.Fatalf("invalid change at burst %d operation %d", n, i)
			}
			if op.raw == "" {
				delete(d[op.col], op.id)
			} else {
				d[op.col][op.id] = op.raw
			}
		}
		if len(d["items"]) != 256 || len(d["owners"]) != 32 || len(d["groups"]) != 8 {
			t.Fatal("population changed")
		}
	}
}

// A separate recovery check for a stopped 72-burst fixture. Reconstruct
// the final state independently and hold a fresh pin during automatic
// cleanup. This never changes the result of the paced run.
func TestChurnReclaimRecovery(t *testing.T) {
	tenant := os.Getenv("CAPACITY_TENANT")
	if os.Getenv("READ_CHURN_RECOVERY") != "1" || !strings.HasPrefix(tenant, "storage_churn_") {
		t.Skip("requires a completed local 72-burst fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	db, err := sql.Open("pgx", os.Getenv("CHURN_LOCAL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	d := fixture()
	for n := 0; n < retentionBursts; n++ {
		for _, op := range churnBatch(n) {
			if op.raw == "" {
				delete(d[op.col], op.id)
			} else {
				d[op.col][op.id] = op.raw
			}
		}
	}
	c := client{base: "http://127.0.0.1:19093", ctx: ctx, growth: true}
	start := time.Now()
	pin, err := c.capture(d, nil, retainedRelations(t, c))
	if err != nil {
		t.Fatal(err)
	}
	const path = "collections/items/queries/snapshots/"
	closePin := func() {
		if err := c.call("POST", path+"close", map[string]string{"token": pin.Token}, "", nil); err != nil {
			t.Error(err)
		}
	}

	defer closePin()
	verify := func(pin cut) {
		t.Helper()
		pin.SelectedRaw = nil
		for _, mode := range []string{"sum", "records"} {
			if mode == "records" {
				pin.Q.Plan.Mode, pin.Q.Plan.SumField = mode, ""
			}
			var result collectionapi.Result
			if err := c.call("POST", path+"execute", map[string]any{"token": pin.Token, "query": pin.Q}, "", &result); err != nil {
				t.Fatal(err)
			}
			if err := check(result, pin, mode); err != nil {
				t.Fatal(err)
			}
			t.Logf("verified mode=%s count=%d", mode, result.Count)
		}
	}
	for {
		var s churnSample
		if _, err = churnBindings(ctx, db, tenant, &s); err != nil {
			t.Fatal(err)
		}
		var pending, active int
		for _, sh := range s.Shards {
			pending += sh.Bound - sh.Deleted
			if sh.State != "settled" && sh.State != "none" || sh.Commits >= 32 {
				active++
			}
		}
		t.Logf("elapsed_ms=%d shards=%d active=%d pending_versions=%d", time.Since(start).Milliseconds(), len(s.Shards), active, pending)
		if len(s.Shards) == 0 {
			t.Fatal("missing field shards")
		}
		if active == 0 && pending == 0 {
			var busy bool
			if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.field_value_shards
 WHERE namespace=$1 AND (compaction_due OR reclaim_state!='idle' OR commits_since_reclaim>=32))`, tenant).Scan(&busy); err != nil {
				t.Fatal(err)
			}
			if !busy {
				verify(pin)
				break
			}
		}
		// Exercise each pin before its fixed lifetime ends. A new pin only
		// replaces a successfully replayed one, never a failed request.
		if time.Until(pin.ExpiresAt) < 15*time.Second {
			verify(pin)
			next, err := c.capture(d, nil, pin.Q.Relationships)
			if err != nil {
				t.Fatal(err)
			}
			closePin()
			pin = next
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}

}

func TestStorageChurn(t *testing.T) {
	tenant := os.Getenv("CAPACITY_TENANT")
	if os.Getenv("READ_STORAGE_CHURN") != "1" || !strings.HasPrefix(tenant, "storage_churn_") {
		t.Skip("requires an isolated new warehouse")
	}
	rounds, timeout := 12, 10*time.Minute
	mode := os.Getenv("READ_RETENTION")
	if mode == "raw" {
		// The first expiry can precede compaction. Allow four eight-batch
		// intervals and a final pin replay without counting empty jobs.
		rounds, timeout = 34, 14*time.Minute
	}
	open := mode == "sustained"
	if mode == "1" || open {
		rounds, timeout = retentionBursts, 24*time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	db, err := sql.Open("pgx", os.Getenv("CHURN_LOCAL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String("http://127.0.0.1:19000"), UsePathStyle: true, Credentials: credentials.NewStaticCredentialsProvider(os.Getenv("CHURN_LOCAL_KEY"), os.Getenv("CHURN_LOCAL_SECRET"), "")})
	c := client{base: "http://127.0.0.1:19093", ctx: ctx, growth: true}
	d := fixture()
	after := map[string][]collectionapi.After{}
	for _, col := range []string{"items", "owners", "groups"} {
		var ids []string
		for id := range d[col] {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for i, id := range ids {
			receipt, e := c.write(col, id, d[col][id])
			if e != nil {
				t.Fatal(e)
			}
			after[col] = append(after[col], receipt)
			if len(after[col]) == 64 {
				if _, _, e = c.schema(col, after[col], i+1); e != nil {
					t.Fatal(e)
				}
				after[col] = nil
			}
		}
	}
	held, err := c.capture(d, after, nil)
	if err != nil {
		t.Fatal(err)
	}
	const path = "collections/items/queries/snapshots/"
	closePin := func(token string) {
		if err := c.call("POST", path+"close", map[string]string{"token": token}, "", nil); err != nil {
			t.Error(err)
		}
	}
	defer func() { closePin(held.Token) }()
	var arrivals []chan churnArrival
	var producers sync.WaitGroup
	run, stop := context.WithCancel(ctx)
	defer func() { stop(); producers.Wait() }()
	var epoch time.Time
	var previous map[churnVersion]int64
	var observer churnObserver
	if rounds == retentionBursts {
		watch, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); observer.poll(watch, db, tenant) }()
		defer func() { stop(); <-done }()
	}
	var removedBeforeReplay bool
	cycles := churnCycles{}
	rawCycles := churnCycles{}
	for round := 0; round <= rounds; round++ {
		if round == 1 {
			epoch = time.Now()
			if open {
				arrivals = scheduleChurn(run, c, epoch, rounds, 15*time.Second, &producers)
				producers.Add(1)
				go func() {
					defer producers.Done()
					watchQueues(run, t, db, epoch, tenant)
				}()
			}
		}
		if !open && (mode == "raw" || rounds == retentionBursts) && round > 1 {
			time.Sleep(time.Until(epoch.Add(time.Duration(round-1) * 15 * time.Second)))
		}
		start := time.Now()
		s := churnSample{Round: round}
		if round > 0 {
			var batch churnArrival
			if open {
				select {
				case batch = <-arrivals[round-1]:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			} else {
				batch = admitChurn(c, round)
			}
			if batch.err != nil || batch.round != round || batch.admitted != 5 {
				t.Fatalf("burst %d received %d with %d receipts: %v", round, batch.round, batch.admitted, batch.err)
			}
			start, after = batch.start, batch.after
			s.StartMS = start.Sub(epoch).Milliseconds()
			s.WriteMS = batch.ack.Sub(start).Milliseconds()
			for _, op := range churnBatch(round - 1) {
				if op.raw == "" {
					delete(d[op.col], op.id)
				} else {
					d[op.col][op.id] = op.raw
				}
			}
			if len(d["items"]) != 256 || len(d["owners"]) != 32 || len(d["groups"]) != 8 {
				t.Fatal("population changed")
			}
			reader := c
			if open {
				s.Timing = &churnTiming{ScheduledMS: int64(round-1) * 15000, Admitted: batch.admitted, ReadStartMS: time.Since(start).Milliseconds()}
				reader.observe = func(_, path string, elapsed time.Duration) {
					if strings.HasSuffix(path, "/snapshots/start") {
						s.Timing.StartAttempts++
						s.Timing.SumMS = elapsed.Milliseconds()
					} else {
						s.Timing.SchemaMS = time.Since(start).Milliseconds()
					}
				}
			}
			next, e := reader.capture(d, after, held.Q.Relationships)
			if e != nil {
				t.Fatal(e)
			}
			if open {
				s.Timing.VisibleMS = time.Since(start).Milliseconds()
			}
			replayStart := time.Now()
			var prior collectionapi.Result
			if e = c.call("POST", path+"execute", map[string]any{"token": held.Token, "query": held.Q}, "", &prior); e == nil {
				e = check(prior, held, "sum")
			}
			if e == nil && (mode == "raw" || rounds == retentionBursts) {
				// A sum may be served by a prepared file. Also fetch every
				// matching original record from the same pre-write snapshot.
				if open {
					s.Timing.PriorMS = time.Since(replayStart).Milliseconds()
				}
				replayStart = time.Now()
				full := held
				full.SelectedRaw = nil
				full.Q.Plan.Mode, full.Q.Plan.SumField = "records", ""
				var records collectionapi.Result
				if e = c.call("POST", path+"execute", map[string]any{"token": full.Token, "query": full.Q}, "", &records); e == nil {
					e = check(records, full, "records")
					s.PinnedRecords = records.Count
					if open {
						s.Timing.RecordsMS = time.Since(replayStart).Milliseconds()
					}
				}
			}
			closePin(held.Token)
			held = next
			if e != nil {
				t.Fatal("previous pin", e)
			}
		}
		if open && round > 0 {
			s.Timing.AnswersMS = time.Since(start).Milliseconds()
			if s.StartMS+s.Timing.AnswersMS > s.Timing.ScheduledMS+15000 {
				t.Errorf("burst %d answers missed cadence: %d ms", round, s.Timing.AnswersMS)
			}
		}
		for !open || round == 0 || round == rounds {
			b := observeNamespaceBacklog(ctx, start, tenant)
			if b.Error != "" || time.Since(start) > 90*time.Second {
				t.Fatal("drain", b)
			}
			if b.empty() {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		s.Count, s.Sum, s.ElapsedMS = int64(len(held.Raw)), fmt.Sprint(held.Sum), time.Since(start).Milliseconds()
		if err = inventoryChurn(ctx, db, store, tenant, &s, &observer); err != nil {
			t.Fatal(err)
		}
		if s.Timing != nil {
			s.Timing.InventoryMS = time.Since(start).Milliseconds() - s.ElapsedMS
		}
		for version, size := range previous {
			if _, present := s.projections[version]; !present {
				s.ProjectionRemoved.Objects++
				s.ProjectionRemoved.Bytes += size
			}
		}
		previous = s.projections
		if round < rounds && s.ProjectionRemoved.Objects > 0 {
			removedBeforeReplay = true
		}
		data, _ := json.Marshal(s)
		t.Logf("storage_churn %s", data)
		if old := s.Noncurrent["projection"]; old.Objects != 0 {
			t.Errorf("round %d retained %d noncurrent projection versions (%d bytes)", round, old.Objects, old.Bytes)
		}
		if round < rounds {
			// A subsequent burst must still read both the pin and the new cut.
			cycles.observe(s.Shards)
			cycles.observe(s.Between)
			rawCycles.observe(s.Raw)
		}
	}
	if !removedBeforeReplay {
		t.Error("no physical projection removal observed before the final pin replay")
	}
	if mode == "raw" || rounds == retentionBursts {
		for _, name := range []string{"items", "owners", "groups"} {
			if len(rawCycles[name]) < 2 {
				t.Errorf("only %d distinct nonempty raw settlements on %s before final replay", len(rawCycles[name]), name)
			}
		}
	}
	if rounds == retentionBursts && !cycles.repeated() {
		t.Error("did not observe two nonempty settled generations on both members of a shard pair before the final burst")
	}
}

// Shard table names use a bare occurrence name and a _p posting sibling.
// File path components use a different naming convention.
type churnCycles map[string]map[int]bool

func (c churnCycles) observe(shards []churnShard) {
	for _, sh := range shards {
		if sh.State != "settled" || sh.Generation <= 0 || sh.Deleted <= sh.Avro+sh.MetadataJSON || sh.Deleted != sh.Bound {
			continue
		}
		if c[sh.Table] == nil {
			c[sh.Table] = map[int]bool{}
		}
		c[sh.Table][sh.Generation] = true
	}
}

func (c churnCycles) repeated() bool {
	for table, generations := range c {
		if len(generations) >= 2 && len(c[table+"_p"]) >= 2 {
			return true
		}
	}
	return false
}

func TestObservedSettlementRequiresVersionCheck(t *testing.T) {
	v := churnVersion{"s3://bucket/t/data/a.parquet", "exact"}
	o := churnObserver{shards: []churnShard{{Table: "shard", Generation: 3, State: "settled", Bound: 1, Deleted: 1}}, versions: map[churnVersion]bool{v: true}}
	versions := map[churnVersion]churnBinding{}
	var sample churnSample
	if err := o.drain(&sample, versions); err != nil || !versions[v].deleted || len(sample.Between) != 1 || len(o.shards) != 0 {
		t.Fatal("lost completed binding", err)
	}
	if versions[churnVersion{v.Path, "new"}].deleted {
		t.Fatal("wrong version")
	}
	cycles := churnCycles{}
	cycles.observe([]churnShard{{Table: "shard", Generation: 1, State: "settled", Deleted: 2, Bound: 2, Avro: 1, MetadataJSON: 1}})
	if len(cycles) != 0 {
		t.Fatal("metadata-only settlement counted as payload removal")
	}
}

func TestChurnCycles(t *testing.T) {
	cycles := churnCycles{}
	for _, table := range []string{"example_s0003", "example_s0003_p", "example_s0008_p"} {
		sh := churnShard{Table: table, State: "settled", Generation: 1, Bound: 3, Deleted: 3}
		cycles.observe([]churnShard{sh, sh})
		sh.Generation++
		if table == "example_s0003_p" {
			sh.Bound, sh.Deleted = 0, 0
		}
		cycles.observe([]churnShard{sh})
	}
	sh := churnShard{Table: "example_s0003_p", State: "deleting", Generation: 3, Bound: 4, Deleted: 3}
	cycles.observe([]churnShard{sh})
	if cycles.repeated() {
		t.Fatal("counted an empty, incomplete, duplicate or unrelated job")
	}
	sh.State, sh.Deleted = "settled", 4
	cycles.observe([]churnShard{sh})
	if !cycles.repeated() {
		t.Fatal("missed a complete paired cycle")
	}
}
