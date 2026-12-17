package readcapacity

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
	"jsonstorage/tests/capacitymetrics"
)

func largeMutationAccountingNames() []string {
	names := accountingNames(1)
	if os.Getenv("CAPACITY_SPARK_PREPARATION_URL") != "" {
		names = append(names,
			"constructdb-spark-integration-spark-master-1", "constructdb-spark-integration-driver-1",
			"constructdb-spark-integration-worker1-1", "constructdb-spark-integration-worker2-1")
	}
	return names
}

func TestLargeMutationSeedAccounting(t *testing.T) {
	if os.Getenv("READ_LARGE_MUTATION_SEED") != "1" {
		t.Skip("explicit local bulk fork")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 16*time.Minute)
	defer cancel()
	names := append([]string{"large-mutation-seed"}, largeMutationAccountingNames()[2:]...)
	cost, err := capacitymetrics.StartNamed(ctx, "colima-json-capacity", names)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		result := cost.Finish()
		wire, _ := json.Marshal(result)
		t.Logf("large_seed_cost %s", wire)
		if !result.Valid {
			t.Error("invalid seed accounting", result.Error)
		}
	}()
	cmd := exec.CommandContext(ctx, "docker", "--context", "colima-json-capacity", "exec", "-e", "LARGE_MUTATION_SEED=1", "large-mutation-seed", "/tmp/prepared-host.test", "-test.run=^TestLargeMutationSeed$", "-test.v", "-test.count=1", "-test.timeout=15m30s")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal("bulk fork", err)
	}
}

const largeAssetRows = 3145728

type assetMutation struct {
	id, raw string
	delta   int64
}

func assetID(template string, copy int) string {
	return fmt.Sprintf("%s/%x", template, md5.Sum([]byte(strconv.Itoa(copy))))
}

func assetBurst(batch int) []assetMutation {
	return []assetMutation{
		{assetID("a2", batch), fmt.Sprintf(`{"cost":%d,"label":"B","links":[]}`, 101+batch), int64(1 + batch)},
		{fmt.Sprintf("large-mutation-new-%d", batch), fmt.Sprintf(`{"cost":%d,"label":"B","links":[]}`, 201+batch), int64(201 + batch)},
		{assetID("a3", batch), "", -200},
	}
}

func assetBurstRevision(i int) int64 {
	if i == 1 {
		return 1
	}
	return 2
}

func assetOracle(t *testing.T, sampleCopy int) (*big.Int, string) {
	t.Helper()
	_, templates, _ := querytest.PlanFixture()
	sum := new(big.Int)
	for _, raw := range templates["assets"] {
		var asset struct{ Cost int64 }
		if err := json.Unmarshal([]byte(raw), &asset); err != nil {
			t.Fatal(err)
		}
		sum.Add(sum, big.NewInt(asset.Cost))
	}
	return sum.Mul(sum, big.NewInt(524288)), assetTemplateRaw(templates["assets"]["a2"], sampleCopy)
}

func assetTemplateRaw(raw string, copy int) string {
	suffix := fmt.Sprintf("/%x", md5.Sum([]byte(strconv.Itoa(copy))))
	for _, k := range []string{"u1", "u2", "u3", "r1", "r2", "g1", "g2"} {
		raw = strings.ReplaceAll(raw, `"`+k+`"`, `"`+k+suffix+`"`)
	}
	return raw
}

func queryLargeAsset(c client, tail string, body any, want string) (collectionapi.Result, error) {
	result, err := readLargeAsset(c, tail, body)
	if err == nil && (result.Count != largeAssetRows || *result.Sum != want) {
		err = fmt.Errorf("asset answer mismatch count=%d sum=%s", result.Count, *result.Sum)
	}
	return result, err
}

func readLargeAsset(c client, tail string, body any) (collectionapi.Result, error) {
	var result collectionapi.Result
	start := time.Now()
	if err := c.call(http.MethodPost, "collections/assets/queries/"+tail, body, "", &result); err != nil {
		return result, err
	}
	if time.Since(start) >= 20*time.Second || result.Source == "" || !result.Complete || result.Sum == nil {
		return result, fmt.Errorf("asset answer mismatch count=%d sum=%v complete=%t elapsed=%s", result.Count, result.Sum, result.Complete, time.Since(start))
	}
	return result, nil
}

func getLargeAsset(c client, id, after, raw string, revision int64) error {
	req, err := http.NewRequestWithContext(c.ctx, http.MethodGet, c.base+"/v2/collections/assets/records/"+url.PathEscape(id), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if after != "" {
		req.Header.Set("After-Operation", after)
	}
	response, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return err
	}
	if raw == "" && response.StatusCode == http.StatusNotFound {
		return nil
	}
	if raw == "" || response.StatusCode != http.StatusOK || response.Header.Get("X-Record-Revision") != strconv.FormatInt(revision, 10) || string(body) != raw {
		return fmt.Errorf("record %s value or revision mismatch (HTTP %d)", id, response.StatusCode)
	}
	return nil
}

func TestLargeCollectionMutation(t *testing.T) {
	if os.Getenv("READ_LARGE_MUTATION") != "1" {
		t.Skip("explicit local large-mutation qualification")
	}
	namespace := os.Getenv("CAPACITY_LARGE_MUTATION_WAREHOUSE")
	if namespace != "trino_application" && (namespace == "" || namespace != os.Getenv("CAPACITY_TENANT") || !strings.HasPrefix(namespace, "large_mutation_")) {
		t.Fatal("expected the run's published seed namespace")
	}
	firstBatch := 0
	countsPending := os.Getenv("CAPACITY_LARGE_MUTATION_COUNTS_PENDING") == "1"
	if countsPending {
		if namespace == "trino_application" {
			t.Fatal("count catch-up diagnostic requires an isolated warehouse")
		}
		t.Log("retained diagnostic permits pending count work during initial exact API reads")
	}
	if os.Getenv("CAPACITY_LARGE_MUTATION_RETAINED_BURST_ZERO") == "1" {
		firstBatch = 1
	}
	if retained := os.Getenv("CAPACITY_LARGE_MUTATION_RETAINED_BURSTS"); retained != "" {
		var err error
		if firstBatch != 0 {
			t.Fatal("only one retained-burst option may be used")
		}
		firstBatch, err = strconv.Atoi(retained)
		if err != nil || firstBatch < 1 || firstBatch > 8 {
			t.Fatal("retained-burst diagnostic requires one to eight committed bursts")
		}
	}
	if firstBatch > 0 {
		if namespace == "trino_application" {
			t.Fatal("retained-burst diagnostic requires an isolated warehouse")
		}
		t.Logf("retained-burst diagnostic: verify %d committed bursts and measure the next writes with field-value catch-up allowed during reads", firstBatch)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Minute)
	defer cancel()
	setup, cancelSetup := context.WithTimeout(ctx, 15*time.Minute)
	defer cancelSetup()
	writer := client{base: "http://127.0.0.1:19093", ctx: setup}
	reader := client{base: "http://127.0.0.1:19094", ctx: setup}
	begin := time.Now()
	beginCost := func(stage string) func() {
		t.Helper()
		cost, err := capacitymetrics.StartNamed(ctx, "colima-json-capacity", largeMutationAccountingNames())
		if err != nil {
			t.Fatal("accounting", stage, err)
		}
		return func() {
			r := cost.Finish()
			wire, _ := json.Marshal(r)
			t.Logf("large_mutation_cost %s %s", stage, wire)
			if !r.Valid {
				t.Error("invalid accounting", stage, r.Error)
			}
		}
	}
	poll := func(ctx context.Context, interval time.Duration, test func() bool) bool {
		for ctx.Err() == nil {
			if test() {
				return true
			}
			select {
			case <-ctx.Done():
			case <-time.After(interval):
			}
		}
		return false
	}
	finishSetup := beginCost("setup")
	setupFinished := false
	defer func() {
		if !setupFinished {
			finishSetup()
		}
	}()
	t.Log("large_mutation_setup_start")
	nextLog := time.Now()
	var backlog backlogObservation
	if !poll(setup, time.Second, func() bool {
		backlog = observeNamespaceBacklog(setup, begin, namespace)
		if !time.Now().Before(nextLog) || backlog.empty() {
			t.Logf("large_mutation_setup_backlog %+v", backlog)
			nextLog = time.Now().Add(15 * time.Second)
		}
		// Retained diagnostics can isolate one unfinished lane during reads.
		// Fresh qualification and the final drain require every lane.
		return backlog.Error == "" && backlog.Schema == 0 && backlog.Typed == 0 && backlog.Membership == 0 &&
			(backlog.Fields == 0 || firstBatch > 0) && (backlog.Counts == 0 || countsPending)
	}) {
		t.Fatalf("initial derivation did not drain: %+v", backlog)
	}
	schema, fields, err := writer.schema("assets", nil, largeAssetRows)
	if err != nil || fields[`$["cost"]`] == "" {
		t.Fatal("initial asset schema", schema, err)
	}
	sum, sample := assetOracle(t, firstBatch)
	if err := getLargeAsset(reader, assetID("a2", firstBatch), "", sample, 1); err != nil {
		t.Fatal("initial copied original", err)
	}
	for batch := 0; batch < firstBatch; batch++ {
		for i, op := range assetBurst(batch) {
			if err := getLargeAsset(reader, op.id, "", op.raw, assetBurstRevision(i)); err != nil {
				t.Fatal("retained burst baseline", err)
			}
			sum.Add(sum, big.NewInt(op.delta))
		}
	}
	query := collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: "assets", Generation: schema.Generation}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}, Plan: queryspec.Plan{
		Version: queryspec.JoinTreeV1, Collection: "assets", Output: "assets", Mode: "sum", SumField: fields[`$["cost"]`],
	}}
	oldSum := sum.String()
	pinned, err := queryLargeAsset(reader, "snapshots/start", query, oldSum)
	if err != nil || pinned.Snapshot == nil {
		t.Fatal("initial exact pinned snapshot", err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reader.ctx = cleanup
		if err := reader.call(http.MethodPost, "collections/assets/queries/snapshots/close", map[string]string{"token": pinned.Snapshot.Token}, "", nil); err != nil {
			t.Error("snapshot cleanup", err)
		}
	}()
	finishSetup()
	setupFinished = true
	t.Logf("large_mutation_baseline count=%d sum=%s source=%s setup_seconds=%.3f", pinned.Count, oldSum, pinned.Source, time.Since(begin).Seconds())
	finishMeasured := beginCost("measurement")
	start := time.Now()
	measurement, stop := context.WithDeadline(ctx, start.Add(150*time.Second))
	defer stop()
	writer.ctx, reader.ctx = measurement, measurement
	pinnedDone := make(chan error, 1)
	go func(reader client) {
		for reads := 0; time.Since(start) < time.Minute; reads++ {
			result, err := queryLargeAsset(reader, "snapshots/execute", map[string]any{"token": pinned.Snapshot.Token, "query": query}, oldSum)
			if err != nil || result.Source != pinned.Source {
				pinnedDone <- fmt.Errorf("pinned replay %d drift or error: %v", reads, err)
				return
			}
			t.Logf("large_mutation_pinned_exact read=%d elapsed_ms=%d", reads+1, time.Since(start).Milliseconds())
		}
		pinnedDone <- nil
	}(reader)

	burstCtx, cancelBursts := context.WithCancel(measurement)
	defer cancelBursts()
	// A retained diagnostic may add one burst after the original four.
	checks := make([]assetBurstCheck, max(4-firstBatch, 1))
	paceAssetBursts(burstCtx, start, 15*time.Second, len(checks), func(index int, scheduled time.Time) {
		batch := firstBatch + index
		check, err := measureAssetBurst(t, burstCtx, scheduled, writer, reader, query, batch)
		checks[index] = check
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("burst %d at %s: %v", batch, time.Since(scheduled), err)
			cancelBursts()
		}
	})
	if err := <-pinnedDone; err != nil {
		t.Error(err)
	}
	// Retained runs can finish their remaining writes before the 60-second
	// reader finishes. Check final readiness after the measurement window.
	if burstCtx.Err() == nil {
		if !poll(measurement, time.Second, func() bool {
			backlog = observeNamespaceBacklog(measurement, start, namespace)
			return backlog.empty()
		}) {
			t.Errorf("final derivation did not drain: %+v", backlog)
		} else {
			t.Logf("large_mutation_drain %+v", backlog)
		}
	}
	finishMeasured()
	// Grade captured cuts after timing and resource accounting. A later burst
	// can publish just part of its writes before a current answer is captured.
	if err := verifyAssetBursts(t, firstBatch, oldSum, pinned.Source, checks); err != nil {
		t.Error(err)
	}
}

func paceAssetBursts(ctx context.Context, start time.Time, interval time.Duration, batches int, run func(int, time.Time)) {
	var workers sync.WaitGroup
	defer workers.Wait()
	for i := 0; i < batches; i++ {
		scheduled := start.Add(time.Duration(i) * interval)
		timer := time.NewTimer(time.Until(scheduled))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		workers.Add(1)
		go func(index int, scheduled time.Time) {
			defer workers.Done()
			run(index, scheduled)
		}(i, scheduled)
	}
}

type assetBurstCheck struct {
	receipts []collectionapi.After
	schema   collectionapi.Schema
	result   collectionapi.Result
	finished time.Duration
}

func measureAssetBurst(t *testing.T, ctx context.Context, scheduled time.Time, writer, reader client, query collectionapi.Query, batch int) (check assetBurstCheck, err error) {
	t.Logf("large_mutation_burst_started batch=%d offset_ms=%d", batch, time.Since(scheduled).Milliseconds())
	ops := assetBurst(batch)
	visible, cancel := context.WithDeadline(ctx, scheduled.Add(15*time.Second))
	defer cancel()
	writer.ctx = visible
	for _, op := range ops {
		a, err := writer.write("assets", url.PathEscape(op.id), op.raw)
		a.RecordID = op.id
		check.receipts = append(check.receipts, a)
		if err != nil {
			return check, fmt.Errorf("ordinary HTTP mutation: %w", err)
		}
	}
	for _, a := range check.receipts {
		path := "collections/assets/records/" + url.PathEscape(a.RecordID) + "/operations/" + url.PathEscape(a.OperationID)
		for {
			var receipt collectionapi.Receipt
			if err := writer.call(http.MethodGet, path, nil, "", &receipt); err == nil && receipt.OperationID == a.OperationID && receipt.Published {
				break
			}
			select {
			case <-visible.Done():
				return check, fmt.Errorf("publication deadline: %w", visible.Err())
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
	if time.Since(scheduled) >= 15*time.Second {
		return check, fmt.Errorf("publication exceeded the visibility deadline")
	}
	t.Logf("large_mutation_visible batch=%d latency_ms=%d operations=%d", batch, time.Since(scheduled).Milliseconds(), len(check.receipts))
	cancel()
	ready, cancelReady := context.WithDeadline(ctx, scheduled.Add(30*time.Second))
	defer cancelReady()
	writer.ctx, reader.ctx = ready, ready
	current, fields, err := writer.schemaMatching("assets", check.receipts, func(s collectionapi.Schema) bool {
		return s.Source != "" && s.RecordsSeen > 0
	})
	if err != nil {
		return check, fmt.Errorf("current schema: %w", err)
	}
	check.schema = current
	t.Logf("large_mutation_current_schema_ready batch=%d elapsed_ms=%d", batch, time.Since(scheduled).Milliseconds())
	query.Collections = []collectionapi.CollectionVersion{{Collection: "assets", Generation: current.Generation, After: check.receipts}}
	query.Plan.SumField = fields[`$["cost"]`]
	check.result, err = readLargeAsset(reader, "execute", query)
	if err != nil {
		return check, fmt.Errorf("current aggregate: %w", err)
	}
	t.Logf("large_mutation_current_aggregate_returned batch=%d elapsed_ms=%d source=%s", batch, time.Since(scheduled).Milliseconds(), check.result.Source)
	for i, op := range ops {
		if err := getLargeAsset(reader, op.id, check.receipts[i].OperationID, op.raw, assetBurstRevision(i)); err != nil {
			return check, err
		}
		t.Logf("large_mutation_current_record_exact batch=%d operation=%d elapsed_ms=%d", batch, i, time.Since(scheduled).Milliseconds())
	}
	check.finished = time.Since(scheduled)
	if check.finished >= 30*time.Second {
		return check, fmt.Errorf("current checks exceeded the readiness deadline")
	}
	return check, nil
}

type assetCutRecord struct {
	ID, OperationID, Digest string
	Revision                int64
	Deleted                 bool
}

func verifyAssetBursts(t *testing.T, firstBatch int, baseSum, baselineSource string, checks []assetBurstCheck) error {
	var sources, ids []string
	seen := map[string]bool{}
	for i, check := range checks {
		for _, source := range []string{check.schema.Source, check.result.Source} {
			if source == "" || seen[source] {
				continue
			}
			if source == baselineSource {
				return fmt.Errorf("burst %d returned the pre-write content identity", firstBatch+i)
			}
			seen[source] = true
			sources = append(sources, source)
		}
		for _, op := range assetBurst(firstBatch + i) {
			ids = append(ids, op.id)
		}
	}
	if len(sources) == 0 {
		return nil
	}
	request, err := json.Marshal(struct{ Sources, IDs []string }{sources, ids})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "--context", "colima-json-capacity", "exec", "-i", "-e", "LARGE_MUTATION_CUT_ORACLE=1",
		"large-mutation-oracle", "/tmp/prepared-host.test", "-test.v", "-test.run=^TestLargeMutationCutOracle$", "-test.timeout=70s")
	cmd.Stdin = strings.NewReader(string(request))
	wire, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("native cut oracle: %w: %s", err, wire)
	}
	var cuts map[string][]assetCutRecord
	for _, line := range strings.Split(string(wire), "\n") {
		if _, payload, ok := strings.Cut(line, "large_mutation_cut_oracle "); ok {
			if err = json.Unmarshal([]byte(payload), &cuts); err != nil {
				return err
			}
			break
		}
	}
	for i, check := range checks {
		batch := firstBatch + i
		if check.schema.Source != "" {
			count, _, err := expectedAssetCut(firstBatch, i, baseSum, checks, cuts, check.schema.Source)
			if err != nil || count != check.schema.RecordsSeen {
				return fmt.Errorf("burst %d schema cut disagrees with native records: count=%d expected=%d %v", batch, check.schema.RecordsSeen, count, err)
			}
		}
		if check.result.Source != "" && check.result.Sum != nil {
			count, sum, err := expectedAssetCut(firstBatch, i, baseSum, checks, cuts, check.result.Source)
			if err != nil || count != check.result.Count || sum != *check.result.Sum {
				return fmt.Errorf("burst %d aggregate cut disagrees with native records: count=%d expected=%d sum=%s expected=%s %v", batch, check.result.Count, count, *check.result.Sum, sum, err)
			}
			if check.finished > 0 && check.finished < 30*time.Second {
				t.Logf("large_mutation_current_exact batch=%d elapsed_ms=%d count=%d sum=%s", batch, check.finished.Milliseconds(), count, sum)
			}
		}
	}
	return nil
}

func expectedAssetCut(firstBatch, through int, baseSum string, checks []assetBurstCheck, cuts map[string][]assetCutRecord, source string) (int64, string, error) {
	rows, ok := cuts[source]
	sum, valid := new(big.Int).SetString(baseSum, 10)
	if !ok || !valid {
		return 0, "", fmt.Errorf("unresolved native content identity %q", source)
	}
	byID := make(map[string]assetCutRecord, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	_, templates, _ := querytest.PlanFixture()
	count := int64(largeAssetRows)
	for i, check := range checks {
		batch := firstBatch + i
		for j, op := range assetBurst(batch) {
			r, present := byID[op.id]
			applied := j < len(check.receipts) && check.receipts[j].OperationID != "" && present && r.OperationID == check.receipts[j].OperationID
			if applied {
				digest := sha256.Sum256([]byte(op.raw))
				if r.Digest != hex.EncodeToString(digest[:]) || r.Revision != assetBurstRevision(j) || r.Deleted != (op.raw == "") {
					return 0, "", fmt.Errorf("committed bytes or revision mismatch for %s", op.id)
				}
				sum.Add(sum, big.NewInt(op.delta))
				if j == 1 {
					count++
				} else if j == 2 {
					count--
				}
				continue
			}
			if i <= through {
				return 0, "", fmt.Errorf("captured cut omits required burst %d record %s", batch, op.id)
			}
			if j == 1 && !present {
				continue
			}
			template := strings.SplitN(op.id, "/", 2)[0]
			digest := sha256.Sum256([]byte(assetTemplateRaw(templates["assets"][template], batch)))
			if j == 1 || !present || r.Deleted || r.Revision != 1 || r.Digest != hex.EncodeToString(digest[:]) {
				return 0, "", fmt.Errorf("unexpected revision or bytes for later burst record %s", op.id)
			}
		}
	}
	return count, sum.String(), nil
}

func TestLargeMutationPacingContinuesDuringEarlierReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	interval := 20 * time.Millisecond
	start := time.Now()
	later := make(chan struct{})
	paceAssetBursts(ctx, start, interval, 2, func(i int, scheduled time.Time) {
		if scheduled != start.Add(time.Duration(i)*interval) || time.Now().Before(scheduled) {
			t.Error("burst used the wrong schedule")
		}
		if i == 1 {
			close(later)
			return
		}
		select {
		case <-later:
		case <-ctx.Done():
			t.Error("earlier verification blocked the next scheduled burst")
		}
	})
}

func TestLargeMutationCutOracleIncludesOnlyMutationsPresentOnCut(t *testing.T) {
	var cuts = map[string][]assetCutRecord{"overlap": {}}
	checks := make([]assetBurstCheck, 2)
	for i := range checks {
		for j, op := range assetBurst(i) {
			token := fmt.Sprintf("operation-%d-%d", i, j)
			checks[i].receipts = append(checks[i].receipts, collectionapi.After{RecordID: op.id, OperationID: token})
			if i == 1 && j == 2 {
				// The native generator namespaces both the user and the realm.
				raw := `{"cost":200,"label":"C","links":[{"user":"u1/c4ca4238a0b923820dcc509a6f75849b","realm":"r2/c4ca4238a0b923820dcc509a6f75849b","enabled":true,"team":"g1/c4ca4238a0b923820dcc509a6f75849b"}]}`
				digest := sha256.Sum256([]byte(raw))
				cuts["overlap"] = append(cuts["overlap"], assetCutRecord{ID: op.id, Revision: 1, Digest: hex.EncodeToString(digest[:])})
				continue
			}
			digest := sha256.Sum256([]byte(op.raw))
			cuts["overlap"] = append(cuts["overlap"], assetCutRecord{ID: op.id, OperationID: token, Revision: assetBurstRevision(j),
				Digest: hex.EncodeToString(digest[:]), Deleted: j == 2})
		}
	}
	count, sum, err := expectedAssetCut(0, 0, "1000", checks, cuts, "overlap")
	if err != nil || count != largeAssetRows+1 || sum != "1206" {
		t.Fatal("partially overlapping cut", count, sum, err)
	}
	if _, _, err := expectedAssetCut(0, 1, "1000", checks, cuts, "overlap"); err == nil {
		t.Fatal("accepted a cut missing a required deletion")
	}
	cuts["overlap"][0].Digest = "wrong"
	if _, _, err := expectedAssetCut(0, 0, "1000", checks, cuts, "overlap"); err == nil {
		t.Fatal("accepted a known operation with the wrong bytes")
	}
}
