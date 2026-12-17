package lakecontract

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

type strengtheningBreadthCase struct {
	id       string
	label    string
	expected string
	typ      string
	array    bool
	left     []any
	right    []any
	leftN    int
	rightN   int
}

type strengtheningBreadthHash struct {
	value any
	hash  uint64
}

func strengtheningBreadthTenant(id string) string {
	return "strengthening-" + strings.ReplaceAll(id, ".", "-")
}

func strengtheningBreadthSample(kind string, render func(int) any, sharedN, uniqueN int) ([]any, []any) {
	values := make([]strengtheningBreadthHash, 4096)
	for i := range values {
		value := render(i)
		canonical := fmt.Sprint(value)
		if kind == "number" {
			canonical = strengtheningBreadthCanonicalInteger(canonical)
		}
		sum := sha256.Sum256([]byte(kind + "\x00" + canonical))
		values[i] = strengtheningBreadthHash{value: value, hash: binary.BigEndian.Uint64(sum[:8])}
	}
	sort.Slice(values, func(i, j int) bool { return values[i].hash < values[j].hash })
	left, right := make([]any, 0, sharedN+uniqueN), make([]any, 0, sharedN+uniqueN)
	for _, entry := range values[:sharedN] {
		left, right = append(left, entry.value), append(right, entry.value)
	}
	for _, entry := range values[len(values)-2*uniqueN : len(values)-uniqueN] {
		left = append(left, entry.value)
	}
	for _, entry := range values[len(values)-uniqueN:] {
		right = append(right, entry.value)
	}
	return left, right
}

func strengtheningBreadthCanonicalInteger(value string) string {
	trimmed := strings.TrimRight(value, "0")
	if trimmed == "" {
		return "0"
	}
	return fmt.Sprintf("%se%d", trimmed, len(value)-len(trimmed))
}

func strengtheningBreadthDistinct(prefix string, leftN, rightN, matched int) ([]any, []any) {
	left, right := make([]any, 0, leftN), make([]any, 0, rightN)
	for i := 0; i < matched; i++ {
		value := fmt.Sprintf("%s-shared-%04d", prefix, i)
		left, right = append(left, value), append(right, value)
	}
	for i := matched; i < leftN; i++ {
		left = append(left, fmt.Sprintf("%s-left-%04d", prefix, i))
	}
	for i := matched; i < rightN; i++ {
		right = append(right, fmt.Sprintf("%s-right-%04d", prefix, i))
	}
	return left, right
}

func strengtheningBreadthUUID(i int) any {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", i+1)
}

func strengtheningBreadthCases() []strengtheningBreadthCase {
	makeCase := func(id, label, expected, typ string, left, right []any, leftN, rightN int) strengtheningBreadthCase {
		return strengtheningBreadthCase{id: id, label: label, expected: expected, typ: typ, left: left, right: right, leftN: leftN, rightN: rightN}
	}
	var out []strengtheningBreadthCase
	addDistinct := func(id, label, expected string, leftN, rightN, matched, records int) {
		left, right := strengtheningBreadthDistinct(id, leftN, rightN, matched)
		out = append(out, makeCase(id, label, expected, "string", left, right, records, records))
	}
	addDistinct("string.full", "useful", "confirmed", 100, 100, 100, 100)
	addDistinct("string.directional-subset", "useful", "confirmed", 16, 100, 16, 100)
	addDistinct("string.partial", "useful", "confirmed", 100, 100, 80, 100)
	addDistinct("string.non-id-association", "useful", "confirmed", 72, 64, 64, 100)
	left, right := strengtheningBreadthSample("string", func(i int) any { return fmt.Sprintf("large-true-%05d", i) }, 512, 128)
	out = append(out, makeCase("string.sampled-large-true", "useful", "confirmed", "string", left, right, 640, 640))
	arrayValues := make([]any, 0, 100)
	for i := 0; i < 80; i++ {
		arrayValues = append(arrayValues, fmt.Sprintf("member-%03d", i))
	}
	arrayValues = append(arrayValues, arrayValues[:20]...)
	out = append(out, strengtheningBreadthCase{id: "array.membership", label: "useful", expected: "confirmed", typ: "string", array: true, left: append([]any(nil), arrayValues...), right: append([]any(nil), arrayValues...), leftN: 100, rightN: 100})
	uuidOne := []any{strengtheningBreadthUUID(1)}
	out = append(out, makeCase("uuid.singleton-reference", "useful", "confirmed", "string", uuidOne, append([]any(nil), uuidOne...), 100, 100))
	uuidLeft, uuidRight := make([]any, 0, 10), make([]any, 0, 10)
	for i := 0; i < 9; i++ {
		uuidLeft, uuidRight = append(uuidLeft, strengtheningBreadthUUID(10+i)), append(uuidRight, strengtheningBreadthUUID(10+i))
	}
	uuidLeft, uuidRight = append(uuidLeft, strengtheningBreadthUUID(100)), append(uuidRight, strengtheningBreadthUUID(101))
	out = append(out, makeCase("uuid.partial-reference", "useful", "confirmed", "string", uuidLeft, uuidRight, 100, 100))
	integers := make([]any, 100)
	for i := range integers {
		integers[i] = int64(20000 + i)
	}
	integerRight := append([]any(nil), integers[:96]...)
	for i := 0; i < 4; i++ {
		integerRight = append(integerRight, int64(30000+i))
	}
	out = append(out, makeCase("integer.scoped-reference", "useful", "confirmed", "integer", integers, integerRight, 100, 100))

	left, right = strengtheningBreadthSample("string", func(i int) any { return fmt.Sprintf("tail-string-%05d", i) }, 128, 512)
	out = append(out, makeCase("string.misleading-sample-tail", "unrelated", "vetoed", "string", left, right, 640, 640))
	noise := schemacatalog.RelationshipNoiseTokens()[:13]
	placeholder := make([]any, 0, 97)
	for i, token := range noise {
		repeat := 7
		if i == len(noise)-1 {
			repeat = 10
		}
		for j := 0; j < repeat; j++ {
			placeholder = append(placeholder, token)
		}
	}
	placeholder = append(placeholder, "legitimate-a", "legitimate-b", "legitimate-c")
	out = append(out, makeCase("string.placeholder-dominated", "unrelated", "vetoed", "string", placeholder, append([]any(nil), placeholder...), 100, 100))
	left, right = strengtheningBreadthSample("string", strengtheningBreadthUUID, 128, 512)
	out = append(out, makeCase("uuid.misleading-sample-tail", "unrelated", "vetoed", "string", left, right, 640, 640))
	left, right = strengtheningBreadthSample("number", func(i int) any { return int64(40000 + i) }, 128, 512)
	out = append(out, makeCase("integer.misleading-sample-tail", "unrelated", "vetoed", "integer", left, right, 640, 640))

	temporal := make([]any, 100)
	for i := range temporal {
		temporal[i] = time.Date(2026, 1, 1, 0, 0, i, 0, time.UTC).Format(time.RFC3339)
	}
	out = append(out, makeCase("string.temporal-domain", "unrelated", "rejected", "string", temporal, append([]any(nil), temporal...), 100, 100))
	booleans := make([]any, 100)
	for i := range booleans {
		booleans[i] = i%2 == 0
	}
	out = append(out, makeCase("boolean.shared-domain", "unrelated", "rejected", "boolean", booleans, append([]any(nil), booleans...), 100, 100))
	floats := make([]any, 100)
	for i := range floats {
		floats[i] = json.Number(fmt.Sprintf("%d.%02d", i+1, i))
	}
	out = append(out, makeCase("float.shared-domain", "unrelated", "rejected", "number", floats, append([]any(nil), floats...), 100, 100))
	addDistinct("string.low-cardinality", "unrelated", "rejected", 8, 8, 8, 100)
	addDistinct("string.low-overlap", "unrelated", "rejected", 100, 100, 15, 100)
	out = append(out, makeCase("integer.unscoped", "unrelated", "rejected", "integer", integers, append([]any(nil), integers...), 100, 100))
	addDistinct("string.conflicting-scope", "unrelated", "rejected", 100, 100, 100, 100)

	addDistinct("string.copied-namespace", "ambiguous", "confirmed", 64, 64, 64, 100)
	out = append(out, makeCase("uuid.copied-singleton", "ambiguous", "confirmed", "string", uuidOne, append([]any(nil), uuidOne...), 100, 100))
	out = append(out, makeCase("integer.compatible-copied-range", "ambiguous", "confirmed", "integer", integers, append([]any(nil), integers...), 100, 100))
	return out
}

func strengtheningBreadthScopes(cases []strengtheningBreadthCase) []schemacatalog.IdentityScope {
	var scopes []schemacatalog.IdentityScope
	for _, tc := range cases {
		tenant := strengtheningBreadthTenant(tc.id)
		member := func(collection string) schemacatalog.IdentityMember {
			return schemacatalog.IdentityMember{Collection: collection, Path: []string{map[string]string{"left": "foreign", "right": "primary"}[collection]}, Type: "integer"}
		}
		switch tc.id {
		case "integer.scoped-reference", "integer.misleading-sample-tail", "integer.compatible-copied-range":
			scopes = append(scopes, schemacatalog.IdentityScope{Tenant: tenant, ID: "scope-" + strings.ReplaceAll(tc.id, ".", "-"), Members: []schemacatalog.IdentityMember{member("left"), member("right")}})
		case "string.conflicting-scope":
			left := schemacatalog.IdentityMember{Collection: "left", Path: []string{"foreign"}, Type: "string"}
			right := schemacatalog.IdentityMember{Collection: "right", Path: []string{"primary"}, Type: "string"}
			scopes = append(scopes,
				schemacatalog.IdentityScope{Tenant: tenant, ID: "scope-conflict-left", Members: []schemacatalog.IdentityMember{left, {Collection: "left-context", Path: []string{"id"}, Type: "string"}}},
				schemacatalog.IdentityScope{Tenant: tenant, ID: "scope-conflict-right", Members: []schemacatalog.IdentityMember{right, {Collection: "right-context", Path: []string{"id"}, Type: "string"}}},
			)
		}
	}
	return scopes
}

func strengtheningBreadthRaw(tc strengtheningBreadthCase, side string, index int) string {
	values, total, field := tc.left, tc.leftN, "foreign"
	if side == "right" {
		values, total, field = tc.right, tc.rightN, "primary"
	}
	var raw []byte
	if index >= len(values) {
		raw, _ = json.Marshal(map[string]any{"padding": fmt.Sprintf("%s-%s-%04d", tc.id, side, index), "present": false})
	} else if tc.array {
		container := map[string]string{"left": "members", "right": "owners"}[side]
		raw, _ = json.Marshal(map[string]any{container: []any{map[string]any{field: values[index]}}})
	} else {
		raw, _ = json.Marshal(map[string]any{field: values[index]})
	}
	if index >= total {
		panic("relationship breadth record exceeds declared population")
	}
	return string(raw)
}

func strengtheningBreadthFieldPath(tc strengtheningBreadthCase, side string) string {
	if tc.array {
		if side == "left" {
			return `$["members"][]["foreign"]`
		}
		return `$["owners"][]["primary"]`
	}
	if side == "left" {
		return `$["foreign"]`
	}
	return `$["primary"]`
}

func strengtheningBreadthPublish(t *testing.T, admission *lakerecords.Admission, writes []lakerecords.Write) {
	t.Helper()
	ctx := context.Background()
	if _, err := admission.Submit(ctx, writes); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		complete := true
		for _, write := range writes {
			receipt, err := admission.Receipt(ctx, write.Key, write.OperationID)
			if err != nil {
				t.Fatal(err)
			}
			complete = complete && receipt.Complete
		}
		if complete {
			return
		}
		if _, err := admission.Step(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("relationship breadth writes did not publish")
}

func strengtheningBreadthTargetRecord(ctx context.Context, db *sql.DB, warehouse, tenant, leftID, rightID string) (schemacatalog.AutomaticRelationshipRecord, bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT payload FROM json_schema.automatic_relationships
WHERE namespace=$1 AND tenant=$2 AND left_collection='left' AND right_collection='right'`, warehouse, tenant)
	if err != nil {
		return schemacatalog.AutomaticRelationshipRecord{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var record schemacatalog.AutomaticRelationshipRecord
		if err = rows.Scan(&raw); err != nil {
			return record, false, err
		}
		if err = json.Unmarshal(raw, &record); err != nil {
			return record, false, err
		}
		if len(record.Evidence.Definition.Pairs) == 1 && record.Evidence.Definition.Pairs[0].Left == leftID && record.Evidence.Definition.Pairs[0].Right == rightID {
			return record, true, nil
		}
	}
	return schemacatalog.AutomaticRelationshipRecord{}, false, rows.Err()
}

func TestLakeRelationshipStrengtheningBreadth(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-sketch-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if json.Unmarshal(policyBytes, &policy) != nil || policy.Validate() != nil {
		t.Fatal("invalid sketch policy")
	}
	cases := strengtheningBreadthCases()
	warehouse, db, store, admission, _ := projectedQueueFixture(t)
	receipts := map[string]map[string][]collectionapi.After{}
	for _, tc := range cases {
		tenant := strengtheningBreadthTenant(tc.id)
		receipts[tenant] = map[string][]collectionapi.After{}
		for _, side := range []string{"left", "right"} {
			collection := jsonprofile.Collection{TenantID: tenant, CollectionID: side}
			if err = store.EnsureCollection(context.Background(), collection); err != nil {
				t.Fatal(err)
			}
			total := tc.leftN
			if side == "right" {
				total = tc.rightN
			}
			for start := 0; start < total; start += 128 {
				end := min(start+128, total)
				writes := make([]lakerecords.Write, 0, end-start)
				for i := start; i < end; i++ {
					writes = append(writes, newQueueWrite(t, admission, collection, fmt.Sprintf("%04d", i), strengtheningBreadthRaw(tc, side, i)))
				}
				strengtheningBreadthPublish(t, admission, writes)
				for _, write := range writes {
					receipts[tenant][side] = append(receipts[tenant][side], collectionapi.After{RecordID: write.Key.RecordID, OperationID: write.OperationID})
				}
			}
		}
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy, automaticScopes: strengtheningBreadthScopes(cases)}
	h.open()
	defer h.close()
	fieldIDs := map[string]map[string]string{}
	for _, tc := range cases {
		tenant := strengtheningBreadthTenant(tc.id)
		fieldIDs[tenant] = map[string]string{}
		for _, side := range []string{"left", "right"} {
			collection := jsonprofile.Collection{TenantID: tenant, CollectionID: side}
			cut := receipts[tenant][side]
			for start := 0; start < len(cut); start += 64 {
				deadline := time.Now().Add(45 * time.Second)
				for {
					schema, schemaErr := h.ports.Schema(context.Background(), collection, cut[start:min(start+64, len(cut))])
					if schemaErr == nil && schema.State == "ready" {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("schema did not become ready", tc.id, side, schemaErr, schema)
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			_, page, pageErr := h.ports.CurrentSchemaFields(context.Background(), collection, 32)
			if pageErr != nil {
				t.Fatal(pageErr)
			}
			wantPath := strengtheningBreadthFieldPath(tc, side)
			for _, field := range page.Fields {
				if field.Path == wantPath {
					fieldIDs[tenant][side] = field.ID
				}
			}
			if fieldIDs[tenant][side] == "" {
				t.Fatal("target field absent from inferred schema", tc.id, side, wantPath)
			}
		}
	}
	artifactDeadline := time.Now().Add(45 * time.Second)
	expectedArtifacts := 0
	for _, tc := range cases {
		if !tc.array {
			expectedArtifacts += 2
		}
	}
	for {
		var ready, pending, completed int
		if err = db.QueryRow(`SELECT
	(SELECT count(*) FROM lake_admission.projection_artifacts a JOIN lake_admission.collections c USING(namespace,scope)
	 WHERE a.namespace=$1 AND c.tenant LIKE 'strengthening-%'),
	(SELECT count(*) FROM lake_admission.projection_artifact_work a JOIN lake_admission.collections c USING(namespace,scope)
	 WHERE a.namespace=$1 AND c.tenant LIKE 'strengthening-%' AND a.requested>a.completed),
	(SELECT count(*) FROM lake_admission.projection_artifact_work a JOIN lake_admission.collections c USING(namespace,scope)
	 WHERE a.namespace=$1 AND c.tenant LIKE 'strengthening-%' AND a.requested=a.completed)`, warehouse).Scan(&ready, &pending, &completed); err != nil {
			t.Fatal(err)
		}
		if ready == expectedArtifacts && pending == 0 && completed == len(cases)*2 {
			break
		}
		if time.Now().After(artifactDeadline) {
			t.Fatal("breadth projection artifacts not ready", ready, pending, completed, expectedArtifacts, len(cases)*2)
		}
		time.Sleep(25 * time.Millisecond)
	}

	runnerContext, cancel := context.WithCancel(context.Background())
	var runnerWG sync.WaitGroup
	runnerErrors := make(chan error, 2)
	closes := make([]func() error, 0, 2)
	for i := 0; i < 2; i++ {
		handlers, closeReader, handlerErr := h.ports.BackgroundAutomationHandlers(h.repo, nil)
		if handlerErr != nil {
			t.Fatal(handlerErr)
		}
		closes = append(closes, closeReader)
		runner := backgroundwork.Runner{Store: h.repo, Handlers: handlers,
			Budget: backgroundwork.Budget{
				WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128, OutputBytes: 256 << 10,
				ModelCalls: 2, InputTokens: 32_000, OutputTokens: 8_000,
			},
			Lease: time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond,
			CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second}
		runnerWG.Add(1)
		go func() {
			defer runnerWG.Done()
			runnerErrors <- runner.Run(runnerContext)
		}()
	}
	defer func() {
		cancel()
		runnerWG.Wait()
		close(runnerErrors)
		for runErr := range runnerErrors {
			if runErr != nil && !errors.Is(runErr, context.Canceled) {
				t.Error(runErr)
			}
		}
		for _, closeReader := range closes {
			if closeErr := closeReader(); closeErr != nil {
				t.Error(closeErr)
			}
		}
	}()

	deadline := time.Now().Add(90 * time.Second)
	completed := map[string]bool{}
	for time.Now().Before(deadline) && len(completed) < len(cases) {
		for _, tc := range cases {
			if completed[tc.id] {
				continue
			}
			tenant := strengtheningBreadthTenant(tc.id)
			record, found, recordErr := strengtheningBreadthTargetRecord(context.Background(), db, warehouse, tenant, fieldIDs[tenant]["left"], fieldIDs[tenant]["right"])
			if recordErr != nil {
				t.Fatal(recordErr)
			}
			page, pageErr := h.repo.ListAutomaticRelationships(context.Background(), tenant, "left", "", 32)
			if pageErr != nil {
				t.Fatal(pageErr)
			}
			switch tc.expected {
			case "confirmed":
				if found && record.State == schemacatalog.AutomaticInferredState && record.Evidence.Strengthening != nil && record.Evidence.Strengthening.Outcome == schemacatalog.ExactStrengtheningConfirmed && len(page.Relations) == 1 && page.Relations[0].ID == record.ID {
					completed[tc.id] = true
				}
			case "vetoed":
				if found && record.State == schemacatalog.AutomaticInternal && record.Evidence.Strengthening != nil && record.Evidence.Strengthening.Outcome == schemacatalog.ExactStrengtheningVetoed && len(page.Relations) == 0 {
					completed[tc.id] = true
				}
			case "rejected":
				if len(page.Relations) == 0 {
					var total, active int
					if err = db.QueryRow(`SELECT count(*), count(*) FILTER (WHERE state IN ('pending','running')) FROM json_schema.background_jobs WHERE namespace=$1 AND tenant=$2`, warehouse, tenant).Scan(&total, &active); err != nil {
						t.Fatal(err)
					}
					if total > 0 && active == 0 {
						completed[tc.id] = true
					}
				}
			}
		}
		if len(completed) < len(cases) {
			time.Sleep(30 * time.Millisecond)
		}
	}
	if len(completed) != len(cases) {
		var missing []string
		for _, tc := range cases {
			if !completed[tc.id] {
				missing = append(missing, tc.id)
			}
		}
		t.Fatal("relationship strengthening breadth did not converge", missing)
	}
	counts := map[string]int{}
	for _, tc := range cases {
		counts[tc.label+":"+tc.expected]++
	}
	if counts["useful:confirmed"] != 9 || counts["unrelated:vetoed"] != 4 || counts["unrelated:rejected"] != 7 || counts["ambiguous:confirmed"] != 3 {
		t.Fatal("unexpected breadth coverage", counts)
	}
	var attempts, retried, incomplete, failed int
	if err = db.QueryRow(`SELECT coalesce(max(attempt),0), count(*) FILTER (WHERE attempt>1),
	count(*) FILTER (WHERE state<>'completed'), count(*) FILTER (WHERE state='failed') FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant LIKE 'strengthening-%' AND kind='relationship_strengthen'`, warehouse).Scan(&attempts, &retried, &incomplete, &failed); err != nil {
		t.Fatal(err)
	}
	if attempts > 2 || incomplete != 0 || failed != 0 {
		t.Fatal("strengthening breadth jobs exceeded bounded retry or did not complete", attempts, retried, incomplete, failed)
	}
	t.Logf("relationship_strengthening_breadth cases=%d useful_confirmed=9 unrelated_sketch_rejected=7 unrelated_exact_vetoed=4 ambiguous_confirmed=3 max_attempt=%d retried=%d", len(cases), attempts, retried)
}
