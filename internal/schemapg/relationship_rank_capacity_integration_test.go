package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

// This is a metadata-capacity gate, not a record-volume benchmark. It proves that
// ranked adjacency remains endpoint-local and hydrates only the selected top-k
// when each endpoint direction has more than one thousand equally worded inferred
// neighbors. Exact bucket execution is covered by the lakecontract counterpart.
func TestRelationshipRankedAdjacencyCapacityPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	namespace := fmt.Sprintf("rank-capacity-%d", time.Now().UnixNano())
	repo, err := New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), `DELETE FROM json_schema.automatic_relationships WHERE namespace=$1`, namespace)

	policy := schemacatalog.InferredPolicy{
		ID:           "rank-capacity-v1",
		Version:      schemacatalog.InferredRelationshipVersion,
		Weights:      [4]float64{0, 0.75, 0.25, 0},
		MinimumScore: 0.3516666666666666,
	}
	if policy.Validate() != nil {
		t.Fatal("invalid capacity policy")
	}
	const neighbors = 1025
	type fixture struct {
		records []schemacatalog.AutomaticRelationshipRecord
		target  int
	}
	build := func(root, prefix string, rootOnLeft bool) fixture {
		t.Helper()
		out := fixture{records: make([]schemacatalog.AutomaticRelationshipRecord, neighbors)}
		for i := range out.records {
			left, right := root, fmt.Sprintf("%s-%04d", prefix, i)
			leftPath, rightPath := "rootKey", "peerKey"
			if !rootOnLeft {
				left, right = right, root
				leftPath, rightPath = rightPath, leftPath
			}
			definition := schemacatalog.RelationDefinition{
				Left:        schemacatalog.RelationEndpoint{Collection: left, Generation: 1},
				Right:       schemacatalog.RelationEndpoint{Collection: right, Generation: 1},
				Pairs:       []schemacatalog.RelationPair{{Left: strings.Repeat("a", 64), Right: strings.Repeat("b", 64), Type: "string"}},
				Description: "assets installed software package inventory vulnerability observations",
			}
			features := schemacatalog.InferredFeatures{
				Version: schemacatalog.InferredRelationshipVersion, Values: [4]float64{0, 0.36, 0.36, 0},
				KeyType: "string", MatchedKeys: 36,
			}
			score, scoreErr := policy.Score(features)
			if scoreErr != nil {
				t.Fatal(scoreErr)
			}
			support := &schemacatalog.InferredSupport{
				Policy: policy.ID, PolicyDigest: policy.Digest(), Version: policy.Version,
				Score: score, MinimumScore: policy.MinimumScore, Features: features,
				Measurement: schemacatalog.RelationshipMeasurement{
					Version: "relationship-measurement-v2", Status: "exact", Method: "exact_distinct_keys_v1",
					LeftSource: fmt.Sprintf("left-%04d", i), RightSource: fmt.Sprintf("right-%04d", i),
				},
				Meaning: "statistical_association_not_identity_guarantee",
			}
			evidence := schemacatalog.AutomaticRelationshipEvidence{
				Kind: schemacatalog.AutomaticDirect, Definition: definition, Inference: support,
				SemanticStatus: "unknown", Current: true,
			}
			id, idErr := schemacatalog.AutomaticRelationshipID("capacity-tenant", evidence)
			if idErr != nil {
				t.Fatal(idErr)
			}
			out.records[i] = schemacatalog.AutomaticRelationshipRecord{
				ID: id, Revision: 1, State: schemacatalog.AutomaticInferredState, InputRevision: "rank-capacity-fixture",
				Evidence: evidence,
				Decision: schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticUse, Direction: "bidirectional", Reasons: []string{"weighted_association"}},
				Bindings: []schemacatalog.RelationBinding{{
					Left: schemacatalog.Reference{Path: []string{leftPath}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{rightPath}, Type: "string"},
				}},
			}
			if out.records[i].ID > out.records[out.target].ID {
				out.target = i
			}
		}
		targetFeatures := out.records[out.target].Evidence.Inference.Features
		targetFeatures.Values = [4]float64{0, 0.95, 0.95, 0}
		targetFeatures.MatchedKeys = 95
		targetScore, scoreErr := policy.Score(targetFeatures)
		if scoreErr != nil {
			t.Fatal(scoreErr)
		}
		out.records[out.target].Evidence.Inference.Features = targetFeatures
		out.records[out.target].Evidence.Inference.Score = targetScore
		for _, record := range out.records {
			if record.Validate("capacity-tenant") != nil {
				t.Fatal("invalid capacity relationship", record.ID)
			}
		}
		return out
	}

	left := build("capacity-left-root", "left-peer", true)
	right := build("capacity-right-root", "right-peer", false)
	type insertRow struct {
		ID      string          `json:"id"`
		Payload json.RawMessage `json:"payload"`
	}
	rows := make([]insertRow, 0, len(left.records)+len(right.records))
	for _, group := range [][]schemacatalog.AutomaticRelationshipRecord{left.records, right.records} {
		for _, record := range group {
			payload, marshalErr := json.Marshal(record)
			if marshalErr != nil {
				t.Fatal(marshalErr)
			}
			rows = append(rows, insertRow{ID: record.ID, Payload: payload})
		}
	}
	batch, err := json.Marshal(rows)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO json_schema.automatic_relationships
(scope,namespace,tenant,id,revision,state,input_revision,payload)
SELECT $1,$2,'capacity-tenant',x.id,1,'system_inferred','rank-capacity-fixture',x.payload
FROM jsonb_to_recordset($3::jsonb) AS x(id text,payload jsonb)`, repo.discoveryScope("capacity-tenant"), namespace, batch); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `ANALYZE json_schema.automatic_relationships`); err != nil {
		t.Fatal(err)
	}

	type direction struct {
		name, root string
		fixture    fixture
	}
	for _, current := range []direction{{"left-endpoint", "capacity-left-root", left}, {"right-endpoint", "capacity-right-root", right}} {
		t.Run(current.name, func(t *testing.T) {
			targetID := current.fixture.records[current.fixture.target].ID
			digest := policy.Digest()
			ordinary, searchErr := repo.SearchRelations(ctx, "capacity-tenant", schemacatalog.RelationSearch{
				Collection: current.root, State: "approved", Limit: 8, InferredPolicyDigest: &digest,
			})
			if searchErr != nil || ordinary.NextID == "" {
				t.Fatal("ordinary capacity page", searchErr, ordinary)
			}
			for _, relation := range ordinary.Relations {
				if relation.ID == targetID {
					t.Fatal("max-ID target entered ordinary first page")
				}
			}

			search := schemacatalog.RelationSearch{
				Collection: current.root, State: "approved", Limit: 8,
				RelevantTerms:        []string{"assets", "installed", "software", "package", "inventory", "vulnerability", "observations"},
				InferredPolicyDigest: &digest,
			}
			durations := make([]time.Duration, 0, 5)
			for attempt := 0; attempt < 5; attempt++ {
				started := time.Now()
				page, pageErr := repo.SearchRelations(ctx, "capacity-tenant", search)
				durations = append(durations, time.Since(started))
				if pageErr != nil || len(page.Relations) != 8 || page.Relations[0].ID != targetID || page.Relations[0].Inference == nil || page.Relations[0].Inference.Score != 0.95 {
					t.Fatal("ranked capacity page", attempt, pageErr, page)
				}
			}
			sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
			p95 := durations[len(durations)-1]
			if p95 > 500*time.Millisecond {
				t.Fatalf("ranked adjacency p95 exceeded local gate: %s", p95)
			}

			args := []any{repo.discoveryScope("capacity-tenant"), namespace, "capacity-tenant", current.root, "", 9, &digest, nil, search.RelevantTerms, nil}
			var hydratedRows, hydratedBytes int64
			if err := db.QueryRowContext(ctx, `SELECT count(*),COALESCE(sum(octet_length(payload::text)),0) FROM (`+executableRelationshipSearchSQL+`) selected`, args...).Scan(&hydratedRows, &hydratedBytes); err != nil {
				t.Fatal(err)
			}
			if hydratedRows != 9 {
				t.Fatalf("ranked query hydrated %d payloads, want exactly top-k plus continuation sentinel", hydratedRows)
			}

			planRows, explainErr := db.QueryContext(ctx, "EXPLAIN (ANALYZE,BUFFERS,FORMAT TEXT) "+executableRelationshipSearchSQL, args...)
			if explainErr != nil {
				t.Fatal(explainErr)
			}
			var plan strings.Builder
			for planRows.Next() {
				var line string
				if err := planRows.Scan(&line); err != nil {
					planRows.Close()
					t.Fatal(err)
				}
				plan.WriteString(line)
				plan.WriteByte('\n')
			}
			if err := planRows.Err(); err != nil {
				planRows.Close()
				t.Fatal(err)
			}
			if err := planRows.Close(); err != nil {
				t.Fatal(err)
			}
			for _, index := range []string{"automatic_relationships_left_rank_v4", "automatic_relationships_right_rank_v4", "automatic_relationships_pkey"} {
				if !strings.Contains(plan.String(), index) {
					t.Fatalf("capacity plan lost %s:\n%s", index, plan.String())
				}
			}
			t.Logf("rank_capacity direction=%s neighbors=%d searches=5 p95_ms=%.3f hydrated_rows=%d hydrated_bytes=%d", current.name, neighbors, float64(p95.Microseconds())/1000, hydratedRows, hydratedBytes)
		})
	}
}
