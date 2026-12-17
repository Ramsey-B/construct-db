package lakecontract

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
)

// First live run is a holdout; inspected failures turn this into a regression.
// Expected memberships and reference plans are never sent to a real provider.
//
//go:embed testdata/questions-topology-v2.json
var topologyJSON []byte

const topologySHA = "ff28ebe72459c09db35975ba8e7b27a93efa2fc5589498309e4f816f7f5d4b9f"

func topologyFixture(t *testing.T) breadthFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(topologyJSON)) != topologySHA {
		t.Fatal("frozen topology fixture changed")
	}
	var f breadthFixture
	if err := json.Unmarshal(topologyJSON, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestQuestionsTopologyOracle(t *testing.T) {
	f := topologyFixture(t)
	if len(f.Records) != 11 || len(f.Relationships) != 8 || len(f.Cases) != 12 {
		t.Fatal("fixture inventory changed")
	}
	for _, c := range f.Cases {
		if c.Refusal != "" {
			continue
		}
		oracle := holdoutFixture{Records: f.Records}
		want, err := holdoutOracle(oracle, c.holdoutCase)
		if err != nil {
			t.Fatal(err)
		}
		p := c.Plan
		p.Collection, p.Output, p.Mode = c.Collection, c.Collection, c.Mode
		out := collectionapi.QuestionResult{Status: "answered", Plan: &p, Result: &want}
		if err := gradeHoldout(oracle, c.holdoutCase, out); err != nil {
			t.Fatal(err)
		}
		want.Count++
		if gradeHoldout(oracle, c.holdoutCase, out) == nil {
			t.Fatal("wrong answer accepted")
		}
		for _, id := range c.IDs {
			if id == "noise" || strings.HasPrefix(id, "trap-") {
				t.Fatal("trap in expected membership")
			}
		}
	}
}

func TestLakeQuestionTopology(t *testing.T)     { runQuestionTopology(t, false) }
func TestLakeQuestionTopologyLive(t *testing.T) { runQuestionTopology(t, true) }

func runQuestionTopology(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit isolated qualification")
	}
	if capacityFile("cpu.max") != "200000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("requires fixed 2CPU/2GiB runner")
	}
	f := topologyFixture(t)
	var provider collectionapi.ModelProvider
	var usage *sustainedUsage
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		usage = &sustainedUsage{base: p.Client().Transport}
		p.Client().Transport = usage
		provider = p
		t.Logf("topology_model model=%s backend=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
	}
	var calls atomic.Int64
	var tree treeFixture
	var chosen breadthCase // requests are sequential; initialized before each request
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		calls.Add(1)
		if live {
			return provider.ProposeStructured(ctx, instructions, body, schema)
		}
		if err := workloadWait(ctx, time.Now().Add(time.Second)); err != nil {
			return nil, err
		}
		var m struct {
			Version       string                          `json:"version"`
			Searches      []collectionapi.DiscoverySearch `json:"searches"`
			QueryMetadata *collectionapi.QuestionContext  `json:"query_metadata"`
			Inspections   []struct {
				Collection string `json:"collection"`
				Related    []struct {
					Collection string `json:"collection"`
				} `json:"related_collections"`
			} `json:"inspections"`
		}
		if err := json.Unmarshal(body, &m); err != nil {
			return nil, err
		}
		// breadthPlan resolves paths in-place; keep the frozen fixture reusable.
		cloneBytes, _ := json.Marshal(chosen)
		var clone breadthCase
		if err := json.Unmarshal(cloneBytes, &clone); err != nil {
			return nil, err
		}
		p := breadthPlan(t, tree, clone)
		d := map[string]any{"status": "query", "plan": p}
		if m.Version == "collection-discovery-v1" {
			known, inspected := map[string]bool{}, map[string]bool{}
			for _, s := range m.Searches {
				for _, c := range s.Page.Collections {
					known[c.Collection] = true
				}
			}
			for _, i := range m.Inspections {
				inspected[i.Collection] = true
				for _, r := range i.Related {
					known[r.Collection] = true
				}
			}
			complete := true
			for _, col := range chosen.Scope {
				complete = complete && known[col]
			}
			switch {
			case len(m.Searches) == 0:
				d = map[string]any{"action": "resolve", "collection": chosen.Collection}
			case complete && m.QueryMetadata != nil:
				d = map[string]any{"action": "query", "collections": chosen.Scope, "plan": p}
			case complete:
				d = map[string]any{"action": "select", "collections": chosen.Scope}
			default:
				for _, col := range chosen.Scope {
					if known[col] && !inspected[col] {
						d = map[string]any{"action": "inspect", "collection": col}
						break
					}
				}
			}
		}
		return json.Marshal(map[string]any{"version": m.Version, "decision": d})
	})
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	tree = seedBreadth(t, h, f)
	t.Logf("topology_fixture sha256=%s warehouse=%s actual_collections=100 supported=9 controls=3 recovery=3 live=%t", topologySHA, warehouse, live)
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Minute)
	defer cancel()
	var admitted atomic.Int64
	var lastWrites []acceptanceMutation
	answered, controls, overlapped := 0, 0, 0
	for _, c := range f.Cases {
		if !live && c.Refusal != "" {
			continue
		}
		chosen = c
		beforeCalls, beforeWrites := calls.Load(), admitted.Load()
		started := time.Now()
		writes := make(chan []ingestAck, 1)
		if c.Refusal == "" {
			// Change a permanently nonmatching row in the QUERIED collection.
			// This checks metadata churn/availability, not changing-result freshness.
			go func(c breadthCase) {
				acks := []ingestAck{}
				for i := 0; i < 4; i++ {
					due := started.Add(500*time.Millisecond + time.Duration(i)*time.Second)
					if err := workloadWait(ctx, due); err != nil {
						acks = append(acks, ingestAck{err: err})
						break
					}
					lag := time.Since(due)
					if lag > 250*time.Millisecond {
						acks = append(acks, ingestAck{err: fmt.Errorf("write schedule lag %s", lag)})
						break
					}
					raw := strings.Replace(f.Records[c.Collection]["noise"], `"heartbeat":0`, fmt.Sprintf(`"heartbeat":%d`, admitted.Load()+1), 1)
					m := acceptanceMutation{col: c.Collection, id: "noise", raw: raw}
					admit, stop := context.WithTimeout(ctx, 2*time.Second)
					b, err := ingestHTTP(admit, h.server.URL, m.col, m.id, "POST", "/operations", "", "", 201)
					var op struct {
						Operation string `json:"operation_id"`
					}
					if err == nil {
						err = json.Unmarshal(b, &op)
						if op.Operation == "" {
							err = fmt.Errorf("missing operation")
						}
					}
					m.op = op.Operation
					if err == nil {
						b, err = ingestHTTP(admit, h.server.URL, m.col, m.id, "PUT", "", raw, m.op, 202)
					}
					var receipt collectionapi.Receipt
					if err == nil {
						err = json.Unmarshal(b, &receipt)
						m.revision = receipt.Revision
						if m.revision < 2 {
							err = fmt.Errorf("invalid replacement revision")
						}
					}
					stop()
					acks = append(acks, ingestAck{mutation: m, lag: lag, err: err})
					if err != nil {
						break
					}
					admitted.Add(1)
				}
				writes <- acks
			}(c)
		}
		reply := followupLoadRequest(ctx, h.server.URL, map[string]any{"question": c.Question})
		during := admitted.Load() - beforeWrites
		var out collectionapi.QuestionResult
		var err error
		if reply.err != nil {
			err = reply.err
		} else if reply.status != 200 {
			err = fmt.Errorf("HTTP %d: %s", reply.status, reply.body)
		} else if err = json.Unmarshal(reply.body, &out); err == nil {
			err = gradeHoldout(holdoutFixture{Records: f.Records}, c.holdoutCase, out)
		}
		if c.Refusal != "" && (out.Page != nil || len(out.ExecutedQueries) != 0) {
			err = fmt.Errorf("control returned executable data")
		}
		t.Logf("topology_answer case=%s status=%s reason=%s exact=%t elapsed_ms=%d calls=%d writes_during=%d", c.Name, out.Status, out.Reason, err == nil, reply.elapsed.Milliseconds(), calls.Load()-beforeCalls, during)
		if c.Refusal == "" {
			acks := <-writes
			for _, ack := range acks {
				if ack.err != nil {
					t.Fatal(ack.err)
				}
				lastWrites = append(lastWrites, ack.mutation)
			}
			if len(acks) != 4 {
				t.Fatal("missing scheduled writes")
			}
			if during == 0 {
				t.Error("supported answer did not overlap writes")
			} else {
				overlapped++
			}
		}
		if err != nil {
			t.Logf("topology_failure synthetic_response=%s", reply.body)
			t.Fatal(c.Name, err)
		}
		if c.Refusal != "" {
			controls++
		} else {
			answered++
		}
	}
	// Recovery/replay is deliberately quiescent: direct query replay remains
	// generation-bound. Waiting here never gates the loaded questions above.
	for _, root := range []string{"exhibitions", "expeditions", "manuscripts"} {
		after := []collectionapi.After{}
		for _, m := range lastWrites {
			if m.col == root {
				after = append(after, collectionapi.After{RecordID: m.id, OperationID: m.op})
			}
		}
		h.ready("primary", root, after)
		for _, c := range f.Cases {
			if c.Collection != root || c.Mode != "count" {
				continue
			}
			chosen = c
			b := h.metadata("primary", "POST", "questions", map[string]any{"question": c.Question}, 200)
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil {
				t.Fatal("invalid recovery response")
			}
			if err := gradeHoldout(holdoutFixture{Records: f.Records}, c.holdoutCase, out); err != nil {
				t.Fatal(err)
			}
			assertQuestionReplay(t, h, out)
			answered++
		}
	}
	if admitted.Load() != 36 || overlapped != 9 || answered != 12 || live && controls != 3 {
		t.Fatal("incomplete gate", admitted.Load(), overlapped, answered, controls)
	}
	t.Logf("topology_summary live=%t supported_exact=%d controls_correct=%d overlapped=%d writes=%d calls=%d preparation=%+v", live, answered, controls, overlapped, admitted.Load(), calls.Load(), h.api.QuestionPreparationStats())
	if usage != nil {
		usage.mu.Lock()
		t.Logf("topology_usage calls=%d input=%d output=%d", usage.calls, usage.input, usage.output)
		usage.mu.Unlock()
	}
}
