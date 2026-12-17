package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeCrossDomainFollowUp(t *testing.T)     { runCrossDomainFollowUp(t, false) }
func TestLakeCrossDomainFollowUpLive(t *testing.T) { runCrossDomainFollowUp(t, true) }

func runCrossDomainFollowUp(t *testing.T, live bool) {
	runCrossDomainFollowUpMode(t, live, false)
}

func runCrossDomainFollowUpMode(t *testing.T, live, loaded bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("isolated opt-in qualification")
	}
	var provider collectionapi.ModelProvider
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		provider = p
	}
	for _, d := range []struct{ root, people, teams, members, ref, amount, group string }{
		{"intune_devices", "okta_users", "entra_groups", "owners", "userId", "purchaseCost", "region"},
		{"shipments", "carriers", "depots", "assignments", "carrierId", "insuredValue", "destinationZone"},
		{"samples", "researchers", "laboratories", "contributors", "researcherId", "massNanograms", "studySite"},
	} {
		t.Run(d.root, func(t *testing.T) {
			warehouse, db, _, a, _ := queueFixture(t)
			var plan queryspec.Plan
			calls := 0
			loadPlanner := &followupLoadPlanner{provider: provider}
			planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				if loaded && loadPlanner.enabled.Load() {
					return loadPlanner.ProposeStructured(ctx, instructions, body, schema)
				}
				calls++
				if live {
					return provider.ProposeStructured(ctx, instructions, body, schema)
				}
				return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
			})
			h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
			if loaded {
				h.ingestEvidence = newIngestEvidence(d.root, d.people, d.teams)
			}
			h.open()
			defer h.close()
			f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
			path := func(key string) string { return fmt.Sprintf("$[%q]", key) }
			memberPath := path(d.members) + "[]" + fmt.Sprintf("[%q]", d.ref)
			activePath := path(d.members) + `[]["active"]`
			raw := func(group, amount, members string) string {
				return fmt.Sprintf(" {\"%s\":%q,\"%s\":%s,\"%s\":%s} ", d.group, group, d.amount, amount, d.members, members)
			}
			member := func(id string, active bool) string { return fmt.Sprintf(`{"%s":%q,"active":%t}`, d.ref, id, active) }
			members := "[" + member("u1", true) + "," + member("u1", true) + "]"
			docs := map[string]string{
				"a1": raw("west", "9007199254740993", members), "a2": raw("west", "7", members),
				"a3": raw("east", "11", members),
				"a4": raw("west", "100", "["+member("u1", false)+","+member("absent", true)+"]"),
				"a5": raw("west", "200", "["+member("u2", true)+"]"),
			}
			people := map[string]string{"p1": ` {"id":"u1","unit":"t1","enabled":true} `, "p2": `{"id":"u1","unit":"t1","enabled":true}`, "p3": `{"id":"u2","unit":"t2","enabled":true}`}
			f.seed(d.root, docs)
			f.seed(d.people, people)
			f.seed(d.teams, map[string]string{"t1": `{"id":"t1","enabled":true}`, "t2": `{"id":"t2","enabled":false}`})
			f.relation("members", d.root, d.people, memberPath, `$["id"]`, schemacatalog.ElementTupleV1)
			f.relation("units", d.people, d.teams, `$["unit"]`, `$["id"]`, "")
			q := f.query(d.root, []string{d.root, d.people, d.teams}, []string{"members", "units"})
			q.Plan.Mode, q.Plan.GroupBy = "count", []string{f.fields[d.root][path(d.group)]}
			q.Plan.Predicates = []queryspec.Predicate{f.pred(d.root, activePath, "eq", "true"), f.pred(d.people, `$["enabled"]`, "eq", "true"), f.pred(d.teams, `$["enabled"]`, "eq", "true")}
			plan = q.Plan
			scope := []collectionapi.QuestionScope{{Collection: d.root}, {Collection: d.people}, {Collection: d.teams}}
			ask := func(name, question string, prior *collectionapi.QuestionFollowUp, rows int) collectionapi.QuestionResult {
				t.Helper()
				before, start := calls, time.Now()
				b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: question, Scope: scope, FollowUp: prior, RetainSnapshot: prior == nil, Limits: queryspec.Limits{Rows: rows, Bytes: 1 << 20}}, 200)
				var out collectionapi.QuestionResult
				if json.Unmarshal(b, &out) != nil {
					t.Fatal("invalid response")
				}
				t.Logf("case=%s live=%t status=%s reason=%s calls=%d elapsed_ms=%d", name, live, out.Status, out.Reason, calls-before, time.Since(start).Milliseconds())
				if out.Status != "answered" || len(out.ExecutedQueries) != 1 || out.FollowUp == nil {
					t.Fatalf("%s: status=%s reason=%s clarification=%s", name, out.Status, out.Reason, out.Clarification)
				}
				return out
			}
			initial := ask("initial-group", fmt.Sprintf("Count distinct %s by %s. Include only records with an active %s element that connects to an enabled %s record whose %s is also enabled. Count each %s once even with duplicate matching elements or related records.", d.root, d.group, d.members, d.people, d.teams, d.root), nil, 100)
			if initial.Result == nil || !initial.Result.Complete || initial.Result.Count != 3 || initial.Result.Snapshot == nil {
				t.Fatal("initial aggregate oracle", initial.Result)
			}
			var groups []struct {
				Keys  []collectionapi.QuestionGroupKey `json:"keys"`
				Count int64                            `json:"count"`
			}
			if json.Unmarshal(initial.Result.Groups, &groups) != nil || len(groups) != 2 {
				t.Fatal("group oracle")
			}
			selected := *initial.FollowUp
			for _, g := range groups {
				if len(g.Keys) != 1 {
					t.Fatal("group arity")
				}
				switch string(g.Keys[0].Value) {
				case `"west"`:
					if g.Count != 2 {
						t.Fatal("west count")
					}
					selected.GroupKeys = g.Keys
				case `"east"`:
					if g.Count != 1 {
						t.Fatal("east count")
					}
				default:
					t.Fatal("unexpected group")
				}
			}
			if len(selected.GroupKeys) != 1 {
				t.Fatal("west group missing")
			}
			ref := *selected.Snapshot
			replay := func(out collectionapi.QuestionResult) {
				t.Helper()
				if out.Result == nil {
					t.Fatal("missing whole answer")
				}
				if out.FollowUp.DataPolicy == "current" {
					assertQuestionReplay(t, h, out)
					return
				}
				if out.FollowUp.Snapshot == nil || *out.FollowUp.Snapshot != ref || !reflect.DeepEqual(out.Result.Collections, initial.Result.Collections) {
					t.Fatal("historical vector/expiry changed")
				}
				b := h.expect("primary", ref.Collection, "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": out.ExecutedQueries[0]}, "", 200)
				var result collectionapi.Result
				if json.Unmarshal(b, &result) != nil {
					t.Fatal("invalid replay")
				}
				result.ExecutedQueries = nil
				if !reflect.DeepEqual(result, *out.Result) {
					t.Fatal("replay changed answer")
				}
			}
			replay(initial)
			before := calls
			b := h.metadata("primary", "POST", "questions", map[string]any{"question": "Return those.", "follow_up": initial.FollowUp}, 200)
			var ambiguous collectionapi.QuestionResult
			if json.Unmarshal(b, &ambiguous) != nil || ambiguous.Reason != "ambiguous_request" || calls != before {
				t.Fatal("implicit group selection")
			}
			var after []collectionapi.After
			var deletedRoot acceptanceMutation
			for _, m := range []acceptanceMutation{h.write("primary", d.root, "a1", raw("east", "1", members), false), h.write("primary", d.root, "a2", "", true), h.write("primary", d.root, "a6", raw("west", "23", members), false)} {
				after = append(after, collectionapi.After{RecordID: m.id, OperationID: m.op})
				if m.id == "a2" {
					deletedRoot = m
				}
			}
			h.ready("primary", d.root, after)
			deleted := h.write("primary", d.people, "p2", "", true)
			h.ready("primary", d.people, []collectionapi.After{{RecordID: deleted.id, OperationID: deleted.op}})
			h.close()
			h.open()
			base := q.Plan
			base.GroupBy = nil
			base.Predicates = append(append([]queryspec.Predicate{}, q.Plan.Predicates...), f.pred(d.root, path(d.group), "eq", `"west"`))
			if loaded {
				runFollowupLoad(t, h, loadPlanner, followupLoadFixture{
					root: d.root, people: d.people, teams: d.teams, group: d.group,
					amount: d.amount, members: d.members, selected: selected, base: base,
					sumField: f.fields[d.root][path(d.amount)], original: docs, originalPeople: people,
					currentA1: raw("east", "1", members), currentA6: raw("west", "23", members),
					deletions: map[string]acceptanceMutation{d.root: deletedRoot, d.people: deleted},
					mutate: func(epoch int) string {
						group := "west"
						if epoch%2 == 1 {
							group = "east"
						}
						return raw(group, fmt.Sprint(23+epoch), members)
					},
				})
				return
			}
			plan = base
			plan.Mode = "records"
			paged := ask("historical-records", "Return the original records in the selected group.", &selected, 1)
			if paged.Page == nil || !paged.Page.HasMore || !paged.Page.PageComplete || !reflect.DeepEqual(paged.Page.Records, []collectionapi.QueryRecord{{ID: "a1", Raw: docs["a1"]}}) || paged.Page.Snapshot == nil || *paged.Page.Snapshot != ref {
				t.Fatal("historical first-page oracle")
			}
			before = calls
			b = h.expect("primary", ref.Collection, "POST", "/queries/pages/continue", map[string]string{"cursor": paged.Page.NextCursor}, "", 200)
			var tail collectionapi.RecordPage
			if json.Unmarshal(b, &tail) != nil || tail.HasMore || !tail.PageComplete || !reflect.DeepEqual(tail.Records, []collectionapi.QueryRecord{{ID: "a2", Raw: docs["a2"]}}) || !tail.ExpiresAt.Equal(ref.ExpiresAt) || calls != before {
				t.Fatal("historical page tail oracle")
			}
			plan = base
			plan.Mode = "count"
			count := ask("whole-group-count", "How many records are in that entire selection, not just the displayed page?", paged.FollowUp, 100)
			if count.Result == nil || count.Result.Count != 2 || !count.Result.Complete {
				t.Fatal("count oracle")
			}
			replay(count)
			plan = base
			plan.Mode = "sum"
			plan.SumField = f.fields[d.root][path(d.amount)]
			total := ask("historical-sum", fmt.Sprintf("What is the exact sum of %s across that selected group, counting each %s once?", d.amount, d.root), &selected, 100)
			if total.Result == nil || total.Result.Count != 2 || total.Result.Sum == nil || *total.Result.Sum != "9007199254741000" || !total.Result.Complete {
				t.Fatal("sum oracle")
			}
			replay(total)
			plan = base
			plan.Mode = "records"
			plan.Collection = d.people
			plan.Output = d.people
			related := ask("historical-related", fmt.Sprintf("Return the original %s records connected through the matching active %s elements of that selected group.", d.people, d.members), &selected, 100)
			if related.Result == nil || !related.Result.Complete || related.Result.Count != 2 || !reflect.DeepEqual(related.Result.Records, []collectionapi.QueryRecord{{ID: "p1", Raw: people["p1"]}, {ID: "p2", Raw: people["p2"]}}) {
				t.Fatal("related original-byte oracle")
			}
			replay(related)
			current := selected
			current.DataPolicy = "current"
			current.Snapshot = nil
			plan = base
			plan.Mode = "count"
			now := ask("current-count", "Using current data, how many records now match that selected group?", &current, 100)
			if now.Result == nil || !now.Result.Complete || now.Result.Count != 1 {
				t.Fatal("current count oracle")
			}
			replay(now)
			h.expect("primary", ref.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": ref.Token}, "", 204)
			t.Logf("domain=%s live=%t exact=6/6 model_calls=%d; original bytes, same-member decoys, group keys, >2^53 sum, restart, current contrast and replay pass", d.root, live, calls)
		})
	}
}
