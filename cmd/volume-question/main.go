// volume-question runs the frozen volume-world questions through the public
// collection API. It deliberately supplies neither collection scope nor output
// limits: autonomous metadata navigation and deployment defaults are part of
// the qualification surface.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/volumeworld"
)

type trial struct {
	QuestionID        string                             `json:"question_id"`
	Split             string                             `json:"split"`
	Paraphrase        int                                `json:"paraphrase"`
	Question          string                             `json:"question"`
	ExpectedOutcome   string                             `json:"expected_outcome"`
	HTTPStatus        int                                `json:"http_status"`
	Status            string                             `json:"status,omitempty"`
	Reason            string                             `json:"reason,omitempty"`
	ElapsedMS         int64                              `json:"elapsed_ms"`
	Attempts          int                                `json:"attempts,omitempty"`
	ContextBytes      int                                `json:"context_bytes,omitempty"`
	Count             *int64                             `json:"count,omitempty"`
	Records           int                                `json:"records,omitempty"`
	PageRecords       int                                `json:"page_records,omitempty"`
	Selected          []string                           `json:"selected_collections,omitempty"`
	RelationshipIDs   []string                           `json:"relationship_ids,omitempty"`
	ExecutedQueries   []collectionapi.Query              `json:"executed_queries,omitempty"`
	Combination       *collectionapi.QuestionCombination `json:"combination,omitempty"`
	Oracle            any                                `json:"oracle,omitempty"`
	ReplayPassed      bool                               `json:"replay_passed"`
	Passed            bool                               `json:"passed"`
	Error             string                             `json:"error,omitempty"`
	FollowUpAvailable bool                               `json:"follow_up_available,omitempty"`
}

type report struct {
	Protocol      string    `json:"protocol"`
	Generator     string    `json:"generator"`
	DatasetDigest string    `json:"dataset_digest"`
	Endpoint      string    `json:"endpoint"`
	StartedAt     time.Time `json:"started_at"`
	ElapsedMS     int64     `json:"elapsed_ms"`
	Questions     int       `json:"questions"`
	Trials        int       `json:"trials"`
	PassedTrials  int       `json:"passed_trials"`
	Passed        bool      `json:"passed"`
	Results       []trial   `json:"results"`
}

type client struct {
	endpoint     string
	token        string
	http         *http.Client
	lastFollowUp *collectionapi.QuestionFollowUp
}

func main() {
	var dataset, endpoint, token, output string
	var timeout time.Duration
	flag.StringVar(&dataset, "dataset", ".local/volume-world/vg-5fda3341b2060b65", "retained volume-world root")
	flag.StringVar(&endpoint, "endpoint", "http://127.0.0.1:8091", "collection API base URL")
	flag.StringVar(&token, "token", os.Getenv("COLLECTION_API_TOKEN"), "collection API token (or COLLECTION_API_TOKEN)")
	flag.StringVar(&output, "output", "", "write the JSON report here instead of stdout")
	flag.DurationVar(&timeout, "request-timeout", 2*time.Minute, "per-request HTTP timeout")
	flag.Parse()
	if token == "" {
		fatal(errors.New("collection API token is required"))
	}
	manifest, err := volumeworld.LoadManifest(dataset)
	if err != nil {
		fatal(err)
	}
	ctx := context.Background()
	oracleChecks, err := volumeworld.VerifyOracle(ctx, dataset, manifest.Questions)
	if err != nil {
		fatal(fmt.Errorf("independent oracle: %w", err))
	}
	oracles := map[string]any{}
	for _, check := range oracleChecks {
		if !check.Passed {
			fatal(fmt.Errorf("independent oracle failed for %s: %s", check.QuestionID, check.Error))
		}
		oracles[check.QuestionID] = check.Actual
	}

	started := time.Now().UTC()
	c := client{endpoint: strings.TrimRight(endpoint, "/"), token: token, http: &http.Client{Timeout: timeout}}
	r := report{Protocol: "constructdb-volume-question-v1", Generator: manifest.Generator, DatasetDigest: manifest.ConfigDigest, Endpoint: c.endpoint, StartedAt: started, Questions: len(manifest.Questions)}
	// A follow-up belongs to the matching parent paraphrase. Reusing an unrelated
	// parent would turn the test into chat-history guessing instead of the public
	// structured follow-up contract.
	parents := map[int]*collectionapi.QuestionFollowUp{}
	for _, question := range manifest.Questions {
		for i, text := range question.Paraphrases {
			var prior *collectionapi.QuestionFollowUp
			if question.ID == "notepad-users-followup" {
				prior = parents[i]
			}
			one := c.run(ctx, question, i, text, prior, oracles[question.ID])
			r.Results = append(r.Results, one)
			if question.ID == "notepad-862-devices" && one.Passed {
				// Fetching the response again would spend another model call and could
				// choose a different plan. run retains this only in process.
				parents[i] = c.lastFollowUp
			}
		}
	}
	for _, one := range r.Results {
		if one.Passed {
			r.PassedTrials++
		}
	}
	r.Trials, r.Passed = len(r.Results), r.PassedTrials == len(r.Results)
	r.ElapsedMS = time.Since(started).Milliseconds()
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		fatal(err)
	}
	data = append(data, '\n')
	if output == "" {
		_, err = os.Stdout.Write(data)
	} else {
		err = os.WriteFile(output, data, 0o600)
	}
	if err != nil {
		fatal(err)
	}
	if !r.Passed {
		os.Exit(1)
	}
}

func (c *client) run(ctx context.Context, question volumeworld.Question, index int, text string, follow *collectionapi.QuestionFollowUp, oracle any) trial {
	c.lastFollowUp = nil
	started := time.Now()
	one := trial{QuestionID: question.ID, Split: question.Split, Paraphrase: index, Question: text, ExpectedOutcome: question.Outcome, Oracle: oracle}
	if question.ID == "notepad-users-followup" && follow == nil {
		one.Error = "matching parent follow-up unavailable"
		return one
	}
	body := map[string]any{"question": text}
	if follow != nil {
		body["follow_up"] = follow
	}
	var answer collectionapi.QuestionResult
	status, err := c.post(ctx, "/v2/questions", body, &answer)
	one.ElapsedMS, one.HTTPStatus = time.Since(started).Milliseconds(), status
	if err != nil {
		one.Error = err.Error()
		return one
	}
	one.Status, one.Reason = answer.Status, answer.Reason
	c.lastFollowUp = answer.FollowUp
	one.Attempts, one.ContextBytes = answer.Attempts, answer.ContextBytes
	one.ExecutedQueries = answer.ExecutedQueries
	one.Combination = answer.Combination
	one.FollowUpAvailable = answer.FollowUp != nil
	if answer.Result != nil {
		count := answer.Result.Count
		one.Count, one.Records = &count, len(answer.Result.Records)
	}
	if answer.Page != nil {
		one.PageRecords = len(answer.Page.Records)
	}
	if len(answer.ExecutedQueries) > 0 {
		one.Selected, one.RelationshipIDs = queryShapes(answer.ExecutedQueries)
	}
	if question.Outcome == "exact_or_unsupported" {
		if answer.Status == "abstained" && answer.Reason != "" && answer.Result == nil && answer.Page == nil && len(answer.ExecutedQueries) == 0 {
			one.Passed = true
			return one
		}
		one.Error = "operator answer is not independently oracle-gradable; expected an explicit abstention"
		return one
	}
	if answer.Status != "answered" || len(answer.ExecutedQueries) == 0 {
		one.Error = "supported question returned no executed query"
		return one
	}
	if len(answer.ExecutedQueries) != 1 && question.ID != "high-severity-alerts" {
		one.Error = "only the frozen cross-source aggregate may return multiple executed queries"
		return one
	}
	if err := expectedScope(question.ExpectedCollections, one.Selected); err != nil {
		one.Error = err.Error()
		return one
	}

	expected, hasScalar := int64Oracle(oracle)
	if hasScalar {
		if len(answer.ExecutedQueries) > 1 {
			if answer.Combination == nil || answer.Combination.Operator != "sum_counts" || answer.Combination.QueryCount != len(answer.ExecutedQueries) {
				one.Error = "cross-source aggregate omitted or misreported its combination contract"
				return one
			}
			var combined int64
			for _, query := range answer.ExecutedQueries {
				if query.Plan.Mode != "count" || len(query.Plan.GroupBy) != 0 || query.Plan.SumField != "" {
					one.Error = "cross-source aggregate emitted a non-count branch"
					return one
				}
				replayed, err := c.replay(ctx, query)
				if err != nil {
					one.Error = "aggregate branch replay: " + err.Error()
					return one
				}
				if !replayed.Complete {
					one.Error = "aggregate branch replay incomplete"
					return one
				}
				combined += replayed.Count
			}
			one.Count = &combined
			if answer.Result == nil || answer.Result.Count != combined || combined != expected {
				one.Error = fmt.Sprintf("cross-source oracle mismatch: combined %d want %d", combined, expected)
				return one
			}
			one.ReplayPassed, one.Passed = true, true
			return one
		}
		if question.ID == "notepad-users-followup" {
			replayed, err := c.replay(ctx, answer.ExecutedQueries[0])
			if err != nil {
				one.Error = "original query replay: " + err.Error()
				return one
			}
			if !answerMatchesReplay(answer, replayed) {
				one.Error = "no-model replay differs from original follow-up data"
				return one
			}
			count, err := c.countReplay(ctx, answer.ExecutedQueries[0])
			if err != nil {
				one.Error = "count projection replay: " + err.Error()
				return one
			}
			one.Count = &count
			if count != expected {
				one.Error = fmt.Sprintf("oracle mismatch: got %d want %d", count, expected)
				return one
			}
			one.ReplayPassed, one.Passed = true, true
			return one
		}
		if answer.Result == nil || answer.Result.Count != expected {
			got := int64(0)
			if answer.Result != nil {
				got = answer.Result.Count
			}
			one.Error = fmt.Sprintf("oracle mismatch: got %d want %d", got, expected)
			return one
		}
	}
	if question.ExpectedText != "" && !answerContains(answer, question.ExpectedText) {
		one.Error = "expected oracle value absent from returned data"
		return one
	}
	replayed, err := c.replay(ctx, answer.ExecutedQueries[0])
	if err != nil {
		one.Error = "replay: " + err.Error()
		return one
	}
	if !answerMatchesReplay(answer, replayed) {
		one.Error = "no-model replay differs from original result"
		return one
	}
	one.ReplayPassed, one.Passed = true, true
	return one
}

func (c *client) post(ctx context.Context, path string, in, out any) (int, error) {
	wire, err := json.Marshal(in)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, bytes.NewReader(wire))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.Unmarshal(body, out); err != nil {
		return resp.StatusCode, fmt.Errorf("decode HTTP %d: %w", resp.StatusCode, err)
	}
	return resp.StatusCode, nil
}

func (c *client) replay(ctx context.Context, q collectionapi.Query) (collectionapi.Result, error) {
	var out collectionapi.Result
	_, err := c.post(ctx, "/v2/collections/"+q.Plan.Collection+"/queries/execute", q, &out)
	return out, err
}

func (c *client) countReplay(ctx context.Context, q collectionapi.Query) (int64, error) {
	q.Plan.Mode, q.Plan.SumField, q.Plan.GroupBy = "count", "", nil
	q.Limits = queryspec.Limits{Rows: 1, Bytes: 1 << 20}
	out, err := c.replay(ctx, q)
	if err != nil {
		return 0, err
	}
	if !out.Complete {
		return 0, errors.New("count replay incomplete")
	}
	return out.Count, nil
}

func queryShape(q collectionapi.Query) ([]string, []string) {
	collections := make([]string, 0, len(q.Collections)+1)
	seen := map[string]bool{}
	for _, c := range q.Collections {
		if !seen[c.Collection] {
			seen[c.Collection] = true
			collections = append(collections, c.Collection)
		}
	}
	if len(collections) == 0 && q.Plan.Collection != "" {
		collections = append(collections, q.Plan.Collection)
	}
	sort.Strings(collections)
	relations := make([]string, 0, len(q.Relationships))
	for _, r := range q.Relationships {
		relations = append(relations, r.ID)
	}
	sort.Strings(relations)
	return collections, relations
}

func queryShapes(queries []collectionapi.Query) ([]string, []string) {
	collections, relations := map[string]bool{}, map[string]bool{}
	for _, query := range queries {
		cs, rs := queryShape(query)
		for _, value := range cs {
			collections[value] = true
		}
		for _, value := range rs {
			relations[value] = true
		}
	}
	cs, rs := make([]string, 0, len(collections)), make([]string, 0, len(relations))
	for value := range collections {
		cs = append(cs, value)
	}
	for value := range relations {
		rs = append(rs, value)
	}
	sort.Strings(cs)
	sort.Strings(rs)
	return cs, rs
}

func expectedScope(allowed, selected []string) error {
	set := map[string]bool{}
	for _, name := range allowed {
		set[name] = true
	}
	for _, name := range selected {
		if !set[name] {
			return fmt.Errorf("selected unexpected collection %q", name)
		}
	}
	if len(selected) == 0 {
		return errors.New("executed query selected no collection")
	}
	return nil
}

func int64Oracle(value any) (int64, bool) {
	switch value := value.(type) {
	case int64:
		return value, true
	case int:
		return int64(value), true
	case float64:
		return int64(value), value == float64(int64(value))
	default:
		return 0, false
	}
}

func answerContains(answer collectionapi.QuestionResult, expected string) bool {
	if answer.Result != nil {
		for _, r := range answer.Result.Records {
			if r.ID == expected || strings.Contains(r.Raw, expected) {
				return true
			}
		}
	}
	if answer.Page != nil {
		for _, r := range answer.Page.Records {
			if r.ID == expected || strings.Contains(r.Raw, expected) {
				return true
			}
		}
	}
	return false
}

func sameResult(left, right collectionapi.Result) bool {
	left.ExecutedQueries, right.ExecutedQueries = nil, nil
	left.Snapshot, right.Snapshot = nil, nil
	return reflect.DeepEqual(left, right)
}

func answerMatchesReplay(answer collectionapi.QuestionResult, replay collectionapi.Result) bool {
	if answer.Result != nil {
		return sameResult(*answer.Result, replay)
	}
	if answer.Page != nil {
		// A current-data direct replay does not recreate the page's cursor or
		// retention token. It must recreate the exact returned records and pinned
		// collection/relationship bindings; the separate count projection proves
		// the full follow-up selection rather than only this first page.
		return reflect.DeepEqual(answer.Page.Records, replay.Records) &&
			reflect.DeepEqual(answer.Page.Collections, replay.Collections) &&
			reflect.DeepEqual(answer.Page.Relationships, replay.Relationships)
	}
	return false
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
