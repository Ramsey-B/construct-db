package collectionapi

import (
	"context"
	"strings"
	"testing"
)

func TestQuestionRequestsAntiJoinIsNarrow(t *testing.T) {
	for _, question := range []string{
		"Return identities that do not own any endpoint.",
		"Return customers that have no order.",
		"Return studies not connected to any assay.",
	} {
		if !questionRequestsAntiJoin(question) {
			t.Fatal("anti-join not recognized", question)
		}
	}
	for _, question := range []string{
		"Return endpoints where status is not active.",
		"Return records where owner is missing.",
		"Return devices without a serial number.",
		"Return users that do not have status active.",
	} {
		if questionRequestsAntiJoin(question) {
			t.Fatal("ordinary field negation treated as anti-join", question)
		}
	}
}

func TestQuestionAntiJoinRefusesBeforeModel(t *testing.T) {
	ports, _ := questionFixture(t)
	calls := 0
	server := questionServer(t, ports, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		return nil, nil
	}))
	w := request(server, "POST", "/v2/questions", `{"question":"Return things that have no owner.","scope":[{"collection":"things"}],"limits":{"rows":100,"bytes":100000}}`, nil)
	if w.Code != 200 || calls != 0 || ports.executions != 0 || !strings.Contains(w.Body.String(), `"reason":"unsupported_request"`) {
		t.Fatal(w.Code, calls, ports.executions, w.Body.String())
	}
}

func TestUnsupportedAggregateRefusesBeforeModel(t *testing.T) {
	ports, _ := questionFixture(t)
	calls := 0
	server := questionServer(t, ports, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		return nil, nil
	}))
	w := request(server, "POST", "/v2/questions", `{"question":"What is the average amount?","scope":[{"collection":"things"}],"limits":{"rows":100,"bytes":100000}}`, nil)
	if w.Code != 200 || calls != 0 || ports.executions != 0 || !strings.Contains(w.Body.String(), `"reason":"unsupported_request"`) {
		t.Fatal(w.Code, calls, ports.executions, w.Body.String())
	}
}
