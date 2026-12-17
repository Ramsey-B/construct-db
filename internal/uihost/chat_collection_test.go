package uihost

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestChatCollectionResolution(t *testing.T) {
	for _, tc := range []struct {
		name, exact, matches, want string
		choices, calls             int
	}{
		{"empty uses discovery", "", "", "", 0, 0},
		{"exact", `{"collections":[{"collection":"devices"}]}`, "", "devices", 0, 1},
		{"unique", `{"collections":[]}`, `{"collections":[{"collection":"intune_devices"}]}`, "intune_devices", 0, 2},
		{"ambiguous", `{"collections":[]}`, `{"collections":[{"collection":"intune_devices"},{"collection":"entra_devices"}]}`, "", 2, 2},
		{"truncated is not unique", `{"collections":[]}`, `{"collections":[{"collection":"intune_devices"}],"next_collection":"intune_devices"}`, "", 1, 2},
		{"missing", `{"collections":[]}`, `{"collections":[]}`, "", 0, 2},
		{"unavailable", "invalid", "", "", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, token := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
			calls := 0
			s.chatHTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Path != "/v2/collections/search" || r.Header.Get("Authorization") != "Bearer "+token {
					t.Fatal("wrong route or identity")
				}
				var body map[string]any
				json.NewDecoder(r.Body).Decode(&body)
				out := tc.exact
				if calls == 2 {
					if body["text"] != "devices" || body["limit"] != float64(8) {
						t.Fatalf("unbounded/wrong search: %v", body)
					}
					out = tc.matches
				} else if body["exact_collection"] != "devices" {
					t.Fatal("must validate exact identity first")
				}
				w := httptest.NewRecorder()
				w.WriteString(out)
				return w.Result(), nil
			})
			name := "devices"
			if tc.calls == 0 {
				name = ""
			}
			resolved, choices, message := s.resolveChatCollection(context.Background(), "Bearer "+token, name, "Table of noncompliant devices")
			if resolved != tc.want || len(choices) != tc.choices || calls != tc.calls {
				t.Fatalf("got %q %v calls=%d", resolved, choices, calls)
			}
			if resolved == "" && calls > 0 && message == "" {
				t.Fatal("missing useful clarification")
			}
			for _, c := range choices {
				if !strings.HasPrefix(c.Question, "Table of noncompliant devices\nUse collection ") {
					t.Fatal("lost filters or table intent")
				}
			}
		})
	}
}

func TestAmbiguousChatScopeNeverExecutesQuestion(t *testing.T) {
	s, token := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
	s.chatHTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/v2/collections/search" {
			t.Fatal("unverified collection reached query execution")
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		w := httptest.NewRecorder()
		if body["exact_collection"] != nil {
			w.WriteString(`{"collections":[]}`)
		} else {
			w.WriteString(`{"collections":[{"collection":"intune_devices"},{"collection":"entra_devices"}]}`)
		}
		return w.Result(), nil
	})
	for _, action := range []string{"ask_constructdb", "render_widget"} {
		stream := newEventStream(httptest.NewRecorder(), "resolve")
		text, _, _ := s.executeChatAction(context.Background(), stream, Identity{}, "test", "Bearer "+token, chatAction{Status: "ok", Action: action, Collection: "devices"}, chatContext{}, "Table of devices")
		if !strings.Contains(text, "Which collection") {
			t.Fatal(text)
		}
		found := false
		for _, e := range stream.events {
			if e.Kind == "confirmation" {
				found = true
			}
		}
		if !found {
			t.Fatal("missing collection choices")
		}
	}
}
