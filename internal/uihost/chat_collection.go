package uihost

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
)

type chatCollectionChoice struct {
	Collection string `json:"collection"`
	Label      string `json:"label"`
	Question   string `json:"question"`
}

// Model-authored names are hints until confirmed by the caller's catalog.
// Never select the first of several providers or treat a bounded page as exhaustive.
func (s *Server) resolveChatCollection(ctx context.Context, authorization, name, question string) (string, []chatCollectionChoice, string) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", nil, ""
	}
	type page struct {
		Collections []struct {
			Collection string `json:"collection"`
		} `json:"collections"`
		Next string `json:"next_collection"`
	}
	lookup := func(input map[string]any) (page, bool) {
		body, _ := json.Marshal(input)
		raw, status, err := s.callV2(ctx, authorization, http.MethodPost, "/v2/collections/search", body)
		var result page
		ok := err == nil && status == http.StatusOK && json.Unmarshal(raw, &result) == nil
		return result, ok
	}
	exact, ok := lookup(map[string]any{"exact_collection": name, "limit": 1})
	if !ok {
		return "", nil, "I couldn't check the available collections. Please try again."
	}
	for _, item := range exact.Collections {
		if item.Collection == name {
			return name, nil, ""
		}
	}
	if len(name) > 256 {
		return "", nil, "I couldn't find that collection. Choose its name from the schema catalog."
	}
	matches, ok := lookup(map[string]any{"text": name, "limit": 8})
	if !ok {
		return "", nil, "I couldn't search the available collections. Please try again."
	}
	if len(matches.Collections) == 1 && matches.Next == "" {
		return matches.Collections[0].Collection, nil, ""
	}
	choices := make([]chatCollectionChoice, 0, len(matches.Collections))
	names := make([]string, 0, len(matches.Collections))
	for _, item := range matches.Collections {
		choices = append(choices, chatCollectionChoice{Collection: item.Collection, Label: item.Collection, Question: question + "\nUse collection " + item.Collection + "."})
		names = append(names, item.Collection)
	}
	if len(choices) == 0 {
		return "", nil, "I couldn't find a published collection named " + name + ". Please choose a collection from the schema catalog."
	}
	return "", choices, "Which collection should I use? These sources have separate records: " + strings.Join(names, ", ") + "."
}
