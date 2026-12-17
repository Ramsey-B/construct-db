package main

import "testing"

func TestFieldHandleInQuestionContext(t *testing.T) {
	raw := `{"collections":[{"collection":"endpoints","fields":[{"field_id":"platform-digest","path":"$[\"platform\"]"}]}],"plan_handles":{"fields":[{"handle":"@f_nonce_0","id":"platform-digest"}]}}`
	if handle, ok := fieldHandleIn(raw, "platform"); !ok || handle != "@f_nonce_0" {
		t.Fatalf("field handle not resolved: %q %v", handle, ok)
	}
}
