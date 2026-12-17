package collectionapi

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type relationshipValidationFake struct {
	calls  int
	tenant string
	err    error
}

func (f *relationshipValidationFake) ValidateRelationship(_ context.Context, c jsonprofile.Collection, _ RelationshipValidationRequest) (RelationshipValidation, error) {
	f.calls++
	f.tenant = c.TenantID
	return RelationshipValidation{}, f.err
}

func TestRelationshipValidationHTTP(t *testing.T) {
	p := &fakePorts{}
	v := &relationshipValidationFake{}
	s, _ := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "authenticated", nil }, Options{RelationshipValidation: v})
	body := `{"definition":{"left":{"collection":"a","generation":1},"right":{"collection":"b","generation":2},"pairs":[{"left":"x","right":"y","type":"string"}]}}`
	path := "/v2/collections/a/relationships/validate"
	if w := request(s, "POST", path, body, nil); w.Code != 200 || v.calls != 1 || v.tenant != "authenticated" {
		t.Fatal(w.Code, w.Body.String(), v)
	}
	for _, bad := range []string{strings.Replace(body, `"definition":`, `"tenant":"forged","definition":`, 1), strings.Replace(body, `"type":"string"`, `"type":"string","sql":"anything"`, 1), strings.Replace(body, `"generation":1`, `"Generation":1`, 1), strings.Replace(body, `"collection":"a"`, `"collection":"wrong"`, 1), strings.Replace(body, `"generation":1`, `"generation":0`, 1)} {
		before := v.calls
		if w := request(s, "POST", path, bad, nil); w.Code != 400 || v.calls != before {
			t.Fatal(w.Code, w.Body.String(), v)
		}
	}
	v.err = ErrNotReady
	if w := request(s, "POST", path, body, nil); w.Code != 409 {
		t.Fatal(w.Code)
	}
	s.options.RelationshipValidation = nil
	if w := request(s, "POST", path, body, nil); w.Code != 422 {
		t.Fatal(w.Code)
	}
}
