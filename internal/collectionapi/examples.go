package collectionapi

import (
	"context"
	"net/http"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type ExampleRequest struct {
	Generation int64  `json:"generation"`
	Audience   string `json:"audience"` // caller or model; neither grants permission
}
type ExampleResult struct {
	Generation int64                      `json:"generation"`
	Source     string                     `json:"source"`
	FieldID    string                     `json:"field_id"`
	Examples   *jsonprofile.ValueExamples `json:"examples"`
	Domain     *jsonprofile.ValueDomain   `json:"value_domain,omitempty"`
}
type Examples interface {
	Examples(context.Context, jsonprofile.Collection, string, int64) (ExampleResult, error)
}

// ExampleAuthorizer is host-owned access policy, NOT a model/caller declaration.
// It must explicitly permit this authenticated principal, tenant, collection,
// field and audience. Nil/error denies. Treat values as potentially sensitive
// untrusted data. A caller grant does not imply permission to send to a model.
type ExampleAuthorizer func(*http.Request, jsonprofile.Collection, string, string) error

type Options struct {
	// ObserveQueryFailure is process-local operational telemetry; errors remain sanitized on the wire.
	ObserveQueryFailure func(error)

	Questions              QuestionPolicy
	Collections            schemacatalog.CollectionReader
	CollectionTags         schemacatalog.CollectionTagStore
	Navigation             schemacatalog.NavigationReader
	Planner                ModelProvider
	IntentPlanner          ModelProvider
	UsePlanHandles         bool
	Automatic              AutomaticExecutor
	Examples               Examples
	AuthorizeExamples      ExampleAuthorizer
	Relationships          schemacatalog.RelationshipReader
	RelationshipValidation RelationshipValidator
	Meaning                Meaning
	AuthorizeMeaning       MeaningAuthorizer
	ClarificationMemory    schemacatalog.ClarificationMemory
	WorkloadEvidence       schemacatalog.WorkloadEvidenceStore
}

func (s *Server) examples(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in ExampleRequest
	if !decode(w, r, &in) {
		return
	}
	id := r.PathValue("field")
	if in.Generation < 1 || (in.Audience != "caller" && in.Audience != "model") || len(id) == 0 || len(id) > 128 || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
		fail(w, ErrInvalid)
		return
	}
	if s.options.Examples == nil || s.options.AuthorizeExamples == nil || s.options.AuthorizeExamples(r, c, id, in.Audience) != nil {
		send(w, http.StatusForbidden, map[string]string{"error": "examples_forbidden"})
		return
	}
	out, err := s.options.Examples.Examples(r.Context(), c, id, in.Generation)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 200, out)
}
