package collectionapi

import (
	"context"
	"net/http"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type RelationshipValidationRequest struct {
	Definition schemacatalog.RelationDefinition `json:"definition"`
	After      []After                          `json:"after,omitempty"`
	RightAfter []After                          `json:"right_after,omitempty"`
}
type RelationshipValidation struct {
	Cache             string                                  `json:"cache"`
	Definition        schemacatalog.RelationDefinition        `json:"definition"`
	LeftSource        string                                  `json:"left_source"`
	RightSource       string                                  `json:"right_source"`
	Bindings          []schemacatalog.RelationBinding         `json:"bindings"`
	Complete          bool                                    `json:"complete"`
	Evidence          schemacatalog.ExactRelationshipEvidence `json:"evidence"`
	Measurement       *schemacatalog.RelationshipMeasurement  `json:"measurement,omitempty"`
	InferenceFeatures *schemacatalog.InferredFeatures         `json:"inference_features,omitempty"`
	Assessment        schemacatalog.ReferenceAssessment       `json:"assessment"`
}
type RelationshipValidator interface {
	ValidateRelationship(context.Context, jsonprofile.Collection, RelationshipValidationRequest) (RelationshipValidation, error)
}

func (s *Server) validateRelationship(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in RelationshipValidationRequest
	if !decode(w, r, &in) {
		return
	}
	if in.Definition.Validate(c.TenantID) != nil || in.Definition.Left.Collection != c.CollectionID || len(in.After) > 64 || len(in.RightAfter) > 64 {
		fail(w, ErrInvalid)
		return
	}
	if s.options.RelationshipValidation == nil {
		fail(w, ErrUnsupported)
		return
	}
	out, err := s.options.RelationshipValidation.ValidateRelationship(r.Context(), c, in)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 200, out)
}
