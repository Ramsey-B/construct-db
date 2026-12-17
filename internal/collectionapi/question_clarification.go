package collectionapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const (
	clarificationSelectCollection = "select_collection"
	clarificationSelectRelation   = "select_relationship"
	maxClarificationChoices       = 5
)

type QuestionClarificationResolution struct {
	Kind       string `json:"kind"`
	ChoiceID   string `json:"choice_id"`
	Collection string `json:"collection,omitempty"`
	RelationID string `json:"relation_id,omitempty"`
	Revision   int64  `json:"revision,omitempty"`
}

type QuestionClarificationChoice struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Label      string `json:"label"`
	Collection string `json:"collection,omitempty"`
	RelationID string `json:"relation_id,omitempty"`
	Revision   int64  `json:"revision,omitempty"`
}

func clarificationChoiceID(question, kind, target string) string {
	raw, _ := json.Marshal([]string{"question-clarification-v1", question, kind, target})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16])
}

func clarificationQuestionDigest(question string) string {
	normalized := strings.ToLower(strings.Join(strings.Fields(question), " "))
	sum := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(sum[:])
}

func collectionClarificationChoices(question string, cards []schemacatalog.CollectionCard) []QuestionClarificationChoice {
	if len(cards) < 2 {
		return nil
	}
	if len(cards) > maxClarificationChoices {
		cards = cards[:maxClarificationChoices]
	}
	out := make([]QuestionClarificationChoice, 0, len(cards))
	seen := map[string]bool{}
	for _, card := range cards {
		if card.Collection == "" || card.Generation < 1 || seen[card.Collection] {
			continue
		}
		seen[card.Collection] = true
		out = append(out, QuestionClarificationChoice{
			ID:   clarificationChoiceID(question, clarificationSelectCollection, card.Collection),
			Kind: clarificationSelectCollection, Label: card.Collection, Collection: card.Collection,
		})
	}
	if len(out) < 2 {
		return nil
	}
	return out
}

func relationClarificationChoices(question string, context discoveryContext) []QuestionClarificationChoice {
	relations := append([]QuestionRelation(nil), context.PathRelations...)
	for _, inspection := range context.Inspections {
		relations = append(relations, inspection.Relations...)
	}
	seen := map[string]bool{}
	out := []QuestionClarificationChoice{}
	for _, relation := range relations {
		if relation.ID == "" || relation.Revision < 1 || seen[relation.ID] {
			continue
		}
		seen[relation.ID] = true
		target := fmt.Sprintf("%s:%d", relation.ID, relation.Revision)
		out = append(out, QuestionClarificationChoice{
			ID:         clarificationChoiceID(question, clarificationSelectRelation, target),
			Kind:       clarificationSelectRelation,
			Label:      relation.Definition.Left.Collection + " ↔ " + relation.Definition.Right.Collection,
			RelationID: relation.ID, Revision: relation.Revision,
		})
		if len(out) == maxClarificationChoices {
			break
		}
	}
	if len(out) < 2 {
		return nil
	}
	return out
}

func (s *Server) resolveQuestionClarification(ctx context.Context, tenant string, in *QuestionRequest) error {
	resolution := in.ClarificationResolution
	if resolution == nil {
		if s.options.ClarificationMemory == nil || s.options.Collections == nil || !in.Discover || len(in.Scope) != 0 {
			return nil
		}
		digest := clarificationQuestionDigest(in.Question)
		if s.options.Meaning != nil {
			selection, found, err := s.options.ClarificationMemory.GetClarificationSelection(ctx, tenant, digest, clarificationSelectRelation)
			if err != nil {
				return err
			}
			if found {
				revision, parseErr := strconv.ParseInt(selection.Evidence, 10, 64)
				relation, relationErr := s.options.Meaning.Relation(ctx, tenant, selection.Target)
				if parseErr == nil && relationErr == nil && relation.Revision == revision && schemacatalog.ExecutableRelationState(relation.State) {
					in.Scope = []QuestionScope{{Collection: relation.Definition.Left.Collection}, {Collection: relation.Definition.Right.Collection}}
					in.PreferredRelation = &RelationshipVersion{ID: relation.ID, Revision: relation.Revision}
					in.Discover = false
					return nil
				}
			}
		}
		selection, found, err := s.options.ClarificationMemory.GetClarificationSelection(ctx, tenant, digest, clarificationSelectCollection)
		if err != nil || !found {
			return err
		}
		generation, parseErr := strconv.ParseInt(selection.Evidence, 10, 64)
		if parseErr != nil || generation < 1 {
			return ErrConflict
		}
		page, err := s.options.Collections.Collections(ctx, tenant, schemacatalog.CollectionSearch{ExactCollection: selection.Target, Limit: 1})
		if err != nil {
			return err
		}
		if len(page.Collections) != 1 || page.Collections[0].Collection != selection.Target || page.Collections[0].Generation != generation {
			return nil
		}
		in.Scope = []QuestionScope{{Collection: selection.Target}}
		in.Discover = false
		return nil
	}
	if resolution.Kind == clarificationSelectRelation {
		target := fmt.Sprintf("%s:%d", resolution.RelationID, resolution.Revision)
		if resolution.ChoiceID != clarificationChoiceID(in.Question, resolution.Kind, target) ||
			resolution.RelationID == "" || resolution.Revision < 1 || len(in.Scope) != 0 ||
			s.options.Meaning == nil {
			return ErrInvalid
		}
		relation, err := s.options.Meaning.Relation(ctx, tenant, resolution.RelationID)
		if err != nil {
			return err
		}
		if relation.Revision != resolution.Revision || !schemacatalog.ExecutableRelationState(relation.State) {
			return ErrConflict
		}
		in.Scope = []QuestionScope{{Collection: relation.Definition.Left.Collection}, {Collection: relation.Definition.Right.Collection}}
		in.PreferredRelation = &RelationshipVersion{ID: relation.ID, Revision: relation.Revision}
		in.Discover = false
		if s.options.ClarificationMemory != nil {
			err = s.options.ClarificationMemory.SaveClarificationSelection(ctx, tenant, schemacatalog.ClarificationSelection{
				QuestionDigest: clarificationQuestionDigest(in.Question), Kind: clarificationSelectRelation,
				Target: relation.ID, Evidence: fmt.Sprint(relation.Revision),
			})
		}
		return err
	}
	if resolution.Kind != clarificationSelectCollection ||
		resolution.ChoiceID != clarificationChoiceID(in.Question, resolution.Kind, resolution.Collection) ||
		(jsonprofile.Collection{TenantID: tenant, CollectionID: resolution.Collection}).Validate() != nil ||
		len(in.Scope) != 0 {
		return ErrInvalid
	}
	if s.options.Collections == nil {
		return ErrUnsupported
	}
	page, err := s.options.Collections.Collections(ctx, tenant, schemacatalog.CollectionSearch{ExactCollection: resolution.Collection, Limit: 1})
	if err != nil {
		return err
	}
	if page.Coverage != "published_schemas_only" || page.Freshness != "unchecked" ||
		page.NextCollection != "" || len(page.Collections) != 1 ||
		page.Collections[0].Collection != resolution.Collection || page.Collections[0].Generation < 1 {
		return ErrConflict
	}
	in.Scope = []QuestionScope{{Collection: resolution.Collection}}
	in.Discover = false
	if s.options.ClarificationMemory != nil {
		err = s.options.ClarificationMemory.SaveClarificationSelection(ctx, tenant, schemacatalog.ClarificationSelection{
			QuestionDigest: clarificationQuestionDigest(in.Question), Kind: clarificationSelectCollection,
			Target: resolution.Collection, Evidence: fmt.Sprint(page.Collections[0].Generation),
		})
	}
	return err
}
