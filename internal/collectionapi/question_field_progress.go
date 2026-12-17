package collectionapi

import (
	"errors"
	"strings"
)

var errQuestionFieldSearchExhausted = errors.New("empty field search budget")

// This is a retrieval-cost bound, not a semantic inference about field existence.
// Work on the entire batch before stopping so lookup order cannot suppress a
// productive sibling lookup. Enumerated fields can later become targeted progress.
type questionFieldProgress struct {
	targeted map[[2]string]bool
	empty    map[[3]string]bool
}

func (p *questionFieldProgress) observe(pages []QuestionFieldSearch) int {
	if p.targeted == nil {
		p.targeted = map[[2]string]bool{}
	}
	if p.empty == nil {
		p.empty = map[[3]string]bool{}
	}
	productive := false
	for _, page := range pages {
		if page.Text == "" && page.DescriptionID == "" {
			continue
		}
		for _, id := range page.FieldIDs {
			key := [2]string{page.Collection, id}
			if !p.targeted[key] {
				productive = true
				p.targeted[key] = true
			}
		}
		// An empty continuation just ends a page stream, not a failed search.
		if len(page.FieldIDs) == 0 && page.NextPath == "" && page.AfterPath == "" {
			p.empty[[3]string{page.Collection, strings.ToLower(page.Text), page.DescriptionID}] = true
		}
	}
	if productive {
		clear(p.empty)
	}
	return max(0, questionFieldEmptySearches-len(p.empty))
}
