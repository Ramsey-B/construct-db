package collectionapi

import "strings"

// Only complete empty initial plain-phrase searches qualify. Literal keys with
// punctuation, exact described fields and issued continuations keep their meaning.
func questionFieldPhraseFallback(page QuestionFieldSearch) (QuestionFieldLookup, bool) {
	q := page.QuestionFieldLookup
	if len(page.FieldIDs) != 0 || page.NextPath != "" || q.AfterPath != "" || q.DescriptionID != "" || len(page.AnyText) != 0 {
		return q, false
	}
	words := strings.Fields(q.Text)
	if len(words) < 2 || len(words) > 4 {
		return q, false
	}
	for _, word := range words {
		for _, r := range word {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
				return q, false
			}
		}
	}
	terms := retrievalPhraseTerms([]string{q.Text})
	term := ""
	for _, candidate := range terms {
		if len(candidate) > len(term) {
			term = candidate
		}
	}
	if len(term) < 3 {
		return q, false
	}
	q.Text = term
	return q, true
}
