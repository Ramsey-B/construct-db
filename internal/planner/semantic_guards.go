package planner

import (
	"bytes"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"jsonstorage/internal/records"
)

// Deliberately narrow English cue, not an intent classifier. It prevents a
// records/count mismatch; it does not distinguish parent, element, or group
// counts and can conservatively reject mixed-intent requests. Never rewrite a
// proposal to fit this cue or infer entity types from domain-specific nouns.
func countQuestion(question string) bool {
	words := strings.Fields(strings.ToLower(question))
	return len(words) > 1 && (words[0] == "count" || (words[0] == "how" && words[1] == "many"))
}

var numericToken = regexp.MustCompile(`-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?`)
var wordToken = regexp.MustCompile(`[\pL\pN_]+`)

// Extract standalone JSON-number spellings without converting through float64.
// IDs, versions, dates, grouped thousands and unit suffixes are intentionally
// not parsed as numeric thresholds. This is an exact-value grounding check,
// NOT proof that a number belongs to the chosen field/operator or that every
// requested condition was retained. Quoted numbers may be mentioned as numbers
// or strings: the existing typed DSL validator still governs their use.
func mentionedNumbers(text string) map[string]bool {
	out := map[string]bool{}
	attached := func(r rune) bool {
		return unicode.IsLetter(r) || unicode.IsNumber(r) || strings.ContainsRune("_./:+-,%", r)
	}
	for _, at := range numericToken.FindAllStringIndex(text, -1) {
		if at[0] > 0 {
			r, _ := utf8.DecodeLastRuneInString(text[:at[0]])
			if attached(r) {
				continue
			}
		}
		if at[1] < len(text) {
			r, size := utf8.DecodeRuneInString(text[at[1]:])
			// A final sentence period/comma is punctuation, not a version or
			// thousands separator, only when followed by whitespace or EOF.
			punctuation := (r == '.' || r == ',') && (at[1]+size == len(text) || unicode.IsSpace(rune(text[at[1]+size])))
			if attached(r) && !punctuation {
				continue
			}
		}
		if raw, err := records.CanonicalJSON([]byte(text[at[0]:at[1]])); err == nil {
			out[string(raw)] = true
		}
	}
	// A small explicit grammar for common cardinal words. No inferred
	// percentages, arithmetic, dates, units, or open-ended number translation.
	words := map[string]int{"zero": 0, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10}
	for _, token := range wordToken.FindAllString(strings.ToLower(text), -1) {
		if n, ok := words[token]; ok {
			raw, _ := records.CanonicalJSON([]byte(strconv.Itoa(n)))
			out[string(raw)] = true
		}
	}
	return out
}

// Called only after allowedQuery has bounded all predicate depth/node counts.
func groundedNumbers(q *Query, in Context) bool {
	question := mentionedNumbers(in.Question)
	byField := map[string]map[string]bool{}
	for _, d := range in.Descriptions {
		numbers := mentionedNumbers(d.Text)
		ids := d.FieldIDs
		if d.FieldPath == "" {
			ids = []string{""} // General description covering the whole scope.
		}
		for _, id := range ids {
			if byField[id] == nil {
				byField[id] = map[string]bool{}
			}
			for n := range numbers {
				byField[id][n] = true
			}
		}
	}
	var visit func(*records.Predicate) bool
	visit = func(p *records.Predicate) bool {
		if p == nil {
			return true
		}
		value := bytes.TrimSpace(p.Value)
		if len(value) > 0 && (value[0] == '-' || value[0] >= '0' && value[0] <= '9') {
			canonical, err := records.CanonicalJSON(value)
			n := string(canonical)
			if err != nil || !(question[n] || byField[""][n] || byField[p.FieldID][n]) {
				return false
			}
		}
		for _, children := range [][]*records.Predicate{p.And, p.Or} {
			for _, child := range children {
				if !visit(child) {
					return false
				}
			}
		}
		for _, a := range []*records.ArrayPredicate{p.ArrayAny, p.ArrayNone} {
			if a != nil && !visit(a.Where) {
				return false
			}
		}
		return visit(p.Not)
	}
	return visit(q.Where) && (q.Aggregate == nil || visit(q.Aggregate.Where))
}
