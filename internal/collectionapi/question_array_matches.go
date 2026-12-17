package collectionapi

import (
	"regexp"
	"slices"
	"strconv"
	"strings"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Only apply an exact count to a qualified member phrase. A scalar equality
// ("price is exactly 2") or a result limit is not an array quantifier.
var sameMemberPhrase = regexp.MustCompile(`(?i)\b(?:a single|the same|one and the same)\s+([\pL_][\pL_0-9-]*)\s+(?:with|having|matching|where)\s+both\b`)
var memberCountPhrase = regexp.MustCompile(`(?i)\b(?:exactly|only)\s+([0-9]+|one|two|three|four|five|six|seven|eight|nine|ten)\s+(?:matching\s+)?([\pL_][\pL_0-9-]*)\s+(?:with|where|having|matching|whose|that|which)\b`)

func questionArrayMatches(question string, prior *QuestionFollowUpContext) int64 {
	var count int64
	if prior != nil {
		count = int64(prior.Selection.ArrayMatches)
	}
	matches := memberCountPhrase.FindAllStringSubmatch(question, 2)
	if len(matches) == 0 {
		return count
	}
	if len(matches) > 1 {
		return -1
	}
	word := strings.ToLower(matches[0][1])
	n, err := strconv.ParseInt(word, 10, 64)
	if err != nil {
		n = int64(slices.Index([]string{"", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"}, word))
	}
	if n < 1 || count != 0 && count != n {
		return -1
	}
	return n
}

// Split a qualified member condition into two tasks. The planner identifies
// matching positions. Only Go decides how many of them qualify a parent.
// Retrieval, grounding and validation retain the original request.
func memberSelectionQuestion(question string) string {
	if strings.ContainsAny(question, "\"`") {
		return question
	}
	if m := memberCountPhrase.FindStringSubmatchIndex(question); m != nil && questionArrayMatches(question, nil) > 0 {
		prefix := "at least one "
		if noun := strings.ToLower(question[m[4]:m[5]]); outputEntityLemma(noun) != noun {
			prefix = "at least one of the "
		}
		return question[:m[0]] + prefix + question[m[4]:]
	}
	if m := sameMemberPhrase.FindStringSubmatchIndex(question); m != nil {
		return question[:m[0]] + "at least one " + question[m[2]:]
	}
	return question
}

// Never let a model change the count, or attach a count to an unrelated
// array simply because that was the only array mentioned in its proposal.
func applyMemberSelection(p *queryspec.Plan, in QuestionRequest, meta QuestionContext) bool {
	n := questionArrayMatches(in.Question, followUpContext(in.FollowUp))
	if n < 0 || p.ArrayMatches != 0 && int64(p.ArrayMatches) != n {
		return false
	}
	var noun string
	if m := memberCountPhrase.FindStringSubmatch(in.Question); m != nil {
		noun = m[2]
	} else if m := sameMemberPhrase.FindStringSubmatch(in.Question); m != nil {
		noun = m[1]
	}
	if noun != "" {
		fields := questionFieldLookup(meta)[p.Output]
		matched := 0
		for _, pred := range p.Predicates {
			if pred.Side != p.Output {
				continue
			}
			ref, err := schemacatalog.ParseProfilePath(fields[pred.Field].Path)
			if err != nil || len(ref.ArrayPaths) != 1 || len(ref.ArrayPaths[0]) == 0 {
				continue
			}
			path := ref.ArrayPaths[0]
			if outputEntityLemma(path[len(path)-1]) == outputEntityLemma(noun) {
				matched++
			}
		}
		if matched == 0 || questionHasWord(in.Question, "both") && matched < 2 {
			return false
		}
	}
	p.ArrayMatches = queryspec.MatchCount(n)
	return p.ValidateShape() == nil
}
