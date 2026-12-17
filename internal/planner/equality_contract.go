package planner

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

// EqualityContract describes an already structurally validated equality-only
// plan. Groups maps an array path to condition counts in its existential groups.
// This is a conservative English cue check, NOT a general intent verifier.
type EqualityContract struct {
	Literals []string
	Groups   map[string][]int
}

var quotedEqualityText = regexp.MustCompile(`"[^"\\]*(?:\\.[^"\\]*)*"|'[^']*'`)

// CheckEqualityContract rejects several known semantic failure modes without
// consulting expected answers, sampled records, or a second model. A successful
// check does not prove the plan faithfully represents arbitrary natural language.
func CheckEqualityContract(question string, plan EqualityContract) error {
	if len(question) > 65536 {
		return fmt.Errorf("question exceeds semantic check budget")
	}
	words := strings.ToLower(quotedEqualityText.ReplaceAllString(question, " "))
	for _, cue := range []string{"older than", "newer than", "less than", "greater than", "at least version", "at most version", "total monetary value"} {
		if strings.Contains(words, cue) {
			return fmt.Errorf("unsupported comparison or aggregation; abstain rather than encode it as equality")
		}
	}
	for _, value := range plan.Literals {
		if value == "" || !groundedString(question, value) {
			return fmt.Errorf("equality literal is not explicitly grounded in the question")
		}
	}
	independent := false
	for _, cue := range []string{"possibly different", "whether or not", "not necessarily the same"} {
		independent = independent || strings.Contains(words, cue)
	}
	same := strings.Contains(words, "same element") || strings.Contains(words, "single element")
	if (same || independent) && len(plan.Groups) > 1 {
		return fmt.Errorf("explicit array quantifier scope is ambiguous across multiple arrays; abstain")
	}
	if same && independent {
		return fmt.Errorf("mixed explicit array quantifiers require clarification")
	}
	for _, groups := range plan.Groups {
		if independent && (len(groups) < 2) {
			return fmt.Errorf("explicit independent-element request requires separate existential groups")
		}
		if independent {
			for _, count := range groups {
				if count != 1 {
					return fmt.Errorf("cannot assign mixed independent-element conditions without clarification")
				}
			}
		}
		if same && len(groups) != 1 {
			return fmt.Errorf("explicit same-element request requires one existential group")
		}
	}
	if (same || independent) && len(plan.Groups) == 0 {
		return fmt.Errorf("explicit array quantifier missing from plan")
	}
	return nil
}

func groundedString(question, value string) bool {
	// Equality is case-sensitive; don't silently normalize a literal into a
	// different stored value. Token boundaries prevent a0 from matching a01.
	for start := 0; start <= len(question)-len(value); {
		i := strings.Index(question[start:], value)
		if i < 0 {
			return false
		}
		i += start
		left, right := []rune(question[:i]), []rune(question[i+len(value):])
		word := func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' }
		leftWord := len(left) > 0 && (word(left[len(left)-1]) || left[len(left)-1] == '.')
		rightWord := len(right) > 0 && (word(right[0]) || (right[0] == '.' && len(right) > 1 && word(right[1])))
		if !leftWord && !rightWord {
			return true
		}
		start = i + 1
	}
	return false
}
