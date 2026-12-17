package schemafixture

import (
	"encoding/json"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// This oracle uses complete decoded trees, exact sets and arbitrary precision
// rationals. It deliberately imports none of the production inference, sketch,
// path-resolution, SQL or merge packages. Input fixtures are valid unique-key JSON.
type Fact struct {
	Documents, Occurrences                int64
	Ancestors                             []string
	Types, Formats, Numbers               map[string]int64
	Distinct                              map[string]bool
	Examples                              map[string]bool
	Eligible, Inspected, ExampleInspected int64
}

func Decode(raw string) any {
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		panic(err)
	}
	return v
}

var uuid = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func Facts(records map[string]string) map[string]*Fact {
	out := map[string]*Fact{}
	for _, id := range IDs(records) {
		seen := map[string]bool{}
		var walk func(any, string, []string)
		walk = func(v any, path string, ancestors []string) {
			f := out[path]
			if f == nil {
				f = &Fact{Ancestors: append([]string{}, ancestors...), Types: map[string]int64{}, Formats: map[string]int64{}, Numbers: map[string]int64{}, Distinct: map[string]bool{}, Examples: map[string]bool{}}
				out[path] = f
			}
			if !seen[path] {
				f.Documents++
				seen[path] = true
			}
			f.Occurrences++
			kind := "null"
			canonical := ""
			switch x := v.(type) {
			case map[string]any:
				kind = "object"
				for key, value := range x {
					encoded, _ := json.Marshal(key)
					walk(value, path+"["+string(encoded)+"]", ancestors)
				}
			case []any:
				kind = "array"
				next := append(append([]string{}, ancestors...), path)
				for _, value := range x {
					walk(value, path+"[]", next)
				}
			case string:
				kind = "string"
				canonical = x
				if len(x) <= 1024 {
					if uuid.MatchString(x) {
						f.Formats["uuid-shaped"]++
					} else if len(x) == 10 {
						if _, e := time.Parse("2006-01-02", x); e == nil {
							f.Formats["iso-date"]++
						}
					} else if _, e := time.Parse(time.RFC3339Nano, x); e == nil {
						f.Formats["rfc3339-date-time"]++
					}
				}
			case bool:
				kind = "boolean"
				canonical = strconv.FormatBool(x)
			case json.Number:
				kind = "number"
				text := x.String()
				category := "int64"
				if len(text) > 1024 {
					category = "uninspected"
				} else if strings.ContainsAny(text, "eE") {
					category = "exponent"
				} else if strings.Contains(text, ".") {
					category = "decimal"
				} else if _, e := strconv.ParseInt(text, 10, 64); e != nil {
					category = "integer_out_of_range"
				}
				f.Numbers[category]++
				if category != "uninspected" {
					rat, ok := new(big.Rat).SetString(text)
					if !ok {
						panic(text)
					}
					canonical = rat.RatString()
				}
			case nil:
			default:
				panic(fmt.Sprintf("oracle unexpected type %T", v))
			}
			f.Types[kind]++
			if kind == "number" || kind == "string" || kind == "boolean" {
				f.Eligible++
				length := 0
				switch x := v.(type) {
				case string:
					length = len(x)
				case json.Number:
					length = len(x.String())
				}
				if length <= 1024 {
					f.Inspected++
					f.Distinct[kind+":"+canonical] = true
				}
				encoded, _ := json.Marshal(v)
				if len(encoded) <= 128 {
					f.ExampleInspected++
					f.Examples[string(encoded)] = true
				}
			}
		}
		walk(Decode(records[id]), "$", nil)
	}
	return out
}
