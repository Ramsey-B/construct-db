package lakecontract

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

// v1 remains byte-for-byte preserved. Its "a single package" question admits
// exactly-one and existential readings; v2 states the intended existential one.
// This is an explicit fixture correction, NOT a passing reclassification of v1.
//
//go:embed testdata/questions-holdout-v2.json
var clarifiedHoldoutJSON []byte

const clarifiedHoldoutSHA256 = "c261f71f03eb7859473aeadf1f2c02a3746bd896d6ef21de91fad5331ea12388"

// v3 changes only the expected substring outcome after contains became an
// exact, case-sensitive supported operator. v1/v2 remain immutable evidence.
//
//go:embed testdata/questions-holdout-v3.json
var capabilityHoldoutJSON []byte

const capabilityHoldoutSHA256 = "69da8c1d67e432e3b245b5fe0a6d99c682565a30b5a65ab90c43be68cb215b30"

func loadClarifiedHoldout(t *testing.T) holdoutFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(clarifiedHoldoutJSON)) != clarifiedHoldoutSHA256 {
		t.Fatal("clarified fixture changed without versioning")
	}
	var f holdoutFixture
	if err := json.Unmarshal(clarifiedHoldoutJSON, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func loadCapabilityHoldout(t *testing.T) holdoutFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(capabilityHoldoutJSON)) != capabilityHoldoutSHA256 {
		t.Fatal("capability fixture changed without versioning")
	}
	var f holdoutFixture
	if err := json.Unmarshal(capabilityHoldoutJSON, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestQuestionClarificationChangesOnlyWording(t *testing.T) {
	v1, v2 := loadHoldout(t), loadClarifiedHoldout(t)
	if len(v1.Cases) != len(v2.Cases) || !reflect.DeepEqual(v1.Records, v2.Records) || !reflect.DeepEqual(v1.Relationships, v2.Relationships) {
		t.Fatal("data or case inventory changed")
	}
	changes := 0
	for i, c := range v1.Cases {
		other := v2.Cases[i]
		if c.Question != other.Question {
			changes++
			if c.Name != "array-three-filters" {
				t.Fatal("unrelated question changed")
			}
			other.Question = c.Question
		}
		if !reflect.DeepEqual(c, other) {
			t.Fatal("oracle changed", c.Name)
		}
	}
	if changes != 1 {
		t.Fatal("expected one versioned wording correction")
	}
}

func TestQuestionCapabilityChangesOnlySubstringOracle(t *testing.T) {
	v2, v3 := loadClarifiedHoldout(t), loadCapabilityHoldout(t)
	if len(v2.Cases) != len(v3.Cases) || !reflect.DeepEqual(v2.Records, v3.Records) || !reflect.DeepEqual(v2.Relationships, v3.Relationships) {
		t.Fatal("data or case inventory changed")
	}
	changes := 0
	for i, prior := range v2.Cases {
		current := v3.Cases[i]
		if !reflect.DeepEqual(prior, current) {
			changes++
			if prior.Name != "unsupported-substring" || current.Question != prior.Question ||
				prior.Refusal != "unsupported_request" || current.Refusal != "" ||
				current.Collection != "shipments" || current.Mode != "records" ||
				!reflect.DeepEqual(current.IDs, []string{"s1", "s2", "s3", "s5"}) {
				t.Fatal("unexpected capability correction", prior, current)
			}
		}
	}
	if changes != 1 {
		t.Fatal("expected one versioned capability correction")
	}
}

func TestLakeQuestionsClarifiedLive(t *testing.T) {
	runLakeQuestionsFixture(t, loadCapabilityHoldout(t))
}

func TestLakeMetadataNavigationClarifiedLive(t *testing.T) {
	f := loadClarifiedHoldout(t)
	wanted := map[string]bool{
		"all-parents":         true,
		"array-boolean-sum":   true,
		"compound-count":      true,
		"chain":               true,
		"unsupported-average": true,
	}
	selected := f.Cases[:0]
	for _, c := range f.Cases {
		if wanted[c.Name] {
			selected = append(selected, c)
		}
	}
	if len(selected) != len(wanted) {
		t.Fatal("metadata-navigation case inventory changed")
	}
	f.Version += "-metadata-navigation"
	f.Cases = selected
	runLakeQuestionsFixtureMode(t, f, true)
}

func TestLakeQuestionLiteralBoundariesLive(t *testing.T) {
	// Separate boundary probes: preserving a quoted trailing period is as
	// important as excluding punctuation that belongs to the surrounding prose.
	f := holdoutFixture{Version: "literal-boundaries-v1", Records: map[string]map[string]string{"vouchers": {
		"a": `{"code":"03.10."}`,
		"b": `{"code":"03.10"}`,
		"c": `{"code":"end."}`,
		"d": `{"code":"end"}`,
	}}, Cases: []holdoutCase{
		{Name: "quoted-version-period", Question: `Return original vouchers whose code equals "03.10.".`, Collection: "vouchers", Mode: "records", IDs: []string{"a"}},
		{Name: "unquoted-version-period", Question: `Return original vouchers whose code equals 03.10.`, Collection: "vouchers", Mode: "records", IDs: []string{"b"}},
		{Name: "quoted-word-period", Question: `Return original vouchers whose code equals "end.".`, Collection: "vouchers", Mode: "records", IDs: []string{"c"}},
		{Name: "unquoted-word-period", Question: `Return original vouchers whose code equals end.`, Collection: "vouchers", Mode: "records", IDs: []string{"d"}},
	}}
	runLakeLiteralFixture(t, f)
}
