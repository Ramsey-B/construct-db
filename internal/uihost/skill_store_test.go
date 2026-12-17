package uihost

import (
	"fmt"
	"strings"
	"testing"
)

func TestSkillValidationKeepsDefaultsClosedAndBodyNonExecutable(t *testing.T) {
	name, description, body, defaults, err := normalizeSkill(
		" Single-count discipline ",
		" Operator display defaults ",
		" Prefer gauges for single counts; always confirm relationship writes. ",
		SkillDefaults{ToolAllowlist: []string{"render_widget", "ask_constructdb", "render_widget"}, DefaultWidgetKind: "gauge", DefaultEdgeFilter: "confirmed"},
	)
	if err != nil || name != "Single-count discipline" || description != "Operator display defaults" || !strings.HasPrefix(body, "Prefer gauges") {
		t.Fatalf("valid skill was not normalized: %#v %#v %v", name, defaults, err)
	}
	if len(defaults.ToolAllowlist) != 2 || defaults.ToolAllowlist[0] != "ask_constructdb" || defaults.ToolAllowlist[1] != "render_widget" {
		t.Fatalf("tool allowlist was not canonical: %#v", defaults.ToolAllowlist)
	}
	if _, _, _, _, err = normalizeSkill("bad", "", "body", SkillDefaults{ToolAllowlist: []string{"shell"}}); err == nil {
		t.Fatal("executable/unknown tool default was admitted")
	}
	if _, _, _, _, err = normalizeSkill("bad", "", strings.Repeat("x", maxSkillBodyBytes+1), SkillDefaults{}); err == nil {
		t.Fatal("oversized skill body was admitted")
	}
}

func TestPromptSkillsAreCountAndByteBounded(t *testing.T) {
	items := make([]Skill, 0, 20)
	for index := range 20 {
		items = append(items, Skill{ID: fmt.Sprintf("skill-%02d", index), Name: "Display skill", Body: strings.Repeat("x", 6000)})
	}
	bounded := boundedPromptSkills(items)
	if len(bounded) == 0 || len(bounded) > maxAttachedSkills || bounded[0].ID != "skill-00" {
		t.Fatalf("unexpected bounded skills: %#v", bounded)
	}
	bytes := 0
	for _, item := range bounded {
		bytes += len(item.ID) + len(item.Name) + len(item.Description) + len(item.Body)
	}
	if bytes > maxAttachedSkillBytes {
		t.Fatalf("prompt skills exceeded byte budget: %d", bytes)
	}
}

func TestSkillToolAllowlistsComposeFailClosed(t *testing.T) {
	skills := []Skill{{Defaults: SkillDefaults{ToolAllowlist: []string{"ask_constructdb", "render_widget"}}}}
	if !skillActionAllowed("render_widget", skills) || skillActionAllowed("upsert_relationship", skills) {
		t.Fatal("attached skill tool allowlist was not enforced")
	}
	if !skillActionAllowed("reply", skills) {
		t.Fatal("safe reply should remain available")
	}
}
