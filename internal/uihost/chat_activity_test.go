package uihost

import (
	"context"
	"testing"
)

func TestChatActivityAllowsParallelThreadsButNotDuplicateTurns(t *testing.T) {
	var runs activeTurns
	owner := Identity{TenantID: "tenant", UserID: "owner"}
	first, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	second, cancelSecond := context.WithCancel(context.Background())
	defer cancelSecond()
	if !runs.add("turn-a", owner, "chat-a", cancelFirst) || !runs.add("turn-b", owner, "chat-b", cancelSecond) {
		t.Fatal("independent chats were blocked")
	}
	if runs.add("duplicate", owner, "chat-a", func() {}) {
		t.Fatal("duplicate turn admitted")
	}
	activity := runs.activity(owner, "chat-a")
	if activity == nil || activity.Status != "running" || activity.TurnID != "turn-a" || activity.Since.IsZero() {
		t.Fatal("running metadata missing")
	}
	if runs.activity(Identity{TenantID: "other", UserID: "owner"}, "chat-a") != nil || runs.activity(Identity{TenantID: "tenant", UserID: "other"}, "chat-a") != nil {
		t.Fatal("activity crossed identity boundary")
	}
	if runs.stop("turn-a", owner, "chat-b") {
		t.Fatal("cross-thread cancellation admitted")
	}
	if !runs.stop("turn-a", owner, "chat-a") || first.Err() == nil || second.Err() != nil {
		t.Fatal("cancellation affected wrong chat")
	}
	runs.remove("turn-a")
	if runs.activity(owner, "chat-a") != nil || !runs.add("next", owner, "chat-a", func() {}) {
		t.Fatal("completed turn stayed running")
	}
}
