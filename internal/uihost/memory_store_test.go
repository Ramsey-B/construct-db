package uihost

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestPromptMemoriesAreCountAndByteBounded(t *testing.T) {
	memories := make([]Memory, 0, 30)
	for index := range 30 {
		memories = append(memories, Memory{ID: fmt.Sprintf("memory-%02d", index), Label: "Device vocabulary", Body: strings.Repeat("x", 300), Source: "explicit", CreatedAt: time.Unix(int64(index), 0)})
	}
	bounded := boundedPromptMemories(memories)
	if len(bounded) == 0 || len(bounded) > maxPromptMemories || bounded[0].ID != "memory-00" {
		t.Fatalf("unexpected bounded memories: %#v", bounded)
	}
	bytes := 0
	for _, memory := range bounded {
		bytes += len(memory.ID) + len(memory.Label) + len(memory.Body) + len(memory.Source)
	}
	if bytes > maxPromptMemoryBytes {
		t.Fatalf("prompt memories exceeded byte budget: %d", bytes)
	}
}

func TestMemoryValidationKeepsInstructionsSmallAndTyped(t *testing.T) {
	label, body, err := normalizeMemory("", " Intune is the device collection. ", "explicit")
	if err != nil || label != body || body != "Intune is the device collection." {
		t.Fatalf("memory was not normalized: %q %q %v", label, body, err)
	}
	if _, _, err = normalizeMemory("bad", strings.Repeat("x", maxMemoryBodyBytes+1), "explicit"); err == nil {
		t.Fatal("oversized memory admitted")
	}
	if _, _, err = normalizeMemory("bad", "body", "inferred"); err == nil {
		t.Fatal("unknown memory source admitted")
	}
}
