package main

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"testing"
)

func fixture() capture {
	var c capture
	c.TaskRows = 8
	c.Profile.Inventories = []inventory{{ID: 1, Phase: "ready", Consumers: 3, PhysicalFiles: 2, PhysicalRows: 17, LogicalFiles: 6, BoundFiles: 2, MinimumWindows: 3}}
	c.Profile.UniqueFiles = 2
	c.Profile.UniqueRows = 17
	c.Profile.MinimumWindows = 3
	return c
}

func TestRetainedBudgetCapture(t *testing.T) {
	path := "../../tests/lakecontract/count-summary-retained-budget-2026-11-06.json"
	wire, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var c capture
	if err = json.Unmarshal(wire, &c); err != nil {
		t.Fatal(err)
	}
	b, err := calculate(c, 2, 3600)
	if err != nil || b.PhysicalWindows != 929541 || b.LogicalTasks != 2714369 || b.Collections != 29 || b.RemainingBindings != 9588 {
		t.Fatal(b, err)
	}
	var output bytes.Buffer
	if err = run([]string{"-input", path}, &output); err != nil {
		t.Fatal(err)
	}
	var roundtrip budget
	if err = json.Unmarshal(output.Bytes(), &roundtrip); err != nil || roundtrip != b {
		t.Fatal("CLI changed budget", roundtrip, err)
	}
	if err = run(nil, &output); err == nil {
		t.Fatal("missing input accepted")
	}
}

func TestBudgetSeparatesPhysicalReuseFromLogicalCoverage(t *testing.T) {
	b, err := calculate(fixture(), 2, 60)
	if err != nil || b.PhysicalWindows != 3 || b.LogicalTasks != 9 || b.RemainingBindings != 4 || b.Collections != 3 {
		t.Fatal(b, err)
	}
	if b.MaxMeanPhysicalMillis != 40000 || b.RequiredLogicalTasksPerSecond != 0.15 {
		t.Fatal(b)
	}
	more, err := calculate(fixture(), 4, 60)
	if err != nil || more.MaxMeanLogicalMillis != 2*b.MaxMeanLogicalMillis || more.LogicalTasks != b.LogicalTasks {
		t.Fatal(more, err)
	}
}

func TestBudgetRejectsIncompleteAndInconsistentEvidence(t *testing.T) {
	for _, mutate := range []func(*capture){
		func(c *capture) { c.TaskRows = 0 }, func(c *capture) { c.Profile.DuplicateRefs = 1 },
		func(c *capture) { c.Profile.Inventories = nil }, func(c *capture) { c.Profile.UniqueRows++ },
		func(c *capture) { c.Profile.Inventories[0].Phase = "units" },
		func(c *capture) { c.Profile.Inventories[0].Consumers = 0 },
		func(c *capture) { c.Profile.Inventories[0].LogicalFiles++ },
		func(c *capture) { c.Profile.Inventories[0].BoundFiles = 7 },
		func(c *capture) { c.Profile.Inventories[0].MinimumWindows = 2 },
		func(c *capture) { c.Profile.Inventories[0].MinimumWindows = 5 },
		func(c *capture) { c.Profile.Inventories = append(c.Profile.Inventories, c.Profile.Inventories[0]) },
		func(c *capture) { c.Profile.Inventories[0].Consumers = math.MaxInt64 },
	} {
		c := fixture()
		mutate(&c)
		if _, err := calculate(c, 2, 60); err == nil {
			t.Fatal("accepted inconsistent evidence", c)
		}
	}
	if _, err := calculate(fixture(), 0, 60); err == nil {
		t.Fatal("zero slots")
	}
	if _, err := calculate(fixture(), 2, 0); err == nil {
		t.Fatal("zero deadline")
	}
	if _, err := add(math.MaxInt64, 1); err == nil {
		t.Fatal("addition overflow")
	}
	if _, err := multiply(math.MaxInt64, 2); err == nil {
		t.Fatal("multiplication overflow")
	}
}
