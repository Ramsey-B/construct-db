package schemacatalog

import (
	"context"
	"time"
)

// WorkloadOutcome contains only typed, aggregate-safe evidence. Fingerprints
// are one-way hashes; raw questions, literals, results and record data are absent.
type WorkloadOutcome struct {
	Class             string
	PlanFingerprint   string
	Capability        string
	TargetCollection  string
	CollectionCount   int
	RelationshipCount int
	Latency           time.Duration
}

type WorkloadSignal struct {
	Class             string
	PlanFingerprint   string
	Capability        string
	TargetCollection  string
	CollectionCount   int
	RelationshipCount int
	Count             int64
	TotalLatency      time.Duration
	LastSeen          time.Time
}

type WorkloadEvidenceStore interface {
	RecordWorkloadOutcome(context.Context, string, WorkloadOutcome) error
	ListWorkloadSignals(context.Context, string, int) ([]WorkloadSignal, error)
	ListOptimizationNominations(context.Context, string, int64, int) ([]PhysicalOptimizationNomination, error)
}

type PhysicalOptimizationNomination struct {
	Kind             string
	TargetCollection string
	PlanFingerprint  string
	ObservedCount    int64
	Reason           string
}
