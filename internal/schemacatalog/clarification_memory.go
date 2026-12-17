package schemacatalog

import (
	"context"
	"time"
)

type ClarificationSelection struct {
	QuestionDigest string    `json:"question_digest"`
	Kind           string    `json:"kind"`
	Target         string    `json:"target"`
	Evidence       string    `json:"evidence"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type ClarificationMemory interface {
	GetClarificationSelection(context.Context, string, string, string) (ClarificationSelection, bool, error)
	SaveClarificationSelection(context.Context, string, ClarificationSelection) error
}
