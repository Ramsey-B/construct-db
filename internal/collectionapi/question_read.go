package collectionapi

import (
	"context"
	"errors"
	"slices"
)

// QuestionRead holds only the sources offered to executable planning calls.
// Navigation can introduce more candidates later. Pin must never advance
// an already admitted source. Authority and field checks still run at use.
type QuestionRead interface {
	Pin(context.Context, []string) error
	Close() error
}

type QuestionReadProvider interface {
	NewQuestionRead(tenant string) QuestionRead
}

type questionReadKey struct{}

// CurrentQuestionRead is internal server state. Neither plan JSON nor a
// follow-up request can supply a read handle.
func CurrentQuestionRead(ctx context.Context) QuestionRead {
	read, _ := ctx.Value(questionReadKey{}).(QuestionRead)
	return read
}

func pinQuestionInputs(ctx context.Context, prepared *preparedQuestion, draft *requirementDraft) error {
	read := CurrentQuestionRead(ctx)
	if read == nil {
		return nil
	}
	var names []string
	if draft != nil {
		for name := range draft.fields {
			names = append(names, name)
		}
	} else if prepared != nil {
		for name := range prepared.schemas {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	return read.Pin(ctx, names)
}

func (s *Server) withQuestionRead(ctx context.Context, tenant string, run func(context.Context) (QuestionResult, error)) (out QuestionResult, err error) {
	provider, ok := s.executor.(QuestionReadProvider)
	if !ok {
		return run(ctx)
	}
	read := provider.NewQuestionRead(tenant)
	defer func() {
		if e := read.Close(); e != nil {
			out = QuestionResult{}
			err = errors.Join(err, e)
		}
	}()
	return run(context.WithValue(ctx, questionReadKey{}, read))
}
