package collectionapi

import (
	"context"
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

type publishedQuestionCatalog struct {
	*questionPorts
	reads int
}

type atomicQuestionCatalog struct {
	*questionPorts
	reads int
}

func (p *atomicQuestionCatalog) Schema(context.Context, jsonprofile.Collection, []After) (Schema, error) {
	panic("atomic planning must not split schema and fields")
}
func (p *atomicQuestionCatalog) PublishedSchema(_ context.Context, c jsonprofile.Collection) (Schema, error) {
	return p.questionPorts.Schema(context.Background(), c, nil)
}
func (p *atomicQuestionCatalog) Fields(context.Context, jsonprofile.Collection, FieldSearch) (FieldPage, error) {
	panic("atomic planning must not split schema and fields")
}
func (p *atomicQuestionCatalog) CurrentSchemaFields(_ context.Context, c jsonprofile.Collection, limit int) (Schema, FieldPage, error) {
	p.reads++
	if c.TenantID != "tenant" || limit != 64 {
		return Schema{}, FieldPage{}, ErrInvalid
	}
	header, _ := p.questionPorts.Schema(context.Background(), c, nil)
	return header, p.page, nil
}

func TestQuestionHydrationUsesAtomicCurrentSchemaFields(t *testing.T) {
	base, id := questionFixture(t)
	catalog := &atomicQuestionCatalog{questionPorts: base}
	calls := 0
	s := questionServer(t, base, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "sum", SumField: id}), nil
	}))
	s.catalog = catalog
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 200 || calls != 1 || base.executions != 1 || catalog.reads != 1 {
		t.Fatal(w.Code, w.Body.String(), calls, base.executions, catalog.reads)
	}
}

func (p *publishedQuestionCatalog) Schema(context.Context, jsonprofile.Collection, []After) (Schema, error) {
	panic("planning must not consult data readiness")
}
func (p *publishedQuestionCatalog) PublishedSchema(_ context.Context, c jsonprofile.Collection) (Schema, error) {
	p.reads++
	return p.questionPorts.Schema(context.Background(), c, nil)
}

func TestQuestionPublishedMetadataPortBypassesDataReadiness(t *testing.T) {
	base, id := questionFixture(t)
	catalog := &publishedQuestionCatalog{questionPorts: base}
	calls := 0
	s := questionServer(t, base, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "sum", SumField: id}), nil
	}))
	s.catalog = catalog
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 200 || calls != 1 || base.executions != 1 || catalog.reads == 0 {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
	bound := discoveryCatalog{Catalog: catalog, generations: map[string]int64{"things": 7}}
	if g, err := bound.PublishedSchema(context.Background(), jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}); err != nil || g.State != "ready" {
		t.Fatal("discovery hid published port", g, err)
	}
}

type schemaChangingExecutor struct {
	*questionPorts
	attempts int
	failure  error
}

func (e *schemaChangingExecutor) Execute(ctx context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	e.attempts++
	if e.attempts == 1 {
		return Result{}, e.failure
	}
	return e.questionPorts.Execute(ctx, c, q)
}

type planningExecutor struct {
	*schemaChangingExecutor
	t                      *testing.T
	opened, pinned, closed int
}

func (e *planningExecutor) NewQuestionRead(tenant string) QuestionRead {
	if tenant != "tenant" {
		e.t.Fatal("wrong planning tenant", tenant)
	}
	e.opened++
	return e
}

func (e *planningExecutor) Pin(_ context.Context, names []string) error {
	if len(names) != 1 || names[0] != "things" || e.closed != 0 {
		e.t.Fatal("invalid planning scope", names, e.closed)
	}
	e.pinned++
	return nil
}

func (e *planningExecutor) Close() error {
	e.closed++
	return nil
}

func (e *planningExecutor) Execute(ctx context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	if CurrentQuestionRead(ctx) != e || e.closed != 0 {
		e.t.Fatal("lost planning scope before execution")
	}
	return e.schemaChangingExecutor.Execute(ctx, c, q)
}

func TestQuestionExecutionSchemaFailureReplansOnce(t *testing.T) {
	for _, failure := range []error{ErrSchemaChanged, ErrNotReady, ErrVisibility} {
		t.Run(failure.Error(), func(t *testing.T) {
			base, id := questionFixture(t)
			calls := 0
			executor := &planningExecutor{schemaChangingExecutor: &schemaChangingExecutor{questionPorts: base, failure: failure}, t: t}
			s := questionServer(t, base, proposalFunc(func(ctx context.Context, _ string, _ []byte, _ map[string]any) ([]byte, error) {
				calls++
				if CurrentQuestionRead(ctx) != executor || executor.pinned != calls {
					t.Fatal("planner called before capture", calls, executor.pinned)
				}
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "sum", SumField: id}), nil
			}))
			s.executor = executor
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			if executor.opened != 1 || executor.closed != 1 {
				t.Fatal("expected one read across attempts", executor.opened, executor.closed)
			}
			if errors.Is(failure, ErrSchemaChanged) {
				if w.Code != 200 || calls != 2 || executor.attempts != 2 || !strings.Contains(w.Body.String(), `"status":"answered"`) {
					t.Fatal(w.Code, w.Body.String(), calls, executor.attempts)
				}
			} else if w.Code != 409 || calls != 1 || executor.attempts != 1 {
				t.Fatal("non-schema failure retried", w.Code, w.Body.String(), calls, executor.attempts)
			}
		})
	}
}
