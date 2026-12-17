package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

type querySourceCheck struct {
	text               string
	args               []any
	reportsIncomplete  bool
	requiresIncomplete bool
	stage              bool
}

var queryParameter = regexp.MustCompile(`\$([0-9]+)`)

// Compiler-owned SQL only: values and field names always stay in parameters.
func bindQueryStatement(statement string, parameters []any) (querySourceCheck, error) {
	indexes := map[int]int{}
	args := []any{}
	valid := true
	statement = queryParameter.ReplaceAllStringFunc(statement, func(token string) string {
		old, err := strconv.Atoi(token[1:])
		if err != nil || old < 1 || old > len(parameters) {
			valid = false
			return token
		}
		n, ok := indexes[old]
		if !ok {
			args = append(args, parameters[old-1])
			n = len(args)
			indexes[old] = n
		}
		return "$" + strconv.Itoa(n)
	})
	if !valid {
		return querySourceCheck{}, ErrQueryPlan
	}
	return querySourceCheck{text: statement, args: args}, nil
}

// Source checks run sequentially on the same protected immutable snapshots as
// execution. Compatible scalar guards share an aggregate, but native incomplete
// path/type branches remain separate to release intermediates before matching.
// Nothing is sampled and no generation catch-up is needed.
func (q *querySQL) sourceChecks(ctes, checks []string) (string, error) {
	if q.sourceCheckArg == 0 {
		q.param(int64(0))
		q.sourceCheckArg = len(q.args)
	}
	for _, check := range checks {
		statement := "WITH " + strings.Join(ctes, ",\n") + " " + check
		// Each statement binds only its own parameters, including when later
		// predicate/page compilation adds more parameters to the main statement.
		bound, err := bindQueryStatement(statement, q.args)
		if err != nil {
			return "", err
		}
		q.checks = append(q.checks, bound)
	}
	return "SELECT $" + strconv.Itoa(q.sourceCheckArg) + " blocked", nil
}

func (q querySQL) checkSources(ctx context.Context, db *sql.DB) (querySQL, error) {
	if q.recordIntegrityText != "" || q.subtreeProjected {
		if err := ensureQueryRawDigest(ctx, db); err != nil {
			return q, err
		}
	}
	if len(q.stagedSources) > 0 || q.narrowWideRaw {
		if err := ensureQueryStager(ctx, db); err != nil {
			return q, err
		}
	}
	if q.validateRawPayload {
		if err := ensureQueryRawValidator(ctx, db); err != nil {
			return q, err
		}
	}
	if q.validateContracts {
		if err := ensureQueryContractValidator(ctx, db); err != nil {
			return q, err
		}
	}
	var schemaChanged bool
	incomplete := int64(-1)
	for i, check := range q.checks {
		if check.stage {
			incomplete = -1
			end := queryPhase(ctx, "source_stage", i)
			err := executeQueryStage(ctx, db, check)
			end()
			if err != nil {
				return q, fmt.Errorf("lake source stage %d: %w", i, err)
			}
			continue
		}
		// Only the immediately preceding, successful full-source guard can
		// prove this conditional scan empty. No state crosses calls/sources.
		if check.requiresIncomplete {
			if incomplete < 0 {
				return q, ErrEvidence
			}
			if incomplete == 0 {
				incomplete = -1
				continue
			}
		}
		incomplete = -1
		var blocked int64
		end := queryPhase(ctx, "source_check", i)
		var err error
		if check.reportsIncomplete {
			err = db.QueryRowContext(ctx, check.text, check.args...).Scan(&blocked, &incomplete)
		} else {
			err = db.QueryRowContext(ctx, check.text, check.args...).Scan(&blocked)
		}
		end()
		if err != nil {
			return q, fmt.Errorf("lake source check %d: %w", i, err)
		}
		if blocked > 0 {
			return q, ErrQueryCoverage
		}
		if blocked < -1 {
			return q, ErrEvidence
		}
		if check.reportsIncomplete && incomplete < 0 {
			return q, ErrEvidence
		}
		schemaChanged = schemaChanged || blocked == -1
	}
	if q.sourceCheckArg > 0 {
		q.args = append([]any(nil), q.args...)
		value := int64(0)
		if schemaChanged {
			value = -1
		}
		q.args[q.sourceCheckArg-1] = value
	}
	// Type drift remains a coverage sentinel in the main statement, so a later
	// projected-source integrity failure still takes precedence over a retry.
	q.checks = nil
	return q, nil
}
