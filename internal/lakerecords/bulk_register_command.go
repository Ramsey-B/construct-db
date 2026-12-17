package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

type bulkRegisterRequest struct {
	Table            string                 `json:"table"`
	Operation        string                 `json:"operation"`
	Mode             string                 `json:"mode,omitempty"`
	IdempotencyKey   string                 `json:"idempotency_key,omitempty"`
	ExpectedUUID     string                 `json:"expected_uuid"`
	ExpectedSnapshot int64                  `json:"expected_snapshot"`
	Files            []BulkRegistrationFile `json:"files"`
	Removed          []string               `json:"removed,omitempty"`
	Bootstrap        bool                   `json:"bootstrap,omitempty"`
}

type bulkRegisterResult struct {
	Before, After int64
	Replay        bool
	Paths         []string
}

func validBulkRegisterResult(result bulkRegisterResult, expected int64) bool {
	return result.After > 0 && (!result.Replay && result.Before == expected || result.Replay && result.Before > 0)
}

func validBulkReplaceResult(result bulkRegisterResult, expected int64) bool {
	return result.After > 0 && (!result.Replay && result.Before == expected || result.Replay && result.Before == result.After)
}

func validBulkExistingPageResult(result bulkRegisterResult, expected int64) bool {
	return result.After > 0 && result.After != expected &&
		(!result.Replay && result.Before == expected || result.Replay && result.Before == result.After)
}

// NewBulkRegisterCommand adapts the separately pinned Iceberg-Go maintenance
// module to the Store registration port. The root module keeps no Iceberg
// manifest dependency, and the child receives only trusted storage settings
// plus immutable local file identities.
func NewBulkRegisterCommand(c MaintenanceCommandConfig) (RegisterBulkFiles, error) {
	return newBulkRegisterCommand(c, "append")
}

// NewBulkReplaceCommand returns the same narrow file-registration port with
// whole-table replacement semantics. It is reserved for immutable, single-owner
// derived tables such as a tenant membership projection.
func NewBulkReplaceCommand(c MaintenanceCommandConfig) (RegisterBulkFiles, error) {
	return newBulkRegisterCommand(c, "replace_all")
}

// NewBulkExistingPageCommand registers at most 128 exact, already bucket-backed
// objects without copying them or enumerating the table's previous data files.
// The caller owns disjoint pages, immutable object receipts and expected-head
// reconciliation. It must retain those objects through unknown outcomes; this
// adapter alone does not authorize publication or garbage collection.
func NewBulkExistingPageCommand(c MaintenanceCommandConfig) (RegisterPreparedFiles, error) {
	run, err := newBulkRegisterRunner(c, "existing_page")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, table string, expected TableSnapshot, operation, idempotencyKey string, files []BulkRegistrationFile) error {
		return run(ctx, table, expected, operation, idempotencyKey, files)
	}, nil
}

func newBulkRegisterCommand(c MaintenanceCommandConfig, mode string) (RegisterBulkFiles, error) {
	run, err := newBulkRegisterRunner(c, mode)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, table string, expected TableSnapshot, operation string, files []BulkRegistrationFile) error {
		return run(ctx, table, expected, operation, "", files)
	}, nil
}

func newBulkRegisterRunner(c MaintenanceCommandConfig, mode string) (func(context.Context, string, TableSnapshot, string, string, []BulkRegistrationFile) error, error) {
	if c.Binary == "" || c.Catalog == "" || c.Warehouse == "" || !identifier.MatchString(c.Namespace) {
		return nil, ErrEvidence
	}
	if mode != "append" && mode != "replace_all" && mode != "existing_page" {
		return nil, ErrEvidence
	}
	return func(ctx context.Context, table string, expected TableSnapshot, operation, idempotencyKey string, files []BulkRegistrationFile) error {
		if !identifier.MatchString(table) || len(expected.TableUUID) != 36 || expected.SnapshotID < 0 || operation == "" || len(files) == 0 || len(files) > 4096 {
			return ErrEvidence
		}
		if mode == "existing_page" && len(files) > 128 {
			return ErrEvidence
		}
		request := bulkRegisterRequest{Table: table, Operation: operation, Mode: mode, IdempotencyKey: idempotencyKey, ExpectedUUID: expected.TableUUID, ExpectedSnapshot: expected.SnapshotID, Files: files}
		result, err := runBulkRegisterRequest(ctx, c, request)
		if err != nil {
			return err
		}
		valid := validBulkRegisterResult(result, expected.SnapshotID)
		if mode == "replace_all" {
			valid = validBulkReplaceResult(result, expected.SnapshotID)
		} else if mode == "existing_page" {
			valid = validBulkExistingPageResult(result, expected.SnapshotID)
		}
		if !valid {
			return errors.New("bulk registrar returned invalid evidence")
		}
		return nil
	}, nil
}

func runBulkRegisterRequest(ctx context.Context, c MaintenanceCommandConfig, request bulkRegisterRequest) (bulkRegisterResult, error) {
	wire, err := json.Marshal(request)
	if err != nil || len(wire) > 8<<20 {
		return bulkRegisterResult{}, ErrEvidence
	}
	cmd := exec.CommandContext(ctx, c.Binary, "-register-bulk", "-catalog", c.Catalog, "-warehouse", c.Warehouse, "-namespace", c.Namespace)
	cmd.Env = append([]string(nil), c.Env...)
	if err = inheritMutationGuard(cmd); err != nil {
		return bulkRegisterResult{}, err
	}
	cmd.Stdin = bytes.NewReader(wire)
	stdout, stderr := &maintenanceOutput{limit: 1 << 20}, &maintenanceOutput{limit: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err = cmd.Run(); err != nil {
		return bulkRegisterResult{}, fmt.Errorf("bulk registration unresolved: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var result bulkRegisterResult
	if json.Unmarshal(stdout.Bytes(), &result) != nil {
		return bulkRegisterResult{}, errors.New("bulk registrar returned invalid evidence")
	}
	return result, nil
}

// RegisterOwnedMembershipFiles commits an already durable file replacement and
// returns its exact native snapshot, including recovery after reply loss.
type RegisterOwnedMembershipFiles func(context.Context, bulkRegisterRequest) (int64, error)

func NewOwnedMembershipCommand(c MaintenanceCommandConfig) (RegisterOwnedMembershipFiles, error) {
	if c.Binary == "" || c.Catalog == "" || c.Warehouse == "" || !identifier.MatchString(c.Namespace) {
		return nil, ErrEvidence
	}
	return func(ctx context.Context, q bulkRegisterRequest) (int64, error) {
		if q.Mode != "replace_owned" || !identifier.MatchString(q.Table) || len(q.ExpectedUUID) != 36 || q.ExpectedSnapshot < 0 || !membershipProjectionGeneration.MatchString(q.Operation) || len(q.Files) == 0 && len(q.Removed) == 0 || len(q.Files) > 4096 || len(q.Removed) > 4096 {
			return 0, ErrEvidence
		}
		result, err := runBulkRegisterRequest(ctx, c, q)
		if err != nil {
			return 0, err
		}
		if !validBulkExistingPageResult(result, q.ExpectedSnapshot) || len(result.Paths) != len(q.Files) {
			return 0, ErrEvidence
		}
		for i, p := range result.Paths {
			if p != q.Files[i].Source {
				return 0, ErrEvidence
			}
		}
		return result.After, nil
	}, nil
}
