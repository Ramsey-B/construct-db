//go:build !linux

package lakerecords

import (
	"context"
	"os"
	"os/exec"
)

func inheritMutationGuard(*exec.Cmd) error {
	if os.Getenv(queryProcessGuardFDEnv) != "" {
		return ErrEvidence
	}
	return nil
}

func OpenQueryProcessGuard(string, string) (*QueryProcessGuard, error)      { return nil, ErrEvidence }
func (*QueryProcessGuard) create(string, string) (*queryProcessLock, error) { return nil, ErrEvidence }
func (*QueryProcessGuard) remove(queryGuardBinding) error                   { return ErrEvidence }
func (*QueryProcessGuard) nextGuardFiles(int) ([]string, error)             { return nil, ErrEvidence }
func (*QueryProcessGuard) recoverOwner(context.Context, *Admission, string, *queryGuardBinding) (bool, bool, error) {
	return false, false, ErrEvidence
}
func adoptQueryGuard(string) (*queryGuardBinding, error) {
	if os.Getenv(queryProcessGuardFDEnv) != "" {
		return nil, ErrEvidence
	}
	return nil, nil
}
