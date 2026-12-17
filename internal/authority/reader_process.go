package authority

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

var ErrReaderRelease = errors.New("reader registration release failed")

func (g *ReaderGuard) releaseProcessRegistration(token string) error {
	if err := g.release(token); err != nil {
		return errors.Join(ErrReaderRelease, err)
	}
	return nil
}

// ReaderProcess is trusted server configuration, never model-supplied execution.
// The child must own its native engine and MUST NOT spawn other data-reading
// processes. All native threads die with the direct child. No shell is added.
// Output writers must be bounded and nonblocking; these are not result budgets.
type ReaderProcess struct {
	Path           string
	Args, Env      []string
	Stdin          io.Reader // Must be finite and nonblocking; nil supplies no input.
	Stdout, Stderr io.Writer
}

// RunProcess registers before launch and autonomously kills/reaps on cancellation,
// hard lifetime, missing registration or metadata failure. Expiry is a kill trigger,
// never evidence of exit. A paused/lost supervisor leaves a durable blocker.
func (g *ReaderGuard) RunProcess(ctx context.Context, tenant string, spec ReaderProcess) error {
	if !filepath.IsAbs(spec.Path) {
		return ErrInvalid
	}
	work, cancel := context.WithTimeout(ctx, g.cfg.Lifetime)
	defer cancel()
	token, err := g.reserve(work, tenant)
	if err != nil {
		return err
	}
	if err = work.Err(); err != nil {
		return errors.Join(err, g.releaseProcessRegistration(token))
	}
	cmd := exec.Command(spec.Path, spec.Args...)
	// A trusted dedicated worker validates this committed admission before it
	// opens a lake. Replace caller/inherited duplicates; never log this token.
	baseEnv := spec.Env
	if baseEnv == nil {
		baseEnv = os.Environ()
	}
	for _, entry := range baseEnv {
		if !strings.HasPrefix(entry, "JSON_STORAGE_READER_TOKEN=") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "JSON_STORAGE_READER_TOKEN="+token)
	cmd.Stdin = spec.Stdin
	cmd.Stdout = spec.Stdout
	cmd.Stderr = spec.Stderr
	cmd.WaitDelay = g.cfg.MetadataTimeout
	if err = cmd.Start(); err != nil {
		if cmd.Process != nil {
			return errors.Join(err, ErrInvariant)
		} // uncertain launch: retain registration
		return errors.Join(err, g.releaseProcessRegistration(token))
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	ticker := time.NewTicker(g.cfg.PollInterval)
	defer ticker.Stop()
	var cause, waitErr error
running:
	for {
		select {
		case waitErr = <-done:
			break running
		case <-work.Done():
			cause = work.Err()
			break running
		case <-ticker.C:
			if cause = g.alive(work, token); cause != nil {
				break running
			}
		}
	}
	if cause != nil {
		// Kill errors do not justify release; Wait must still confirm termination.
		_ = cmd.Process.Kill()
		waitErr = <-done
	}
	if cmd.ProcessState == nil {
		return errors.Join(cause, waitErr, ErrInvariant)
	}
	return errors.Join(cause, waitErr, g.releaseProcessRegistration(token))
}
