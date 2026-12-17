package lakerecords

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const QueryProcessOwnerEnv = "LAKE_QUERY_PROCESS_OWNER"

// QueryProcess owns a directly supervised local embedded-engine worker. The
// worker must not delegate IO to remote engines or arbitrary descendants. Guarded
// MaintenanceCommand descendants inherit its lifetime; direct Wait alone never
// retires them. Without a guard, no descendants are supported. This is a lifecycle
// primitive, not a transport/service. The caller must not Start/Wait cmd itself.
type QueryProcess struct {
	a      *Admission
	owner  string
	cmd    *exec.Cmd
	exited chan struct{}
	done   chan struct{}
	err    error
	guard  *queryProcessLock
}

// StartQueryProcess persists ownership before launching. Cancellation kills and
// reaps the child before retirement. An unknown creation outcome never launches
// a child. A non-nil handle may accompany an error so Reconcile can retry cleanup.
// Optional QueryProcessGuard enables automatic same-kernel supervisor-loss
// recovery. Provision/run its bounded recovery loop in the owning Go runtime.
func (a *Admission) StartQueryProcess(ctx context.Context, cmd *exec.Cmd, guards ...*QueryProcessGuard) (*QueryProcess, error) {
	if cmd == nil || cmd.Process != nil || len(guards) > 1 || len(cmd.ExtraFiles) > 32 {
		return nil, ErrEvidence
	}
	owner, err := protectionToken()
	if err != nil {
		return nil, err
	}
	p := &QueryProcess{a: a, owner: owner, cmd: cmd, exited: make(chan struct{}), done: make(chan struct{})}
	var binding *queryGuardBinding
	if len(guards) == 1 {
		if guards[0] == nil {
			return nil, ErrEvidence
		}
		p.guard, err = guards[0].create(a.namespace, owner)
		if err != nil {
			return nil, err
		}
		binding = &p.guard.binding
	}
	work, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = a.createGuardedQueryOwner(work, owner, binding)
	cancel()
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		// Preserve explicitly configured environment; overwrite only our private
		// identity, never trust a caller-provided or inherited old owner.
		env := cmd.Environ()
		cmd.Env = nil
		for _, item := range env {
			if !strings.HasPrefix(item, QueryProcessOwnerEnv+"=") && !strings.HasPrefix(item, queryProcessGuardFDEnv+"=") {
				cmd.Env = append(cmd.Env, item)
			}
		}
		cmd.Env = append(cmd.Env, QueryProcessOwnerEnv+"="+owner)
		if p.guard != nil {
			cmd.Env = append(cmd.Env, queryProcessGuardFDEnv+"="+strconv.Itoa(3+len(cmd.ExtraFiles)))
			cmd.ExtraFiles = append(cmd.ExtraFiles, p.guard.file)
		}
		err = cmd.Start()
	}
	if err != nil {
		close(p.exited) // No process started; there can be no payload reader.
		p.err = errors.Join(err, p.reconcileBackground())
		close(p.done)
		return p, p.err
	}
	go func() {
		waited := make(chan error, 1)
		go func() { waited <- cmd.Wait() }()
		select {
		case err = <-waited:
		case <-ctx.Done():
			_ = cmd.Process.Kill()
			err = errors.Join(ctx.Err(), <-waited)
		}
		// Wait returned after this exact child terminated. Kill success alone,
		// context expiry, PID absence or a control connection loss is not proof.
		if cmd.ProcessState == nil {
			p.err = errors.Join(err, ErrEvidence)
			close(p.done)
			return // An OS wait failure is not confirmed process exit.
		}
		close(p.exited)
		p.err = errors.Join(err, p.reconcileBackground())
		close(p.done)
	}()
	return p, nil
}

func (p *QueryProcess) Wait() error {
	<-p.done
	return p.err
}

// Reconcile retries an unknown retirement only after confirmed exit. It cannot
// force-release a live process. Without an inherited guard, losing this handle
// still retains protection. With one, QueryProcessGuard.Run can prove quiescence
// after supervisor loss without this handle or a PID lookup.
func (p *QueryProcess) Reconcile(ctx context.Context) error {
	select {
	case <-p.exited:
	default:
		return ErrConflict
	}
	work, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if p.guard != nil {
		// Direct-child exit is insufficient when maintenance inherited the lock.
		// Drop our reference, then prove all holders exited using the ORIGINAL file.
		if err := p.guard.finish(false); err != nil {
			return err
		}
		g := p.guard.directory
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.dir == nil {
			return ErrEvidence
		}
		busy, _, err := g.recoverOwner(work, p.a, p.owner, &p.guard.binding)
		if busy {
			return ErrConflict
		}
		if errors.Is(err, os.ErrNotExist) {
			var exists bool
			e := p.a.control.QueryRowContext(work, `SELECT EXISTS(SELECT 1 FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2)`, p.a.namespace, p.owner).Scan(&exists)
			if e == nil && !exists {
				return nil
			}
			err = errors.Join(err, e)
		}
		return err
	}
	return p.a.retireQueryOwner(work, p.owner)
}

func (p *QueryProcess) reconcileBackground() error {
	return p.Reconcile(context.Background())
}
