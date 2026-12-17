package lakerecords

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"
)

// Deliberately tiny private wire protocol, mirrored by the isolated compactor
// module. No credentials, arbitrary CLI args, paths, SQL or budgets on the wire.
type maintenanceFrame struct {
	Version                      int
	ID                           uint64
	Deadline                     int64
	Table, Operation, UUID, Kind string
	Snapshot                     int64
	Spec                         int
	Bucket                       int32
	DataLayout                   string `json:",omitempty"`
	Replay                       bool   `json:",omitempty"`
	LegacyRecovery               bool   `json:",omitempty"`
}
type maintenanceReply struct {
	Request   maintenanceFrame
	Commit    bool
	OK        bool
	Error     string
	ErrorCode string          `json:",omitempty"`
	Result    json.RawMessage `json:",omitempty"`
	Prepared  string          `json:",omitempty"`
}
type maintenanceSession struct {
	cmd    *exec.Cmd
	input  io.WriteCloser
	output *bufio.Reader
	done   chan error
	permit bool
}

func (s *maintenanceSession) stop() {
	_ = s.input.Close()
	_ = s.cmd.Process.Kill()
	<-s.done
}

// Close waits for any bounded attempt, kills/reaps the child, and is idempotent.
func (m *MaintenanceCommand) Close() error {
	m.gate <- struct{}{}
	defer func() { <-m.gate }()
	m.closed = true
	if m.session != nil {
		m.session.stop()
		m.session = nil
	}
	return nil
}

func (m *MaintenanceCommand) startSession(permit bool) error {
	args := []string{"-serve", "-catalog", m.c.Catalog, "-warehouse", m.c.Warehouse, "-namespace", m.c.Namespace}
	if permit {
		// An older executable must reject the invocation before it can write.
		args = append(args, "-commit-permit")
	}
	cmd := exec.Command(m.c.Binary, args...)
	cmd.Env = append([]string(nil), m.c.Env...)
	if err := inheritMutationGuard(cmd); err != nil {
		return err
	}
	input, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		input.Close()
		return err
	}
	cmd.Stderr = &maintenanceOutput{limit: 4096}
	if err = cmd.Start(); err != nil {
		input.Close()
		output.Close()
		return err
	}
	s := &maintenanceSession{cmd: cmd, input: input, output: bufio.NewReaderSize(output, 1<<20), done: make(chan error, 1), permit: permit}
	go func() { s.done <- cmd.Wait() }()
	m.session = s
	return nil
}

func (m *MaintenanceCommand) exchangeMaintenanceFrame(ctx context.Context, wire []byte) (maintenanceReply, error) {
	s := m.session
	type exchange struct {
		reply maintenanceReply
		err   error
	}
	done := make(chan exchange, 1)
	go func() {
		if _, err := s.input.Write(append(wire, '\n')); err != nil {
			done <- exchange{err: err}
			return
		}
		b, err := s.output.ReadSlice('\n')
		var reply maintenanceReply
		if err == nil && json.Unmarshal(b, &reply) != nil {
			err = ErrEvidence
		}
		done <- exchange{reply: reply, err: err}
	}()
	select {
	case x := <-done:
		return x.reply, x.err
	case <-ctx.Done():
		s.stop()
		m.session = nil
		<-done
		return maintenanceReply{}, ctx.Err()
	}
}

func (m *MaintenanceCommand) executeSession(ctx context.Context, j MaintenanceJob, table string, permit func(context.Context, string) error) (out MaintenanceOutcome, err error) {
	ctx, cancel := context.WithTimeout(ctx, maintenanceAttemptTimeout(j.Spec))
	defer cancel()
	began := time.Now()
	select {
	case m.gate <- struct{}{}:
	case <-ctx.Done():
		return out, ctx.Err()
	}
	defer func() { <-m.gate }()
	if m.closed {
		return out, errors.New("maintenance executor closed")
	}
	if ctx.Err() != nil {
		return out, ctx.Err()
	}
	if m.session != nil && m.session.permit != (permit != nil) {
		m.session.stop()
		m.session = nil
	}
	if m.session == nil {
		if err = m.startSession(permit != nil); err != nil {
			return out, err
		}
	}
	if !m.c.ReuseProcess {
		defer func() {
			if m.session != nil {
				m.session.stop()
				m.session = nil
			}
		}()
	}
	m.sequence++
	deadline, _ := ctx.Deadline()
	req := maintenanceFrame{Version: j.Spec.Version, ID: m.sequence, Deadline: deadline.UnixNano(), Table: table, Operation: j.Operation, UUID: j.Base.TableUUID, Kind: j.Spec.Kind, Snapshot: j.Base.Snapshot, Spec: j.Spec.SpecID, Bucket: j.Spec.Bucket, DataLayout: j.Spec.DataLayout}
	if permit != nil {
		req.Replay = j.prepared != ""
		req.LegacyRecovery = j.recoveringLegacyCommit()
	}
	wire, _ := json.Marshal(req)
	if len(wire)+1 > 16<<10 {
		return out, ErrEvidence
	}
	if req.Replay {
		if !validMaintenanceCommit(j.prepared) || strings.ContainsAny(j.prepared, "\r\n") {
			return out, ErrEvidence
		}
		wire = append(wire, '\n')
		wire = append(wire, j.prepared...)
	}
	reply, err := m.exchangeMaintenanceFrame(ctx, wire)
	var received time.Duration
	if err == nil {
		received = time.Since(began)
	}
	if err == nil && reply.Commit {
		if permit == nil || reply.Request != req || reply.OK || reply.Error != "" || reply.ErrorCode != "" || len(reply.Result) != 0 ||
			!validMaintenanceCommit(reply.Prepared) || req.Replay && reply.Prepared != j.prepared {
			err = ErrEvidence
		} else {
			permitErr := permit(ctx, reply.Prepared)
			discard := permitErr == errMaintenanceNotPrepared && !j.active && !req.Replay && !req.LegacyRecovery
			approval, _ := json.Marshal(struct {
				ID      uint64
				Allow   bool
				Discard bool `json:",omitempty"`
			}{req.ID, permitErr == nil, discard})
			reply, err = m.exchangeMaintenanceFrame(ctx, approval)
			if discard && reply.ErrorCode == "discard_failed" {
				err = errors.Join(err, errors.New("unpublished maintenance output cleanup incomplete"))
			}
			err = errors.Join(permitErr, err)
		}
	}
	if err == nil && (reply.Commit || reply.Prepared != "" || reply.Request != req || len(reply.Result) == 0 || reply.OK == (reply.Error != "")) {
		err = ErrEvidence
	}
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil && !reply.OK {
		if reply.ErrorCode == "base_superseded" {
			err = errMaintenanceBaseSuperseded
		} else {
			err = fmt.Errorf("maintenance unresolved: %s", reply.Error)
		}
	}
	if err == nil {
		scope := ""
		if j.Spec.Version == 1 && j.Spec.Kind == "data" {
			scope = fmt.Sprintf("snapshot=%d;spec=%d;bucket=%d", j.Base.Snapshot, j.Spec.SpecID, j.Spec.Bucket)
		}
		out, err = maintenanceResult(j, reply.Result, scope)
	}
	if err != nil && m.session != nil {
		m.session.stop()
		m.session = nil
	}
	// Only a fully bound frame has attributable job I/O; retain valid failed frames.
	if m.c.Observe != nil {
		var body []byte
		if reply.Request == req {
			body = append([]byte(nil), reply.Result...)
		}
		m.c.Observe(j, body, err)
	}
	if m.c.Timing != nil {
		m.c.Timing(time.Since(began), received)
	}
	return out, err
}
