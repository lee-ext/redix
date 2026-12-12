package redix

import (
	"context"
	"fmt"
	"io"
	"reflect"
)

type _PipeAPI struct{}

// Pipe builds command batches.
var Pipe _PipeAPI

// PipeCmd is a command builder that can be added to a batch.
type PipeCmd interface {
	rawCmd() _Command
}

// prepared marks builders that do not allocate when rawCmd is called again.
func (CmdRaw) prepared()          {}
func (_TypedCmd[R, C]) prepared() {}
func (CmdSet) prepared()          {}

// Pipeline holds an ordered batch of Redis commands.
type Pipeline struct {
	cmds    []PipeCmd
	err     error
	sendErr error
}

// Batch captures the commands and options. Keep mutable argument values stable
// while the batch is sent.
func (_PipeAPI) Batch(cmds ...PipeCmd) Pipeline {
	p := Pipeline{cmds: make([]PipeCmd, len(cmds))}
	for i, cmd := range cmds {
		value := reflect.ValueOf(cmd)
		if cmd == nil || (value.Kind() == reflect.Pointer && value.IsNil()) {
			return Pipeline{err: fmt.Errorf("redix: pipe command %d: nil command", i+1)}
		}
		q := cmd.rawCmd()
		if q.cmd == "" {
			return Pipeline{err: fmt.Errorf("redix: pipe command %d: empty command", i+1)}
		}
		if err := q.sendError(); err != nil && p.sendErr == nil {
			p.sendErr = fmt.Errorf("redix: pipe command %d (%s): %w", i+1, q.cmd, err)
		}
		// Immutable builder values are already captured by their interfaces.
		// Snapshot pointers and external wrappers (which may embed pointers).
		// For other builders assemble the argument list only once.
		if _, ok := cmd.(interface{ prepared() }); ok && value.Type().PkgPath() == reflect.TypeFor[CmdRaw]().PkgPath() {
			p.cmds[i] = cmd
		} else {
			p.cmds[i] = q
		}
	}
	return p
}

// Send writes and flushes the batch on conn.
func (p Pipeline) Send(conn Conn) (*PipeReceiver, error) {
	return p.SendWithCtx(baseCtx(), conn)
}

// SendWithCtx writes and flushes the batch, then uses ctx to receive replies.
// A send error may leave earlier commands executed by the server. An interrupted
// batch discards its connection once commands have been buffered.
func (p Pipeline) SendWithCtx(ctx context.Context, conn Conn) (*PipeReceiver, error) {
	if p.err != nil {
		return nil, p.err
	}
	if conn == nil {
		return nil, _ErrNoConn
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if p.sendErr != nil {
		return nil, p.sendErr
	}
	for i, item := range p.cmds {
		cmd := item.rawCmd()
		if err := conn.sendWithCtx(ctx, cmd); err != nil {
			if i > 0 {
				conn.abort(err)
			}
			return nil, fmt.Errorf("redix: pipe command %d (%s): %w", i+1, cmd.cmd, err)
		}
	}
	if len(p.cmds) > 0 {
		if err := conn.flushWithCtx(ctx); err != nil {
			conn.abort(err)
			return nil, err
		}
	}
	return &PipeReceiver{conn: conn, ctx: ctx, remaining: len(p.cmds)}, nil
}

// PipeReceiver reads one batch on a borrowed connection. Read every reply
// before using the connection for another command, or close the connection.
type PipeReceiver struct {
	conn      Conn
	ctx       context.Context
	remaining int
}

// Remaining reports the number of replies still to be read.
func (p *PipeReceiver) Remaining() int { return p.remaining }

// Receive returns the next reply. Redis errors still consume one reply.
// A transport error terminates the batch. An exhausted batch returns io.EOF.
func (p *PipeReceiver) Receive() *BaseRes {
	if p.remaining == 0 {
		return receivedRes(Value{}, io.EOF)
	}
	for {
		data, err := p.conn.receiveWithCtx(p.ctx)
		if !data.isCmdReply() {
			continue
		}
		reply := receivedRes(data, err)
		if err := reply.Err(); err != nil && !isServerError(err) {
			p.remaining = 0
			p.conn.abort(err)
		} else {
			p.remaining--
		}
		return reply
	}
}
