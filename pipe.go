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
	rawCmd() CmdRaw
}

// Pipeline holds an ordered batch of Redis commands.
type Pipeline struct {
	cmds []CmdRaw
	err  error
}

// Batch captures the commands and options. Keep mutable argument values stable
// while the batch is sent.
func (_PipeAPI) Batch(cmds ...PipeCmd) Pipeline {
	raw := make([]CmdRaw, len(cmds))
	for i, cmd := range cmds {
		value := reflect.ValueOf(cmd)
		if cmd == nil || (value.Kind() == reflect.Pointer && value.IsNil()) {
			return Pipeline{err: fmt.Errorf("redix: pipe command %d: nil command", i+1)}
		}
		raw[i] = cmd.rawCmd()
		if raw[i].cmd == "" {
			return Pipeline{err: fmt.Errorf("redix: pipe command %d: empty command", i+1)}
		}
	}
	return Pipeline{cmds: raw}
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

	for i, cmd := range p.cmds {
		if err := checkCmd(cmd.cmd); err != nil {
			return nil, fmt.Errorf("redix: pipe command %d (%s): %w", i+1, cmd.cmd, err)
		}
	}
	for i, cmd := range p.cmds {
		if err := conn.sendWithCtx(ctx, cmd.cmd, cmd.args...); err != nil {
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
