package redix

import (
	"context"
	"fmt"
	"io"
	"reflect"
)

// PipeAPI builds command batches.
type PipeAPI struct{}

// Pipe builds command batches.
var Pipe PipeAPI

// PipeCmd is a command builder accepted by Pipe.Batch and Tx.Batch.
type PipeCmd = _CmdArgs

// prepared marks builders that do not allocate when rawCmd is called again.
func (CmdRaw) prepared()          {}
func (_EvalCmd) prepared()        {}
func (_TypedCmd[R, A]) prepared() {}
func (CmdSet) prepared()          {}

// Pipeline holds an ordered batch of Redis commands.
type Pipeline struct {
	cmds    []PipeCmd
	err     error
	sendErr error
}

// Batch captures the commands and options. Keep mutable argument values stable
// while the batch is sent.
func (PipeAPI) Batch(cmds ...PipeCmd) Pipeline {
	return newPipeline(cmds, false)
}

// Capture both kinds of batch in a single slice. Keep error positions relative
// to the caller's commands, excluding the transaction framing.
func newPipeline(cmds []PipeCmd, tx bool) Pipeline {
	kind, n := "pipe", len(cmds)
	if tx {
		kind, n = "tx", n+2
	}
	p := Pipeline{cmds: make([]PipeCmd, n)}
	dst := p.cmds
	if tx {
		dst[0], dst[n-1] = Cmd.Multi(), Cmd.TxExec()
		dst = dst[1 : n-1]
	}
	for i, cmd := range cmds {
		value := reflect.ValueOf(cmd)
		if cmd == nil || (value.Kind() == reflect.Pointer && value.IsNil()) {
			return Pipeline{err: fmt.Errorf("redix: %s command %d: nil command", kind, i+1)}
		}
		q := cmd.rawCmd()
		if q.cmd == "" {
			return Pipeline{err: fmt.Errorf("redix: %s command %d: empty command", kind, i+1)}
		}
		if err := q.sendError(); err != nil && p.sendErr == nil {
			p.sendErr = fmt.Errorf("redix: %s command %d (%s): %w", kind, i+1, q.cmd, err)
		}
		// Immutable builder values are already captured by their interfaces.
		// Snapshot pointers and external wrappers (which may embed pointers).
		// For other builders assemble the argument list only once.
		if _, ok := cmd.(interface{ prepared() }); ok && value.Type().PkgPath() == reflect.TypeFor[CmdRaw]().PkgPath() {
			dst[i] = cmd
		} else {
			dst[i] = q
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
	if ctx == nil {
		ctx = baseCtx()
	}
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
	return p.send(ctx, conn, false)
}

// Exec borrows a connection from ex, writes and flushes the batch, and collects
// all replies in order. Individual Redis command errors are stored in their
// corresponding BaseRes entries; a non-nil error reports validation, routing,
// cancellation, or transport failure. On a Cluster, all routable keys in the
// batch must share a hash slot.
func (p Pipeline) Exec(ex Executor) ([]BaseRes, error) {
	return p.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx is like Exec with cancellation and deadline support.
func (p Pipeline) ExecWithCtx(ctx context.Context, ex Executor) ([]BaseRes, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.err != nil {
		return nil, p.err
	}
	if p.sendErr != nil {
		return nil, p.sendErr
	}
	if ex == nil {
		return nil, _ErrNoConn
	}
	if _, isConn := ex.(Conn); !isConn {
		for i, item := range p.cmds {
			q := item.rawCmd()
			q.resolveClient()
			if q.info.Set|q.info.Clear != 0 {
				return nil, fmt.Errorf("redix: pipe command %d (%s): %w", i+1, q.cmd, _ErrNeedsConn)
			}
		}
	}
	if len(p.cmds) == 0 {
		return []BaseRes{}, nil
	}
	conn, release, err := ex.connForExec(ctx)
	if err != nil {
		return nil, err
	}
	if release {
		defer conn.CloseQuiet()
	}
	if cluster, ok := conn.(*_ClusterConn); ok {
		slot := -1
		for _, item := range p.cmds {
			q := item.rawCmd()
			s := q.slot()
			if s < 0 {
				continue
			}
			if slot >= 0 && slot != s {
				return nil, Error("CROSSSLOT pipeline keys must share a hash slot")
			}
			slot = s
		}
		if _, _, err := cluster.bind(ctx, slot); err != nil {
			return nil, err
		}
	}
	run := func(ctx context.Context) ([]BaseRes, error) {
		recv, err := p.send(ctx, conn, false)
		if err != nil {
			return nil, err
		}
		results := make([]BaseRes, 0, len(p.cmds))
		for recv.Remaining() > 0 {
			res := recv.Receive()
			results = append(results, res)
			if err := res.Err(); err != nil && !isServerError(err) {
				return results, err
			}
		}
		return results, nil
	}
	if hook, addr := connHook(conn); hook != nil {
		var results []BaseRes
		err := hook(func(ctx context.Context, _ HookInfo) error {
			var runErr error
			results, runErr = run(ctx)
			return runErr
		})(ctx, HookInfo{Addr: addr, Cmd: "PIPELINE"})
		return results, err
	}
	return run(ctx)
}

// send runs after validation. A transaction includes MULTI and EXEC in cmds.
func (p Pipeline) send(ctx context.Context, conn Conn, tx bool) (*PipeReceiver, error) {
	for i, item := range p.cmds {
		cmd := item.rawCmd()
		if err := conn.sendWithCtx(ctx, cmd); err != nil {
			if i > 0 {
				conn.abort(err)
			}
			if tx {
				if i == 0 || i == len(p.cmds)-1 {
					return nil, fmt.Errorf("redix: tx %s: %w", cmd.cmd, err)
				}
				return nil, fmt.Errorf("redix: tx command %d (%s): %w", i, cmd.cmd, err)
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
func (p *PipeReceiver) Receive() BaseRes {
	return p.receive()
}

// Return by value so the intermediate QUEUED replies can stay on the stack.
func (p *PipeReceiver) receive() BaseRes {
	if p.remaining == 0 {
		return newBaseRes(Value{}, io.EOF)
	}
	for {
		data, err := p.conn.receiveWithCtx(p.ctx)
		if !data.isCmdReply() {
			continue
		}
		reply := newBaseRes(data, err)
		if err := reply.Err(); err != nil && !isServerError(err) {
			p.remaining = 0
			p.conn.abort(err)
		} else {
			p.remaining--
		}
		return reply
	}
}
