package redix

import (
	"context"
	"fmt"
	"io"
	"reflect"
	"sync"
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

var _RedixPkgPath = reflect.TypeFor[CmdRaw]().PkgPath()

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
		dst[0], dst[n-1] = Tx.Multi(), Tx.Exec()
		dst = dst[1 : n-1]
	}
	for i, cmd := range cmds {
		if cmd == nil {
			return Pipeline{err: fmt.Errorf("redix: %s command %d: nil command", kind, i+1)}
		}
		value := reflect.ValueOf(cmd)
		if value.Kind() == reflect.Pointer && value.IsNil() {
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
		if _, ok := cmd.(interface{ prepared() }); ok && value.Type().PkgPath() == _RedixPkgPath {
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
		return nil, ErrNoConn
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
// cancellation, or transport failure. On a Cluster, commands are automatically
// grouped by target node in parallel and individual MOVED/ASK replies are
// retried; single multi-key commands must still stay within one hash slot.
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
		return nil, ErrNoConn
	}
	if _, isConn := ex.(Conn); !isConn {
		for i, item := range p.cmds {
			q := item.rawCmd()
			q.resolveClient()
			if q.info.Set|q.info.Clear != 0 {
				return nil, fmt.Errorf("redix: pipe command %d (%s): %w", i+1, q.cmd, ErrNeedsConn)
			}
		}
	}
	if len(p.cmds) == 0 {
		return []BaseRes{}, nil
	}
	if cluster, readOnly, ok := unwrapClusterExec(ex); ok {
		return p.execCluster(ctx, cluster, readOnly)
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
			var same bool
			slot, same = q.mergeSlot(slot)
			if !same {
				return nil, Error("CROSSSLOT pipeline keys must share a hash slot")
			}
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

func unwrapClusterExec(ex Executor) (*Cluster, bool, bool) {
	switch e := ex.(type) {
	case *Cluster:
		return e, false, true
	case _ClusterReadOnly:
		return e.cluster, true, true
	default:
		return nil, false, false
	}
}

type _PipeGroup struct {
	addr     string
	readOnly bool
	indices  []int
	cmds     []_Command
}

// execCluster validates each command's single-slot constraint, groups commands
// by target cluster node, executes node batches in parallel, and reassembles
// replies in the original batch order.
func (p Pipeline) execCluster(ctx context.Context, cluster *Cluster, readOnly bool) ([]BaseRes, error) {
	if cluster == nil {
		return nil, ErrNoConn
	}
	cluster.mu.RLock()
	err := cluster.err
	cluster.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	prepared := make([]_Command, len(p.cmds))
	slots := make([]int, len(p.cmds))
	for i, item := range p.cmds {
		cmd := item.rawCmd()
		if err := cmd.prepare(); err != nil {
			return nil, formatBatchErr(false, i, len(p.cmds), cmd.cmd, err)
		}
		slot, ok := cmd.mergeSlot(-1)
		if !ok {
			return nil, Error("CROSSSLOT pipeline keys must share a hash slot")
		}
		prepared[i] = cmd
		slots[i] = slot
	}

	groupsByAddr := make(map[string]*_PipeGroup, 4)
	var groups []*_PipeGroup
	var fallbackAddr string
	var fallbackRO bool
	var unmapped []int

	for i, slot := range slots {
		if slot < 0 {
			unmapped = append(unmapped, i)
			continue
		}
		addr, ro, ok := cluster.slotNodeAddr(slot, readOnly)
		if !ok {
			unmapped = append(unmapped, i)
			continue
		}
		if fallbackAddr == "" {
			fallbackAddr, fallbackRO = addr, ro
		}
		g := groupsByAddr[addr]
		if g == nil {
			g = &_PipeGroup{addr: addr, readOnly: ro}
			groupsByAddr[addr] = g
			groups = append(groups, g)
		}
		g.indices = append(g.indices, i)
		g.cmds = append(g.cmds, prepared[i])
	}

	if len(unmapped) > 0 {
		if fallbackAddr == "" {
			// Fall back to a single cluster connection when no slot is mapped.
			var cc _ClusterConn
			cc.cluster = cluster
			cc.readOnly = readOnly
			if _, _, err := cc.bind(ctx, slots[0]); err != nil {
				cc.CloseQuiet()
				return nil, err
			}
			sourceAddr := cc.boundAddr
			results, err := execPreparedBatch(ctx, &cc, prepared)
			cc.CloseQuiet()
			if err != nil {
				return results, err
			}
			if hasPipeRedirects(results) {
				sources := make([]string, len(prepared))
				for i := range sources {
					sources[i] = sourceAddr
				}
				err = retryClusterPipeRedirects(ctx, cluster, prepared, sources, results)
			}
			return results, err
		}
		g := groupsByAddr[fallbackAddr]
		if g == nil {
			g = &_PipeGroup{addr: fallbackAddr, readOnly: fallbackRO}
			groupsByAddr[fallbackAddr] = g
			groups = append(groups, g)
		}
		for _, idx := range unmapped {
			g.indices = append(g.indices, idx)
			g.cmds = append(g.cmds, prepared[idx])
		}
	}

	// Single-node fast path: avoid spawning goroutines unless redirects occur.
	if len(groups) == 1 {
		g := groups[0]
		conn, err := cluster.getNodeConn(ctx, g.addr, g.readOnly)
		if err != nil {
			if isNodeFailure(err) {
				cluster.requestRefresh(nil)
			}
			return nil, err
		}
		results, err := execPreparedBatch(ctx, conn, prepared)
		conn.CloseQuiet()
		if err != nil {
			if isNodeFailure(err) {
				cluster.requestRefresh(nil)
			}
			return results, err
		}
		if hasPipeRedirects(results) {
			sources := make([]string, len(prepared))
			for i := range sources {
				sources[i] = g.addr
			}
			err = retryClusterPipeRedirects(ctx, cluster, prepared, sources, results)
		}
		return results, err
	}

	results := make([]BaseRes, len(p.cmds))
	sources := make([]string, len(p.cmds))
	errs := make([]error, len(groups))
	var wg sync.WaitGroup
	for gi, g := range groups {
		for _, idx := range g.indices {
			sources[idx] = g.addr
		}
		wg.Go(func() {
			conn, err := cluster.getNodeConn(ctx, g.addr, g.readOnly)
			if err != nil {
				if isNodeFailure(err) {
					cluster.requestRefresh(nil)
				}
				errs[gi] = err
				return
			}
			defer conn.CloseQuiet()
			subRes, err := execPreparedBatch(ctx, conn, g.cmds)
			if isNodeFailure(err) {
				cluster.requestRefresh(nil)
			}
			for i, r := range subRes {
				results[g.indices[i]] = r
			}
			errs[gi] = err
		})
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return results, err
		}
	}
	if hasPipeRedirects(results) {
		if err := retryClusterPipeRedirects(ctx, cluster, prepared, sources, results); err != nil {
			return results, err
		}
	}
	return results, nil
}

func hasPipeRedirects(results []BaseRes) bool {
	for _, r := range results {
		if err := r.Err(); err != nil && parseRedir(err) != nil {
			return true
		}
	}
	return false
}

// retryClusterPipeRedirects selectively replays only commands that received
// MOVED or ASK replies (which Redis guaranteed were not executed).
func retryClusterPipeRedirects(ctx context.Context, cluster *Cluster, prepared []_Command, sources []string, results []BaseRes) error {
	const maxRounds = 3
	for range maxRounds {
		if err := ctx.Err(); err != nil {
			return err
		}
		var movedGroups, askGroups []*_PipeGroup
		var movedByAddr, askByAddr map[string]*_PipeGroup

		for i, r := range results {
			err := r.Err()
			if err == nil {
				continue
			}
			redir := parseRedir(err)
			if redir == nil {
				continue
			}
			target := redirectAddress(redir.Addr, sources[i])
			redir.Addr = target
			if redir.Type == "MOVED" {
				cluster.requestRefresh(redir)
				if movedByAddr == nil {
					movedByAddr = make(map[string]*_PipeGroup, 2)
				}
				g := movedByAddr[target]
				if g == nil {
					g = &_PipeGroup{addr: target}
					movedByAddr[target] = g
					movedGroups = append(movedGroups, g)
				}
				g.indices = append(g.indices, i)
				g.cmds = append(g.cmds, prepared[i])
			} else {
				if askByAddr == nil {
					askByAddr = make(map[string]*_PipeGroup, 2)
				}
				g := askByAddr[target]
				if g == nil {
					g = &_PipeGroup{addr: target}
					askByAddr[target] = g
					askGroups = append(askGroups, g)
				}
				g.indices = append(g.indices, i)
				g.cmds = append(g.cmds, prepared[i])
			}
		}

		total := len(movedGroups) + len(askGroups)
		if total == 0 {
			return nil
		}

		errs := make([]error, total)
		var wg sync.WaitGroup
		for gi, g := range movedGroups {
			wg.Go(func() {
				conn, err := cluster.getNodeConn(ctx, g.addr, false)
				if err != nil {
					if isNodeFailure(err) {
						cluster.requestRefresh(nil)
					}
					errs[gi] = err
					return
				}
				defer conn.CloseQuiet()
				subRes, err := execPreparedBatch(ctx, conn, g.cmds)
				if isNodeFailure(err) {
					cluster.requestRefresh(nil)
				}
				for i, r := range subRes {
					results[g.indices[i]] = r
					sources[g.indices[i]] = g.addr
				}
				errs[gi] = err
			})
		}
		offset := len(movedGroups)
		for gi, g := range askGroups {
			wg.Go(func() {
				conn, err := cluster.getNodeConn(ctx, g.addr, false)
				if err != nil {
					if isNodeFailure(err) {
						cluster.requestRefresh(nil)
					}
					errs[offset+gi] = err
					return
				}
				subRes, err := execAskBatch(ctx, conn, g.cmds)
				if err != nil {
					cluster.log.reportErr(conn.discard())
					if isNodeFailure(err) {
						cluster.requestRefresh(nil)
					}
				} else {
					conn.CloseQuiet()
				}
				for i, r := range subRes {
					results[g.indices[i]] = r
					sources[g.indices[i]] = g.addr
				}
				errs[offset+gi] = err
			})
		}
		wg.Wait()

		for _, err := range errs {
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// execAskBatch sends ASKING before each command in one flush and returns the
// per-command replies in order.
func execAskBatch(ctx context.Context, conn Conn, cmds []_Command) ([]BaseRes, error) {
	run := func(ctx context.Context) ([]BaseRes, error) {
		asking := _Command{cmd: "ASKING", flags: _CmdPrepared}
		for i, cmd := range cmds {
			if err := conn.sendWithCtx(ctx, asking); err != nil {
				conn.abort(err)
				return nil, err
			}
			if err := conn.sendWithCtx(ctx, cmd); err != nil {
				conn.abort(err)
				return nil, formatBatchErr(false, i, len(cmds), cmd.cmd, err)
			}
		}
		if err := conn.flushWithCtx(ctx); err != nil {
			conn.abort(err)
			return nil, err
		}
		recv := &PipeReceiver{conn: conn, ctx: ctx, remaining: 2 * len(cmds)}
		results := make([]BaseRes, 0, len(cmds))
		for range cmds {
			askRes := recv.Receive()
			if err := askRes.Err(); err != nil {
				return results, err
			}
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

func execPreparedBatch(ctx context.Context, conn Conn, cmds []_Command) ([]BaseRes, error) {
	run := func(ctx context.Context) ([]BaseRes, error) {
		for i, cmd := range cmds {
			if err := conn.sendWithCtx(ctx, cmd); err != nil {
				if i > 0 {
					conn.abort(err)
				}
				return nil, formatBatchErr(false, i, len(cmds), cmd.cmd, err)
			}
		}
		if err := conn.flushWithCtx(ctx); err != nil {
			conn.abort(err)
			return nil, err
		}
		recv := &PipeReceiver{conn: conn, ctx: ctx, remaining: len(cmds)}
		results := make([]BaseRes, 0, len(cmds))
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
// All commands are validated and pre-encoded before writing to conn so an
// encoding error never leaves a partial batch on the wire or drops conn.
func (p Pipeline) send(ctx context.Context, conn Conn, tx bool) (*PipeReceiver, error) {
	prepared := make([]_Command, len(p.cmds))
	for i, item := range p.cmds {
		cmd := item.rawCmd()
		if err := cmd.prepare(); err != nil {
			return nil, formatBatchErr(tx, i, len(p.cmds), cmd.cmd, err)
		}
		prepared[i] = cmd
	}
	for i, cmd := range prepared {
		if err := conn.sendWithCtx(ctx, cmd); err != nil {
			if i > 0 {
				conn.abort(err)
			}
			return nil, formatBatchErr(tx, i, len(prepared), cmd.cmd, err)
		}
	}
	if len(prepared) > 0 {
		if err := conn.flushWithCtx(ctx); err != nil {
			conn.abort(err)
			return nil, err
		}
	}
	return &PipeReceiver{conn: conn, ctx: ctx, remaining: len(prepared)}, nil
}

func formatBatchErr(tx bool, i, total int, cmd string, err error) error {
	if tx {
		if i == 0 || i == total-1 {
			return fmt.Errorf("redix: tx %s: %w", cmd, err)
		}
		return fmt.Errorf("redix: tx command %d (%s): %w", i, cmd, err)
	}
	return fmt.Errorf("redix: pipe command %d (%s): %w", i+1, cmd, err)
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
		reply := newConnBaseRes(p.conn, data, err)
		if err := reply.Err(); err != nil && !isServerError(err) {
			p.remaining = 0
			p.conn.abort(err)
		} else {
			p.remaining--
		}
		return reply
	}
}
