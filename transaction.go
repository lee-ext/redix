package redix

import (
	"context"
	"errors"
	"fmt"
)

// TxAPI builds Redis transactions.
type TxAPI struct{}

// Tx builds Redis transactions.
var Tx TxAPI

// TxBatch holds a reusable MULTI/EXEC transaction. Keep mutable arguments
// stable during execution and give each execution exclusive use of its Conn.
// Concurrent use is safe.
type TxBatch struct{ pipe Pipeline }

// Batch captures the commands in order. It supplies MULTI and EXEC itself.
// Use a borrowed Conn to issue WATCH before executing the batch.
func (TxAPI) Batch(cmds ...PipeCmd) TxBatch {
	return TxBatch{pipe: newPipeline(cmds, true)}
}

// Exec sends the entire transaction in one flush and returns the EXEC reply.
// The server must allow MULTI. If it rejects MULTI, subsequent commands can
// run outside the transaction. A null reply indicates a WATCH conflict.
// Use MGet[Value] to inspect individual command errors in the returned array.
func (b TxBatch) Exec(ex Executor) BaseRes {
	return b.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx uses ctx for borrowing, sending and receiving. The batch runs
// on one node and is never replayed. Once sent, cancellation or a transport
// error can leave the outcome unknown.
func (b TxBatch) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if ctx == nil {
		ctx = baseCtx()
	}
	if err := ctx.Err(); err != nil {
		return newBaseRes(Value{}, err)
	}
	if err := b.validate(); err != nil {
		return newBaseRes(Value{}, err)
	}
	if ex == nil {
		return newBaseRes(Value{}, _ErrNoConn)
	}
	conn, release, err := ex.connForExec(ctx)
	if err != nil {
		return newBaseRes(Value{}, err)
	}
	if release {
		defer conn.CloseQuiet()
	}
	if err := b.prepareConn(ctx, conn); err != nil {
		return newBaseRes(Value{}, err)
	}
	run := func(ctx context.Context) BaseRes {
		recv, err := b.pipe.send(ctx, conn, true)
		if err != nil {
			return newBaseRes(Value{}, err)
		}
		return recv.receiveTx()
	}
	if hook, addr := connHook(conn); hook != nil {
		var res BaseRes
		err := hook(func(ctx context.Context, _ HookInfo) error {
			res = run(ctx)
			return res.Err()
		})(ctx, HookInfo{Addr: addr, Cmd: "TX"})
		if err != nil && res.Err() == nil {
			return newBaseRes(Value{}, err)
		}
		return res
	}
	return run(ctx)
}

func (b TxBatch) validate() error {
	if b.pipe.err != nil {
		return b.pipe.err
	}
	if b.pipe.sendErr != nil {
		return b.pipe.sendErr
	}
	if len(b.pipe.cmds) < 2 {
		return errors.New("redix: uninitialized transaction")
	}
	// CLIENT subcommands can be mutable byte slices. Resolve them before
	// borrowing a connection on each execution.
	for i, item := range b.pipe.cmds[1 : len(b.pipe.cmds)-1] {
		q := item.rawCmd()
		q.resolveClient()
		if q.info.Set|q.info.Clear != 0 {
			return fmt.Errorf("redix: tx command %d (%s): session command", i+1, q.cmd)
		}
	}
	return nil
}

func (b TxBatch) prepareConn(ctx context.Context, conn Conn) error {
	ac, _ := conn.(*_ActiveConn)
	if cluster, ok := conn.(*_ClusterConn); ok {
		// MULTI has no key. Bind using the queued commands before sending it.
		slot := -1
		for _, item := range b.pipe.cmds[1 : len(b.pipe.cmds)-1] {
			q := item.rawCmd()
			var same bool
			slot, same = q.mergeSlot(slot)
			if !same {
				return Error("CROSSSLOT transaction keys must share a hash slot")
			}
		}
		var err error
		ac, _, err = cluster.bind(ctx, slot)
		if err != nil {
			return err
		}
	}
	if err := ac.checkPending(); err != nil {
		return err
	}
	// A nested MULTI could cause our EXEC to commit the caller's transaction.
	if ac.state&^_ConnWatchState != 0 {
		return errors.New("redix: transaction requires an idle or watched connection")
	}
	return nil
}

func (p *PipeReceiver) txStatus(want string) error {
	reply := p.receive()
	if err := reply.Err(); err != nil {
		return err
	}
	status, err := reply.data.toBytesView()
	if err != nil || string(status) != want {
		return _ProtocolError("expected " + want + " in transaction")
	}
	return nil
}

func (p *PipeReceiver) receiveTx() BaseRes {
	if err := p.txStatus("OK"); err != nil {
		p.conn.abort(err)
		return newBaseRes(Value{}, err)
	}
	// Preserve the first rejected command and drain all replies through EXEC.
	count := p.remaining - 1
	var queueErr error
	for i := range count {
		err := p.txStatus("QUEUED")
		if err == nil {
			continue
		}
		if !isServerError(err) {
			p.conn.abort(err)
			if queueErr != nil {
				err = errors.Join(queueErr, err)
			}
			return newBaseRes(Value{}, err)
		}
		if queueErr == nil {
			queueErr = fmt.Errorf("redix: tx command %d: %w", i+1, err)
		}
	}
	reply := p.receive()
	err := reply.Err()
	if k := reply.data.Kind(); err == nil && k != KindNull && (k != KindArray || reply.data.Len() != count) {
		err = _ProtocolError("unexpected EXEC reply")
	}
	if err != nil {
		// The server may have left MULTI active on a borrowed connection.
		p.conn.abort(err)
	}
	if queueErr != nil {
		err = errors.Join(queueErr, err)
	}
	return newConnBaseRes(p.conn, reply.data, err)
}

// CmdWatch prepares WATCH.
type CmdWatch struct{ _StrCmd[OneRes] }

func (TxAPI) Watch(keys ...string) CmdWatch {
	return CmdWatch{newStrCmd[OneRes]("WATCH", keys)}
}

// CmdUnwatch prepares UNWATCH.
type CmdUnwatch struct{ _AnyCmd[OneRes] }

func (TxAPI) Unwatch() CmdUnwatch {
	return CmdUnwatch{newAnyCmd[OneRes]("UNWATCH")}
}

// CmdMulti prepares MULTI.
type CmdMulti struct{ _AnyCmd[OneRes] }

func (TxAPI) Multi() CmdMulti {
	return CmdMulti{newAnyCmd[OneRes]("MULTI")}
}

// CmdTxExec prepares EXEC.
type CmdTxExec struct{ _AnyCmd[MGetRes] }

// Exec builds the Redis EXEC command. Call Tx.Exec().Exec(conn) on the
// same connection that issued MULTI to execute the queued commands.
func (TxAPI) Exec() CmdTxExec {
	return CmdTxExec{newAnyCmd[MGetRes]("EXEC")}
}

// CmdDiscard prepares DISCARD.
type CmdDiscard struct{ _AnyCmd[OneRes] }

func (TxAPI) Discard() CmdDiscard {
	return CmdDiscard{newAnyCmd[OneRes]("DISCARD")}
}
