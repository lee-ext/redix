package redix

import (
	"context"
	"slices"
)

// Typed results share this layout and expose different decoding methods.
type cmdReply struct{ base BaseRes }

type cmdResult interface{ ~struct{ base BaseRes } }

type cmdSpec[R cmdResult] struct {
	raw CmdRaw
}

func newCmd[R cmdResult](cmd string, args ...any) cmdSpec[R] {
	return cmdSpec[R]{raw: CmdRaw{cmd: cmd, args: args}}
}

func (c cmdSpec[R]) rawCmd() CmdRaw { return c.raw }

// Exec sends the command and returns its typed result.
func (c cmdSpec[R]) Exec(conn Conn) R {
	return R{base: c.raw.exec(baseCtx(), conn)}
}

// ExecWithCtx executes the command with cancellation.
func (c cmdSpec[R]) ExecWithCtx(ctx context.Context, conn Conn) R {
	return R{base: c.raw.exec(ctx, conn)}
}

// Send writes the command to the connection's output buffer.
func (c cmdSpec[R]) Send(conn Conn) error { return c.raw.Send(conn) }

// cmdKeyOptions inserts options between the key and the remaining arguments.
type cmdKeyOptions struct {
	raw     CmdRaw
	options []any
}

func newCmdKeyOptions(cmd string, args []any) cmdKeyOptions {
	return cmdKeyOptions{raw: CmdRaw{cmd: cmd, args: args}}
}

func (c cmdKeyOptions) withOptions(options ...any) cmdKeyOptions {
	c.options = slices.Concat(c.options, options)
	return c
}

func (c cmdKeyOptions) rawCmd() CmdRaw {
	if len(c.options) == 0 || len(c.raw.args) == 0 {
		return c.raw
	}
	args := make([]any, 0, len(c.raw.args)+len(c.options))
	args = append(args, c.raw.args[0])
	args = append(args, c.options...)
	args = append(args, c.raw.args[1:]...)
	return CmdRaw{cmd: c.raw.cmd, args: args}
}

// Exec sends the command and returns its reply.
func (c cmdKeyOptions) Exec(conn Conn) OneRes {
	return c.ExecWithCtx(baseCtx(), conn)
}

// ExecWithCtx executes the command with cancellation.
func (c cmdKeyOptions) ExecWithCtx(ctx context.Context, conn Conn) OneRes {
	return OneRes{base: c.rawCmd().exec(ctx, conn)}
}

// Send writes the command to the connection's output buffer.
func (c cmdKeyOptions) Send(conn Conn) error { return c.rawCmd().Send(conn) }

// cmdArgs combines fixed and variadic arguments in a new slice.
func cmdArgs[T any](prefix []any, tail []T) []any {
	args := make([]any, len(prefix)+len(tail))
	copy(args, prefix)
	for i, arg := range tail {
		args[len(prefix)+i] = arg
	}
	return args
}

// OneRes decodes a command reply with a single value.
type OneRes cmdReply

func (r *OneRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// MGetRes decodes a collection of values or a scalar reply when supported.
type MGetRes cmdReply

func (r *MGetRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r *MGetRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

// MapRes decodes key-value replies in either RESP version.
type MapRes cmdReply

func (r *MapRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r *MapRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	reply, _ := r.base.take()
	if reply.data.Kind() == KindMap {
		return reply.getMap[K, V]()
	}
	return reply.getMapFlat[K, V]()
}

// MGetT2 returns each key-value pair and its presence flags in reply order.
func (r *MapRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	reply, _ := r.base.take()
	if reply.data.Kind() == KindMap {
		return reply.mgetT2[R0, R1]()
	}
	return reply.mgetT2Flat[R0, R1]()
}

// ScanRes decodes a cursor and a collection. Use Value for the collection.
type ScanRes cmdReply

func (r *ScanRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r *ScanRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}
