package redix

import (
	"context"
	"slices"
)

// Typed results share Get and Take and add decoders for their reply shape.
type cmdReply struct{ base BaseRes }

// Get consumes the result. Strings and bytes are copied. Get[Value] returns
// a read-only view for repeated or nested decoding. Null returns present=false.
func (r *cmdReply) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// Take consumes the result and transfers a bulk string as a string or writable
// byte slice without an extra copy when possible. Keep one owner per result.
func (r *cmdReply) Take[T OwnedType]() (T, bool, error) { return r.base.Take[T]() }

type cmdResult interface{ ~struct{ cmdReply } }

type cmdSpec[R cmdResult] struct {
	raw CmdRaw
}

func newCmd[R cmdResult](cmd string, args ...any) cmdSpec[R] {
	return cmdSpec[R]{raw: CmdRaw{cmd: cmd, args: args}}
}

func (c cmdSpec[R]) rawCmd() CmdRaw { return c.raw }

// Exec sends the command and returns its typed result.
func (c cmdSpec[R]) Exec(conn Conn) R {
	return R{cmdReply{base: c.raw.exec(baseCtx(), conn)}}
}

// ExecWithCtx executes the command with cancellation.
func (c cmdSpec[R]) ExecWithCtx(ctx context.Context, conn Conn) R {
	return R{cmdReply{base: c.raw.exec(ctx, conn)}}
}

// Send writes the command to the connection's output buffer.
func (c cmdSpec[R]) Send(conn Conn) error { return c.raw.Send(conn) }

// cmdKeyOptions inserts options between the key and the remaining arguments.
type cmdKeyOptions struct {
	raw     CmdRaw
	options []any
}

func newCmdKeyOpt(cmd string, args []any) cmdKeyOptions {
	return cmdKeyOptions{raw: CmdRaw{cmd: cmd, args: args}}
}

func (c cmdKeyOptions) withOpt(options ...any) cmdKeyOptions {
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
	return OneRes{cmdReply{base: c.rawCmd().exec(ctx, conn)}}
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
type OneRes struct{ cmdReply }

// MGetRes decodes a collection of values or a scalar reply when supported.
type MGetRes struct{ cmdReply }

func (r *MGetRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

// MapRes decodes key-value replies in either RESP version.
type MapRes struct{ cmdReply }

func (r *MapRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	if r.base.data.Kind() == KindMap {
		return r.base.GetMap[K, V]()
	}
	return r.base.GetMapFlat[K, V]()
}

// MGetT2 returns each key-value pair and its presence flags in reply order.
func (r *MapRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	if r.base.data.Kind() == KindMap {
		return r.base.MGetT2[R0, R1]()
	}
	return r.base.MGetT2Flat[R0, R1]()
}

// ScanRes decodes a cursor and a collection with GetT2[uint64, Value].
// For ZSCAN, decode the second field with MGetT2Flat[string, float64].
type ScanRes struct{ cmdReply }

func (r *ScanRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}
