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

// Share execution while keeping the common builders small in a pipeline.
type typedCmd[R cmdResult, C PipeCmd] struct{ raw C }

type cmdSpec[R cmdResult] = typedCmd[R, CmdRaw]
type cmdKey[R cmdResult] = typedCmd[R, singleKey]
type cmdStrings[R cmdResult] = typedCmd[R, command]

func newCmd[R cmdResult](cmd string, args ...any) cmdSpec[R] {
	return cmdSpec[R]{raw: newRaw(cmd, args...)}
}

type singleKey struct{ cmd, key string }

func (c singleKey) rawCmd() command {
	return command{cmd: c.cmd, key: c.key, flags: _CmdKey}
}

func newKeyCmd[R cmdResult](cmd, key string) cmdKey[R] {
	return cmdKey[R]{raw: singleKey{cmd: cmd, key: key}}
}

func newKeyStringsCmd[R cmdResult](cmd, key string, tail ...string) cmdStrings[R] {
	return cmdStrings[R]{raw: command{cmd: cmd, key: key, flags: _CmdKey, words: slices.Clone(tail)}}
}

func newStringsCmd[R cmdResult](cmd string, words []string) cmdStrings[R] {
	raw := rawCommand(cmd)
	if len(words) == 1 {
		raw.key, raw.flags = words[0], _CmdKey
	} else {
		raw.words = slices.Clone(words)
	}
	return cmdStrings[R]{raw: raw}
}

func (c typedCmd[R, C]) rawCmd() command { return c.raw.rawCmd() }

// Exec sends the command and returns its typed result.
func (c typedCmd[R, C]) Exec(ex Executor) R {
	return R{cmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

// ExecWithCtx executes the command with cancellation.
func (c typedCmd[R, C]) ExecWithCtx(ctx context.Context, ex Executor) R {
	return R{cmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// Send writes the command to the connection's output buffer.
func (c typedCmd[R, C]) Send(conn Conn) error { return c.rawCmd().Send(conn) }

// cmdKeyOptions inserts options between the key and the remaining arguments.
type cmdKeyOptions struct {
	raw     CmdRaw
	options []any
}

func newCmdKeyOpt(cmd string, args []any) cmdKeyOptions {
	return cmdKeyOptions{raw: newRaw(cmd, args...)}
}

func (c cmdKeyOptions) withOpt(options ...any) cmdKeyOptions {
	c.options = slices.Concat(c.options, options)
	return c
}

func (c cmdKeyOptions) rawCmd() command {
	if len(c.options) == 0 || len(c.raw.args) == 0 {
		return c.raw.rawCmd()
	}
	args := make([]any, 0, len(c.raw.args)+len(c.options))
	args = append(args, c.raw.args[0])
	args = append(args, c.options...)
	args = append(args, c.raw.args[1:]...)
	c.raw.args = args
	return c.raw.rawCmd()
}

// Exec sends the command and returns its reply.
func (c cmdKeyOptions) Exec(ex Executor) OneRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes the command with cancellation.
func (c cmdKeyOptions) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{cmdReply{base: c.rawCmd().exec(ctx, ex)}}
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
