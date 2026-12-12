package redix

import (
	"context"
	"io"
	"slices"
)

// Typed results share Get and Take and add decoders for their reply shape.
type _CmdReply struct{ base BaseRes }

// Get consumes the result. Strings and bytes are copied. Get[Value] returns
// a read-only view for repeated or nested decoding. Null returns present=false.
func (r *_CmdReply) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// Take consumes the result and transfers a bulk string as a string or writable
// byte slice without an extra copy when possible. Keep one owner per result.
func (r *_CmdReply) Take[T OwnedType]() (T, bool, error) { return r.base.Take[T]() }

type _CmdResult interface{ ~struct{ _CmdReply } }

// Share execution while keeping the common builders small in a pipeline.
type _TypedCmd[R _CmdResult, C PipeCmd] struct{ raw C }

type _AnyCmd[R _CmdResult] = _TypedCmd[R, _AnyArgs]
type _KeyCmd[R _CmdResult] = _TypedCmd[R, _KeyArg]
type _StrCmd[R _CmdResult] = _TypedCmd[R, _StrArgs]
type _MixedCmd[R _CmdResult] = _TypedCmd[R, _MixedArgs]

type _AnyArgs struct {
	cmd  string
	args []any
	info _CmdInfo
}

// newAnyArgs retains args. Reusable builders must own the argument slice.
func newAnyArgs(cmd string, args []any) _AnyArgs {
	return _AnyArgs{cmd: cmd, args: args, info: lookupCmdInfo(cmd)}
}

func (a _AnyArgs) rawCmd() _Command {
	return _Command{cmd: a.cmd, args: a.args, info: a.info}
}

func newAnyCmd[R _CmdResult](cmd string, args ...any) _AnyCmd[R] {
	return _AnyCmd[R]{raw: newAnyArgs(cmd, args)}
}

type _KeyArg struct{ cmd, key string }

func (a _KeyArg) rawCmd() _Command {
	return _Command{cmd: a.cmd, key: a.key, flags: _CmdKey}
}

func newKeyCmd[R _CmdResult](cmd, key string) _KeyCmd[R] {
	return _KeyCmd[R]{raw: _KeyArg{cmd: cmd, key: key}}
}

// Keep string arguments unboxed until encoding.
type _StrArgs struct {
	cmd, key string
	words    []string
	flags    _CmdFlags
	info     _CmdInfo
}

func newStrArgs(cmd string) _StrArgs {
	return _StrArgs{cmd: cmd, info: lookupCmdInfo(cmd)}
}

func (a _StrArgs) rawCmd() _Command {
	return _Command{cmd: a.cmd, key: a.key, words: a.words, flags: a.flags, info: a.info}
}

func newKeyStrCmd[R _CmdResult](cmd, key string, tail ...string) _StrCmd[R] {
	return _StrCmd[R]{raw: _StrArgs{cmd: cmd, key: key, flags: _CmdKey, words: slices.Clone(tail)}}
}

func newStrCmd[R _CmdResult](cmd string, words []string) _StrCmd[R] {
	raw := newStrArgs(cmd)
	if len(words) == 1 {
		raw.key, raw.flags = words[0], _CmdKey
	} else {
		raw.words = slices.Clone(words)
	}
	return _StrCmd[R]{raw: raw}
}

// _MixedArgs keeps strings unboxed alongside arbitrary arguments.
// _CmdWordsFirst puts words before args, as in BLPOP keys timeout.
type _MixedArgs struct {
	cmd, key string
	args     []any
	words    []string
	flags    _CmdFlags
}

func (a _MixedArgs) rawCmd() _Command {
	return _Command{cmd: a.cmd, key: a.key, args: a.args, words: a.words, flags: a.flags}
}

func (c _TypedCmd[R, C]) rawCmd() _Command { return c.raw.rawCmd() }

// Exec sends the command and returns its typed result.
func (c _TypedCmd[R, C]) Exec(ex Executor) R {
	return R{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

// ExecWithCtx executes the command with cancellation.
func (c _TypedCmd[R, C]) ExecWithCtx(ctx context.Context, ex Executor) R {
	return R{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// Send writes the command to the connection's output buffer.
func (c _TypedCmd[R, C]) Send(conn Conn) error { return c.rawCmd().Send(conn) }

// Only builders with a single bulk string reply expose streaming.
type _BulkCmd[R _CmdResult, C PipeCmd] struct{ _TypedCmd[R, C] }

func withWriteTo[R _CmdResult, C PipeCmd](c _TypedCmd[R, C]) _BulkCmd[R, C] {
	return _BulkCmd[R, C]{c}
}

// WriteTo streams the payload to w. A missing value returns (0, false, nil)
// and an empty string returns (0, true, nil). n includes partial writes on error.
func (c _BulkCmd[R, C]) WriteTo(ex Executor, w io.Writer) (n int64, present bool, err error) {
	return c.WriteToWithCtx(baseCtx(), ex, w)
}

// WriteToWithCtx is WriteTo with cancellation. It waits for any active Write to return.
func (c _BulkCmd[R, C]) WriteToWithCtx(ctx context.Context, ex Executor, w io.Writer) (int64, bool, error) {
	return c.rawCmd().writeTo(ctx, ex, w)
}

// _KeyOptionsCmd inserts options between the key and the remaining arguments.
type _KeyOptionsCmd struct {
	raw     _AnyArgs
	options []any
}

func newKeyOptionsCmd(cmd string, args []any) _KeyOptionsCmd {
	return _KeyOptionsCmd{raw: newAnyArgs(cmd, args)}
}

func (c _KeyOptionsCmd) withOptions(options ...any) _KeyOptionsCmd {
	c.options = slices.Concat(c.options, options)
	return c
}

func (c _KeyOptionsCmd) rawCmd() _Command {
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
func (c _KeyOptionsCmd) Exec(ex Executor) OneRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes the command with cancellation.
func (c _KeyOptionsCmd) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// Send writes the command to the connection's output buffer.
func (c _KeyOptionsCmd) Send(conn Conn) error { return c.rawCmd().Send(conn) }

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
type OneRes struct{ _CmdReply }

// MGetRes decodes a collection of values or a scalar reply when supported.
type MGetRes struct{ _CmdReply }

func (r *MGetRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

// MapRes decodes key-value replies in either RESP version.
type MapRes struct{ _CmdReply }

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
type ScanRes struct{ _CmdReply }

func (r *ScanRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}
