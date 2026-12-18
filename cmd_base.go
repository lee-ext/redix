package redix

import (
	"context"
	"encoding/json/v2"
	"io"
	"slices"
	"strings"
)

// Typed results share Err, Get, GetJSON and Take and add decoders for their reply shape.
type _CmdReply struct{ base BaseRes }

// Err returns the command error without decoding or consuming the reply.
func (r _CmdReply) Err() error { return r.base.Err() }

// Get preserves the result. Strings and bytes are copied. Get[Value] returns
// a read-only view for repeated or nested decoding. Null returns present=false.
func (r _CmdReply) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// GetJSON decodes a JSON bulk string into T using encoding/json/v2.
// A null Redis reply returns (zero, false, nil). JSON null is decoded as present.
func (r _CmdReply) GetJSON[T any](opts ...json.Options) (T, bool, error) {
	return r.base.GetJSON[T](opts...)
}

// Take consumes the result even on error and transfers a bulk string as a string
// or writable byte slice when possible. Retire all copies and views first.
func (r *_CmdReply) Take[T OwnedType]() (T, bool, error) { return r.base.Take[T]() }

// _CmdArgs expands a builder's arguments into the command sent to Redis.
type _CmdArgs interface{ rawCmd() _Command }

type _CmdResType interface{ ~struct{ _CmdReply } }

// Share execution while keeping the common builders small in a pipeline.
type _TypedCmd[R _CmdResType, A _CmdArgs] struct{ args A }

type _AnyCmd[R _CmdResType] = _TypedCmd[R, _AnyArgs]
type _KeyCmd[R _CmdResType] = _TypedCmd[R, _KeyArg]
type _StrCmd[R _CmdResType] = _TypedCmd[R, _StrArgs]
type _MixedCmd[R _CmdResType] = _TypedCmd[R, _MixedArgs]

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

func newAnyCmd[R _CmdResType](cmd string, args ...any) _AnyCmd[R] {
	return _AnyCmd[R]{args: newAnyArgs(cmd, args)}
}

type _KeyArg struct{ cmd, key string }

func (a _KeyArg) rawCmd() _Command {
	return _Command{cmd: a.cmd, key: a.key, flags: _CmdKey}
}

func newKeyCmd[R _CmdResType](cmd, key string) _KeyCmd[R] {
	return _KeyCmd[R]{args: _KeyArg{cmd: cmd, key: key}}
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

func newKeyStrCmd[R _CmdResType](cmd, key string, tail ...string) _StrCmd[R] {
	return _StrCmd[R]{args: _StrArgs{cmd: cmd, key: key, flags: _CmdKey, words: slices.Clone(tail), info: lookupCmdInfo(cmd)}}
}

func newStrCmd[R _CmdResType](cmd string, words []string) _StrCmd[R] {
	args := newStrArgs(cmd)
	if len(words) == 1 {
		args.key, args.flags = words[0], _CmdKey
	} else {
		args.words = slices.Clone(words)
	}
	return _StrCmd[R]{args: args}
}

// _MixedArgs keeps strings unboxed alongside arbitrary arguments.
// _CmdWordsFirst puts words before args, as in BLPOP keys timeout.
type _MixedArgs struct {
	cmd, key string
	args     []any
	words    []string
	flags    _CmdFlags
	info     _CmdInfo
}

func (a _MixedArgs) rawCmd() _Command {
	return _Command{cmd: a.cmd, key: a.key, args: a.args, words: a.words, flags: a.flags, info: a.info}
}

func (c _TypedCmd[R, A]) rawCmd() _Command { return c.args.rawCmd() }

// Exec sends the command and returns its typed result.
func (c _TypedCmd[R, A]) Exec(ex Executor) R {
	return R{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

// ExecWithCtx executes the command with cancellation.
func (c _TypedCmd[R, A]) ExecWithCtx(ctx context.Context, ex Executor) R {
	return R{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// Send writes the command to the connection's output buffer.
func (c _TypedCmd[R, A]) Send(conn Conn) error { return c.rawCmd().Send(conn) }

// Only builders with a single bulk string reply expose streaming.
type _BulkCmd[R _CmdResType, A _CmdArgs] struct{ _TypedCmd[R, A] }

func withWriteTo[R _CmdResType, A _CmdArgs](c _TypedCmd[R, A]) _BulkCmd[R, A] {
	return _BulkCmd[R, A]{c}
}

// WriteTo streams the payload to w. A missing value returns (0, false, nil)
// and an empty string returns (0, true, nil). n includes partial writes on error.
func (c _BulkCmd[R, A]) WriteTo(ex Executor, w io.Writer) (n int64, present bool, err error) {
	return c.WriteToWithCtx(baseCtx(), ex, w)
}

// WriteToWithCtx is WriteTo with cancellation. It waits for any active Write to return.
func (c _BulkCmd[R, A]) WriteToWithCtx(ctx context.Context, ex Executor, w io.Writer) (int64, bool, error) {
	return c.rawCmd().writeTo(ctx, ex, w)
}

// _KeyOptCmd inserts options between the key and the remaining arguments.
type _KeyOptCmd struct {
	base    _AnyArgs
	options []any
}

func newKeyOptCmd(cmd string, args []any) _KeyOptCmd {
	return _KeyOptCmd{base: newAnyArgs(cmd, args)}
}

func (c _KeyOptCmd) withOpt(options ...any) _KeyOptCmd {
	c.options = slices.Concat(c.options, options)
	return c
}

func (c _KeyOptCmd) rawCmd() _Command {
	if len(c.options) == 0 || len(c.base.args) == 0 {
		return c.base.rawCmd()
	}
	args := make([]any, 0, len(c.base.args)+len(c.options))
	args = append(args, c.base.args[0])
	args = append(args, c.options...)
	args = append(args, c.base.args[1:]...)
	c.base.args = args
	return c.base.rawCmd()
}

// Exec sends the command and returns its reply.
func (c _KeyOptCmd) Exec(ex Executor) OneRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes the command with cancellation.
func (c _KeyOptCmd) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// Send writes the command to the connection's output buffer.
func (c _KeyOptCmd) Send(conn Conn) error { return c.rawCmd().Send(conn) }

// concatArgs combines fixed and variadic arguments in a new slice.
func concatArgs[T any](prefix []any, tail []T) []any {
	args := make([]any, len(prefix)+len(tail))
	copy(args, prefix)
	dst := args[len(prefix):]
	if values, ok := any(tail).([]any); ok {
		copy(dst, values)
		return args
	}
	for i, arg := range tail {
		dst[i] = arg
	}
	return args
}

// OneRes decodes a command reply with a single value.
type OneRes struct{ _CmdReply }

// MGetRes decodes a collection of values or a scalar reply when supported.
type MGetRes struct{ _CmdReply }

func (r MGetRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r MGetRes) MGetJSON[T any](opts ...json.Options) ([]T, []bool, error) {
	return r.base.MGetJSON[T](opts...)
}

// MapRes decodes key-value replies in either RESP version.
type MapRes struct{ _CmdReply }

func (r MapRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	if r.base.data.Kind() == KindMap {
		return r.base.GetMap[K, V]()
	}
	return r.base.GetMapFlat[K, V]()
}

// MGetT2 returns each key-value pair and its parallel presence flags in reply order.
func (r MapRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	if r.base.data.Kind() == KindMap {
		return r.base.MGetT2[R0, R1]()
	}
	return r.base.MGetT2Flat[R0, R1]()
}

// ScanRes decodes a cursor and a collection with GetT2[uint64, Value].
// For ZSCAN, decode the second field with MGetT2Flat[string, float64].
type ScanRes struct{ _CmdReply }

func (r ScanRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

const (
	_ConnWatchState = 1 << iota
	_ConnMultiState
	_ConnSubscribeState
	_ConnShardSubscribeState
	_ConnDiscardState
)

// The zero route uses the first argument. Resolve dynamic key counts and
// subcommands from a single source of truth shared by cluster routing,
// pipeline/tx cross-slot checks, and HookInfo.Key extraction.
type _CmdRoute uint8

const (
	_RouteFirst _CmdRoute = iota
	_RouteNoKey
	_RouteAllKeys
	_RouteTwoKeys
	_RouteKeyPairs
	_RouteCountedPairs
	_RouteKeyTriples
	_RouteTailOne
	_RouteScript
	_RouteCounted
	_RouteStoreCounted
	_RouteBitOp
	_RouteXGroup
	_RouteXInfo
	_RouteXRead
)

type _CmdInfo struct {
	route _CmdRoute
	// Set or Clear these states on connection.
	Set, Clear     uint8
	pubSub, client bool
}

// Classify once per builder. Execution, redirects and pool cleanup share
// this metadata. Pub/Sub commands can produce more than one reply per send.
func lookupCmdInfo(cmd string) _CmdInfo {
	switch strings.ToUpper(cmd) {
	case "PING", "ECHO", "INFO", "DBSIZE", "SCAN", "SCRIPT", "FUNCTION", "COMMAND", "CONFIG", "CLUSTER", "PUBSUB",
		"FT.CREATE", "FT.ALTER", "FT.DROPINDEX", "FT.SEARCH", "FT.AGGREGATE", "FT.INFO", "FT._LIST",
		"FT.ALIASADD", "FT.ALIASUPDATE", "FT.ALIASDEL",
		"TS.MGET", "TS.MRANGE", "TS.MREVRANGE", "TS.QUERYINDEX", "TS.QUERYLABELS":
		return _CmdInfo{route: _RouteNoKey}
	case "MGET", "DEL", "UNLINK", "EXISTS", "TOUCH",
		"SDIFF", "SINTER", "SUNION", "SDIFFSTORE", "SINTERSTORE", "SUNIONSTORE",
		"PFCOUNT", "PFMERGE", "RENAME", "RENAMENX":
		return _CmdInfo{route: _RouteAllKeys}
	case "LMOVE", "BLMOVE", "SMOVE", "GEOSEARCHSTORE", "COPY", "TS.CREATERULE", "TS.DELETERULE":
		return _CmdInfo{route: _RouteTwoKeys}
	case "MSET", "MSETNX":
		return _CmdInfo{route: _RouteKeyPairs}
	case "MSETEX":
		return _CmdInfo{route: _RouteCountedPairs}
	case "TS.MADD":
		return _CmdInfo{route: _RouteKeyTriples}
	case "BLPOP", "BRPOP", "JSON.MGET":
		return _CmdInfo{route: _RouteTailOne}
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		return _CmdInfo{route: _RouteScript}
	case "LMPOP", "ZMPOP", "SINTERCARD", "ZINTERCARD", "ZINTER", "ZUNION", "ZDIFF",
		"TS.NRANGE", "TS.NREVRANGE":
		return _CmdInfo{route: _RouteCounted}
	case "ZINTERSTORE", "ZUNIONSTORE", "ZDIFFSTORE":
		return _CmdInfo{route: _RouteStoreCounted}
	case "BITOP":
		return _CmdInfo{route: _RouteBitOp}
	case "XGROUP":
		return _CmdInfo{route: _RouteXGroup}
	case "XINFO":
		return _CmdInfo{route: _RouteXInfo}
	case "XREAD", "XREADGROUP":
		return _CmdInfo{route: _RouteXRead}
	case "WATCH":
		return _CmdInfo{route: _RouteAllKeys, Set: _ConnWatchState}
	case "UNWATCH":
		return _CmdInfo{route: _RouteNoKey, Clear: _ConnWatchState}
	case "MULTI":
		return _CmdInfo{route: _RouteNoKey, Set: _ConnMultiState}
	case "EXEC", "DISCARD":
		return _CmdInfo{route: _RouteNoKey, Clear: _ConnWatchState | _ConnMultiState}
	case "PSUBSCRIBE", "SUBSCRIBE":
		return _CmdInfo{Set: _ConnSubscribeState, pubSub: true}
	case "SSUBSCRIBE":
		return _CmdInfo{route: _RouteAllKeys, Set: _ConnShardSubscribeState, pubSub: true}
	case "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE":
		return _CmdInfo{pubSub: true}
	case "MONITOR", "SELECT", "AUTH", "HELLO", "QUIT", "RESET", "READONLY", "READWRITE", "ASKING":
		return _CmdInfo{route: _RouteNoKey, Set: _ConnDiscardState}
	case "CLIENT":
		return _CmdInfo{route: _RouteNoKey, client: true}
	}
	return _CmdInfo{}
}

func changesClientState(arg any) bool {
	var sub string
	switch arg := arg.(type) {
	case string:
		sub = arg
	case []byte:
		sub = string(arg)
	default:
		// A custom Argument is only evaluated when encoding the command.
		return true
	}
	switch strings.ToUpper(sub) {
	case "CACHING", "REPLY", "SETNAME", "SETINFO", "TRACKING", "NO-EVICT", "NO-TOUCH":
		return true
	}
	return false
}

// CLIENT subcommands can be mutable []byte values. Inspect them at execution.
func (c *_Command) resolveClient() {
	if c.info.client {
		c.info.client = false
		if len(c.args) > 0 && changesClientState(c.args[0]) {
			c.info.Set = _ConnDiscardState
		}
	}
}
