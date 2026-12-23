package redix

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// CmdAPI builds Redis commands.
type CmdAPI struct{}

// Cmd builds Redis commands. Builders copy argument slices shallowly.
// Keep mutable argument values such as []byte stable during execution.
// Only the last expiration option is sent, in its original unit.
// If EX or EXAT would overflow int64 milliseconds, execution fails before
// sending the command with an error wrapping strconv.ErrRange.
//
// The Search and Time Series command groups are experimental and may change.
//
// # Deprecated commands
//
// Redis or Valkey marks the following commands as deprecated. Use the listed
// replacements. Cmd.Raw can send legacy commands on servers that support them.
//
//   - SETEX, PSETEX, SETNX, GETSET use SET with EX, PX, NX, GET, respectively.
//   - SUBSTR uses GETRANGE. HMSET uses HSET with field-value pairs.
//   - RPOPLPUSH and BRPOPLPUSH use LMOVE and BLMOVE with RIGHT LEFT, respectively.
//   - GEORADIUS, GEORADIUS_RO, GEORADIUSBYMEMBER, GEORADIUSBYMEMBER_RO use
//     GEOSEARCH with BYRADIUS. Use FROMMEMBER for the BYMEMBER forms and
//     GEOSEARCHSTORE to store results.
//   - ZRANGEBYLEX, ZRANGEBYSCORE, ZREVRANGE, ZREVRANGEBYLEX, ZREVRANGEBYSCORE
//     use ZRANGE with BYLEX, BYSCORE, or REV as appropriate.
//   - CLUSTER SLAVES uses CLUSTER REPLICAS. Redis deprecates CLUSTER SLOTS in
//     favor of CLUSTER SHARDS.
//   - SLAVEOF uses REPLICAOF. QUIT uses Conn.Close.
var Cmd CmdAPI

// CmdRaw holds an arbitrary Redis command and its arguments.
type CmdRaw struct{ _AnyArgs }

// _Command is the transient wire description. Builders and pipelines can
// store a smaller representation until the command is actually sent.
type _Command struct {
	cmd    string
	key    string
	args   []any
	words  []string
	value  any
	expiry int64
	stream *_BulkStream
	flags  _CmdFlags
	info   _CmdInfo
}

// Builders keep keys and strings in their native form until the wire write.
// The flags also distinguish an empty key or nil SET value from an absent one.
type _CmdFlags uint16

const (
	_CmdKey _CmdFlags = 1 << iota
	_CmdWordsFirst
	_CmdKeyCount
	_CmdSet
	_SetNX
	_SetXX
	_SetGet
	_ExpiryEX
	_ExpiryPX
	_ExpiryEXAT
	_ExpiryPXAT
	_ExpiryKeepTTL
	_ExpiryPersist
	_ExpiryOverflow
	_CmdPrepared
	_SetCondition    = _SetNX | _SetXX
	_ExpiryWithValue = _ExpiryEX | _ExpiryPX | _ExpiryEXAT | _ExpiryPXAT
	_SetExpiry       = _ExpiryWithValue | _ExpiryKeepTTL | _ExpiryOverflow
)

var _ErrExpiryOverflow = fmt.Errorf("redix: expiration in milliseconds: %w", strconv.ErrRange)

// Redis stores expirations in milliseconds. A later option clears an earlier overflow.
func checkedExpirySeconds(option _CmdFlags, seconds int64) (_CmdFlags, int64) {
	if seconds < math.MinInt64/1000 || seconds > math.MaxInt64/1000 {
		return _ExpiryOverflow, 0
	}
	return option, seconds
}

// SET encodes its options directly. The other builders append them to args.
func appendExpiry(args []any, option _CmdFlags, value int64) []any {
	switch option {
	case _ExpiryEX:
		return append(args, "EX", value)
	case _ExpiryPX:
		return append(args, "PX", value)
	case _ExpiryEXAT:
		return append(args, "EXAT", value)
	case _ExpiryPXAT:
		return append(args, "PXAT", value)
	case _ExpiryKeepTTL:
		return append(args, "KEEPTTL")
	case _ExpiryPersist:
		return append(args, "PERSIST")
	}
	return args
}

// rawCommand borrows args for the duration of an internal call.
func rawCommand(cmd string, args ...any) _Command {
	return newAnyArgs(cmd, args).rawCmd()
}

// newRaw retains args. Pass a private argument slice when building reusable commands.
func newRaw(cmd string, args ...any) CmdRaw {
	return CmdRaw{newAnyArgs(cmd, args)}
}

// Raw prepares a command for Exec and copies the argument slice. Keep mutable
// argument values such as []byte stable while Exec is running.
func (CmdAPI) Raw(cmd string, args ...any) CmdRaw {
	return newRaw(cmd, slices.Clone(args)...)
}

// Exec sends the command and returns its reply for typed queries.
// A cluster connection can follow redirects while establishing its initial binding.
func (c CmdRaw) Exec(ex Executor) BaseRes {
	return c.rawCmd().exec(baseCtx(), ex)
}

// ExecWithCtx executes the command with cancellation.
func (c CmdRaw) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	return c.rawCmd().exec(ctx, ex)
}

// WriteTo executes a command that returns one bulk string, such as DUMP.
// A null reply returns (0, false, nil). An empty string is present.
func (c CmdRaw) WriteTo(ex Executor, w io.Writer) (n int64, present bool, err error) {
	return c.WriteToWithCtx(baseCtx(), ex, w)
}

// WriteToWithCtx is WriteTo with cancellation. It waits for any active Write to return.
func (c CmdRaw) WriteToWithCtx(ctx context.Context, ex Executor, w io.Writer) (int64, bool, error) {
	return c.rawCmd().writeTo(ctx, ex, w)
}

func (c _Command) writeTo(ctx context.Context, ex Executor, w io.Writer) (int64, bool, error) {
	if w == nil || c.cmd == "" {
		return 0, false, errors.New("redix: WriteTo requires a command and a writer")
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	dst := &_BulkStream{ctx: ctx, w: w}
	c.stream = dst
	reply, _, err := c.run(ctx, ex)
	if err == nil && !dst.present && reply.Kind() != KindNull {
		err = reply.convErr(reply.Kind(), "bulk string")
	}
	return dst.n, dst.present, err
}

func (c _Command) exec(ctx context.Context, ex Executor) BaseRes {
	reply, proto, err := c.run(ctx, ex)
	res := newBaseRes(reply, err)
	res.proto = proto
	return res
}

func (c *_Command) sendError() error {
	if c.info.pubSub {
		return _ErrPubSubCmd
	}
	if c.flags&_ExpiryOverflow != 0 {
		return _ErrExpiryOverflow
	}
	return nil
}

func isScalarArg(arg any) bool {
	switch arg.(type) {
	case string, []byte,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64,
		bool, nil:
		return true
	}
	return false
}

func unsupportedArgErr(arg any) error {
	return fmt.Errorf("redix: unsupported argument type %T (use redix.JSON or implement Argument)", arg)
}

// prepare validates argument types and pre-encodes any Argument values before
// any bytes are written to a connection. It copies args lazily so reusable
// command builders are never mutated.
func (q *_Command) prepare() error {
	if q.flags&_CmdPrepared != 0 {
		return nil
	}
	if q.flags&_CmdSet != 0 {
		if !isScalarArg(q.value) {
			arg, ok := q.value.(Argument)
			if !ok {
				return unsupportedArgErr(q.value)
			}
			encoded, err := arg.AppendRedisArg(nil)
			if err != nil {
				return err
			}
			q.value = encoded
		}
	}
	cloned := false
	for i, a := range q.args {
		if isScalarArg(a) {
			continue
		}
		arg, ok := a.(Argument)
		if !ok {
			return unsupportedArgErr(a)
		}
		encoded, err := arg.AppendRedisArg(nil)
		if err != nil {
			return err
		}
		if !cloned {
			q.args = slices.Clone(q.args)
			cloned = true
		}
		q.args[i] = encoded
	}
	q.flags |= _CmdPrepared
	return nil
}

func (c _Command) run(ctx context.Context, ex Executor) (Value, Protocol, error) {
	if ex == nil {
		return Value{}, 0, ErrNoConn
	}
	if err := c.sendError(); err != nil {
		return Value{}, 0, err
	}
	// Reject session commands before waiting for a pool slot.
	c.resolveClient()
	if c.cmd == "" || c.info.Set|c.info.Clear != 0 {
		if _, ok := ex.(Conn); !ok {
			return Value{}, 0, ErrNeedsConn
		}
	}
	if err := c.prepare(); err != nil {
		return Value{}, 0, err
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	if cluster, readOnly, ok := unwrapClusterExec(ex); ok {
		if cluster == nil {
			return Value{}, 0, ErrNoConn
		}
		cluster.mu.RLock()
		err := cluster.err
		cluster.mu.RUnlock()
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return Value{}, 0, err
		}
		var cc _ClusterConn
		cc.cluster = cluster
		cc.readOnly = readOnly
		defer cc.CloseQuiet()
		reply, execErr := cc.exec(ctx, c)
		return reply, connProtocol(&cc), execErr
	}
	maxRetries, maxStaleRetries := 0, 0
	if pool, ok := ex.(*Pool); ok {
		maxRetries = pool.maxRetries
		if maxRetries > 0 {
			maxStaleRetries = max(pool.maxIdle, 1) + 1
		}
	}
	freshAttempts, staleRetries := 0, 0
	for {
		reply, proto, release, reused, execErr := c.execOnce(ctx, ex)
		if execErr == nil {
			return reply, proto, nil
		}
		if !release || ctx.Err() != nil ||
			(c.stream != nil && c.stream.present) || !isRetryableNetErr(execErr) {
			return reply, proto, execErr
		}
		if reused && staleRetries < maxStaleRetries {
			staleRetries++
			continue
		}
		if freshAttempts < maxRetries {
			freshAttempts++
			continue
		}
		return reply, proto, execErr
	}
}

func (c _Command) execOnce(ctx context.Context, ex Executor) (Value, Protocol, bool, bool, error) {
	conn, release, err := ex.connForExec(ctx)
	if err != nil {
		return Value{}, 0, false, false, err
	}
	if release {
		defer conn.CloseQuiet()
	}
	reused := false
	if ac, ok := conn.(*_ActiveConn); ok {
		reused = ac.reused
	}
	reply, execErr := conn.exec(ctx, c)
	return reply, connProtocol(conn), release, reused, execErr
}

func isRetryableNetErr(err error) bool {
	if err == nil || isServerError(err) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrClosed) || errors.Is(err, ErrPoolExhausted) ||
		errors.Is(err, ErrNoConn) || errors.Is(err, ErrNeedsConn) {
		return false
	}
	if _, ok := errors.AsType[_ProtocolError](err); ok {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	if netErr, ok := errors.AsType[net.Error](err); ok {
		return !netErr.Timeout()
	}
	return false
}

func (c _Command) rawCmd() _Command { return c }

func (c _Command) Send(conn Conn) error {
	if conn == nil {
		return ErrNoConn
	}
	if err := c.sendError(); err != nil {
		return err
	}
	if err := c.prepare(); err != nil {
		return err
	}
	switch conn.(type) {
	case *_ActiveConn, *_ClusterConn:
		return conn.sendWithCtx(baseCtx(), c)
	default:
		// Preserve Send overrides on user wrappers embedding Conn.
		return conn.Send(c.cmd, c.sendArgs()...)
	}
}

// sendArgs materializes the public variadic form only for external Conn wrappers.
func (c *_Command) sendArgs() []any {
	if c.flags&^_CmdPrepared == 0 && len(c.words) == 0 {
		return c.args
	}
	var options [3]string
	words := c.stringArgs(&options)
	args := make([]any, 0, c.argCount(words))
	if c.flags&_CmdKey != 0 {
		args = append(args, c.key)
	}
	if c.flags&_CmdSet != 0 {
		args = append(args, c.value)
	}
	if c.flags&_CmdKeyCount != 0 {
		args = append(args, len(words))
	}
	if c.flags&_CmdWordsFirst == 0 {
		args = append(args, c.args...)
	}
	for _, word := range words {
		args = append(args, word)
	}
	if c.flags&_CmdWordsFirst != 0 {
		args = append(args, c.args...)
	}
	if c.flags&_ExpiryWithValue != 0 {
		args = append(args, c.expiry)
	}
	return args
}

func (c *_Command) argCount(words []string) int {
	n := len(c.args) + len(words)
	if c.flags&_CmdKey != 0 {
		n++
	}
	if c.flags&_CmdKeyCount != 0 {
		n++
	}
	if c.flags&_CmdSet != 0 {
		n++
	}
	if c.flags&_ExpiryWithValue != 0 {
		n++
	}
	return n
}

// SET has at most three option names. Keep them on the writer's stack.
func (c *_Command) stringArgs(options *[3]string) []string {
	if c.flags&_CmdSet == 0 {
		return c.words
	}
	words := options[:0]
	switch c.flags & _SetCondition {
	case _SetNX:
		words = append(words, "NX")
	case _SetXX:
		words = append(words, "XX")
	}
	if c.flags&_SetGet != 0 {
		words = append(words, "GET")
	}
	switch c.flags & _SetExpiry {
	case _ExpiryEX:
		return append(words, "EX")
	case _ExpiryPX:
		return append(words, "PX")
	case _ExpiryEXAT:
		return append(words, "EXAT")
	case _ExpiryPXAT:
		return append(words, "PXAT")
	case _ExpiryKeepTTL:
		return append(words, "KEEPTTL")
	}
	return words
}

// Typed results share Err, Get, GetJSON and Take and add decoders for their reply shape.
type _CmdReply struct{ base BaseRes }

// Err returns the command error without decoding or consuming the reply.
func (r _CmdReply) Err() error { return r.base.Err() }

// Get preserves the result. Strings and bytes are copied. Get[Value] returns
// a read-only view for repeated or nested decoding. Null returns present=false.
func (r _CmdReply) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// GetJSON decodes a JSON bulk string into T using encoding/json/v2.
// A null Redis reply returns (zero, false, nil). JSON null is decoded as present.
// See BaseRes.GetJSON for cjson empty-array handling.
func (r _CmdReply) GetJSON[T any](options ...json.Options) (T, bool, error) {
	return r.base.GetJSON[T](options...)
}

// GetStruct decodes a RESP3 map, array, or set into T using `json` struct tags.
// See BaseRes.GetStruct for caveats. Calling GetStruct on a RESP2 connection
// returns an error. This API is experimental.
func (r _CmdReply) GetStruct[T any]() (T, bool, error) {
	return r.base.GetStruct[T]()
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

func (r MGetRes) MGetJSON[T any](options ...json.Options) ([]T, []bool, error) {
	return r.base.MGetJSON[T](options...)
}

// MapRes decodes key-value replies in either RESP version.
type MapRes struct{ _CmdReply }

func (r MapRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

// MGetT2 returns each key-value pair and its parallel presence flags in reply order.
func (r MapRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return r.base.MGetT2[R0, R1]()
}

// ScanRes decodes a cursor and a collection with GetT2[uint64, Value].
// For ZSCAN, decode the second field with MGetT2[string, float64].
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
	_RouteTimeoutCounted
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
	case "LMOVE", "BLMOVE", "BRPOPLPUSH", "SMOVE", "GEOSEARCHSTORE", "COPY", "TS.CREATERULE", "TS.DELETERULE":
		return _CmdInfo{route: _RouteTwoKeys}
	case "MSET", "MSETNX":
		return _CmdInfo{route: _RouteKeyPairs}
	case "MSETEX":
		return _CmdInfo{route: _RouteCountedPairs}
	case "TS.MADD":
		return _CmdInfo{route: _RouteKeyTriples}
	case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX", "JSON.MGET":
		return _CmdInfo{route: _RouteTailOne}
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		return _CmdInfo{route: _RouteScript}
	case "LMPOP", "ZMPOP", "SINTERCARD", "ZINTERCARD", "ZINTER", "ZUNION", "ZDIFF",
		"TS.NRANGE", "TS.NREVRANGE":
		return _CmdInfo{route: _RouteCounted}
	case "BLMPOP", "BZMPOP":
		return _CmdInfo{route: _RouteTimeoutCounted}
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

// blockingTimeout reports whether q is a Redis blocking command and returns its
// server-side block duration. A duration of 0 with ok == true means the server
// blocks indefinitely.
func (q *_Command) blockingTimeout() (time.Duration, bool) {
	switch strings.ToUpper(q.cmd) {
	case "BLPOP", "BRPOP", "BRPOPLPUSH", "BLMOVE", "BZPOPMIN", "BZPOPMAX":
		if len(q.args) == 0 {
			return 0, false
		}
		return parseTimeoutSeconds(q.args[len(q.args)-1])
	case "BLMPOP", "BZMPOP":
		if len(q.args) > 0 {
			return parseTimeoutSeconds(q.args[0])
		}
		if len(q.words) > 0 {
			return parseTimeoutSeconds(q.words[0])
		}
		return 0, false
	case "XREAD", "XREADGROUP", "TS.READ":
		for i := 0; i < len(q.args); i++ {
			token, ok := argAsString(q.args[i])
			if !ok {
				continue
			}
			if strings.EqualFold(token, "STREAMS") {
				return 0, false
			}
			if strings.EqualFold(token, "BLOCK") && i+1 < len(q.args) {
				return parseTimeoutMillis(q.args[i+1])
			}
		}
		return 0, false
	case "WAIT", "WAITAOF":
		if len(q.args) == 0 {
			return 0, false
		}
		return parseTimeoutMillis(q.args[len(q.args)-1])
	default:
		return 0, false
	}
}

func argAsFloat64(arg any) (float64, bool) {
	switch v := arg.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case string:
		f, err := strconv.ParseFloat(v, 64)
		return f, err == nil
	case []byte:
		f, err := strconv.ParseFloat(string(v), 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func parseTimeoutSeconds(arg any) (time.Duration, bool) {
	secs, ok := argAsFloat64(arg)
	if !ok || math.IsNaN(secs) {
		return 0, false
	}
	if secs <= 0 {
		return 0, true
	}
	const maxSecs = float64(math.MaxInt64) / float64(time.Second)
	if secs >= maxSecs {
		return math.MaxInt64, true
	}
	return time.Duration(math.Ceil(secs * float64(time.Second))), true
}

func parseTimeoutMillis(arg any) (time.Duration, bool) {
	ms, ok := argAsFloat64(arg)
	if !ok || math.IsNaN(ms) {
		return 0, false
	}
	if ms <= 0 {
		return 0, true
	}
	const maxMs = float64(math.MaxInt64) / float64(time.Millisecond)
	if ms >= maxMs {
		return math.MaxInt64, true
	}
	return time.Duration(math.Ceil(ms * float64(time.Millisecond))), true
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
