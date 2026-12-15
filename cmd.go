package redix

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
)

// CmdAPI builds Redis commands.
type CmdAPI struct{}

// Cmd builds Redis commands. Builders copy argument slices shallowly.
// Keep mutable argument values such as []byte stable during execution.
// Only the last expiration option is sent, in its original unit.
// If EX or EXAT would overflow int64 milliseconds, execution fails before
// sending the command with an error wrapping strconv.ErrRange.
//
// The JSON, Bloom, Search, and Time Series command groups are experimental
// and may change.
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
	cmd         string
	key         string
	args        []any
	words       []string
	value       any
	expiryValue int64
	stream      *_BulkStream
	flags       _CmdFlags
	info        _CmdInfo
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
	reply, err := c.run(ctx, ex)
	if err == nil && !dst.present && reply.Kind() != KindNull {
		err = reply.convErr(reply.Kind(), "bulk string")
	}
	return dst.n, dst.present, err
}

func (c _Command) exec(ctx context.Context, ex Executor) BaseRes {
	return newBaseRes(c.run(ctx, ex))
}

func execCmd(ctx context.Context, ex Executor, cmd string, args ...any) (Value, error) {
	return rawCommand(cmd, args...).run(ctx, ex)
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

func (c _Command) run(ctx context.Context, ex Executor) (Value, error) {
	if ex == nil {
		return Value{}, _ErrNoConn
	}
	if err := c.sendError(); err != nil {
		return Value{}, err
	}
	// Reject session commands before waiting for a pool slot.
	c.resolveClient()
	if c.cmd == "" || c.info.Set|c.info.Clear != 0 {
		if _, ok := ex.(Conn); !ok {
			return Value{}, _ErrNeedsConn
		}
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	conn, release, err := ex.connForExec(ctx)
	if err != nil {
		return Value{}, err
	}
	if release {
		defer conn.Close()
	}
	return conn.exec(ctx, c)
}

// Send writes the command to the connection's output buffer.
func (c CmdRaw) Send(conn Conn) error { return c.rawCmd().Send(conn) }

func (c _Command) rawCmd() _Command { return c }

func (c _Command) Send(conn Conn) error {
	if conn == nil {
		return _ErrNoConn
	}
	if err := c.sendError(); err != nil {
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
	if c.flags == 0 && len(c.words) == 0 {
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
		args = append(args, c.expiryValue)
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
