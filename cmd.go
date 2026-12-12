package redix

import (
	"context"
	"slices"
)

type _CmdAPI struct{}

// Cmd builds Redis commands. Builders copy argument slices shallowly.
// Keep mutable argument values such as []byte stable during execution.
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
var Cmd _CmdAPI

// CmdRaw holds an arbitrary Redis command and its arguments.
type CmdRaw struct {
	cmd  string
	args []any
	info cmdInfo
}

// command is the transient wire description. Builders and pipelines can
// store a smaller representation until the command is actually sent.
type command struct {
	cmd   string
	key   string
	args  []any
	words []string
	value any
	ttl   int64
	flags cmdFlags
	info  cmdInfo
}

// Builders keep keys and strings in their native form until the wire write.
// The flags also distinguish an empty key or nil SET value from an absent one.
type cmdFlags uint16

const (
	_CmdKey cmdFlags = 1 << iota
	_CmdWordsFirst
	_CmdKeyCount
	_CmdSet
	_SetNX
	_SetXX
	_SetGet
	_SetEX
	_SetPX
	_SetEXAT
	_SetPXAT
	_SetKeepTTL
	_SetCondition = _SetNX | _SetXX
	_SetWithTTL   = _SetEX | _SetPX | _SetEXAT | _SetPXAT
	_SetExpiry    = _SetWithTTL | _SetKeepTTL
)

// rawCommand borrows args for the duration of an internal call.
func rawCommand(cmd string, args ...any) command {
	return newRaw(cmd, args...).rawCmd()
}

// newRaw retains args. Pass a private argument slice when building reusable commands.
func newRaw(cmd string, args ...any) CmdRaw {
	return CmdRaw{cmd: cmd, args: args, info: lookupCmdInfo(cmd)}
}

// Raw prepares a command for Exec and copies the argument slice. Keep mutable
// argument values such as []byte stable while Exec is running.
func (_CmdAPI) Raw(cmd string, args ...any) CmdRaw {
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

func (c command) exec(ctx context.Context, ex Executor) BaseRes {
	return newBaseRes(c.run(ctx, ex))
}

func execCmd(ctx context.Context, ex Executor, cmd string, args ...any) (Value, error) {
	return rawCommand(cmd, args...).run(ctx, ex)
}

func (c command) run(ctx context.Context, ex Executor) (Value, error) {
	if ex == nil {
		return Value{}, _ErrNoConn
	}
	if c.info.pubSub {
		return Value{}, _ErrPubSubCmd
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

func (c CmdRaw) rawCmd() command  { return command{cmd: c.cmd, args: c.args, info: c.info} }
func (c command) rawCmd() command { return c }

func (c command) Send(conn Conn) error {
	if conn == nil {
		return _ErrNoConn
	}
	if c.info.pubSub {
		return _ErrPubSubCmd
	}
	switch conn.(type) {
	case *activeConn, *clusterConn:
		return conn.sendWithCtx(baseCtx(), c)
	default:
		// Preserve Send overrides on user wrappers embedding Conn.
		return conn.Send(c.cmd, c.sendArgs()...)
	}
}

// sendArgs materializes the public variadic form only for external Conn wrappers.
func (c *command) sendArgs() []any {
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
	if c.flags&_SetWithTTL != 0 {
		args = append(args, c.ttl)
	}
	return args
}

func (c *command) argCount(words []string) int {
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
	if c.flags&_SetWithTTL != 0 {
		n++
	}
	return n
}

// SET has at most three option names. Keep them on the writer's stack.
func (c *command) stringArgs(options *[3]string) []string {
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
	case _SetEX:
		return append(words, "EX")
	case _SetPX:
		return append(words, "PX")
	case _SetEXAT:
		return append(words, "EXAT")
	case _SetPXAT:
		return append(words, "PXAT")
	case _SetKeepTTL:
		return append(words, "KEEPTTL")
	}
	return words
}
