package redix

import (
	"context"
	"slices"
	"strings"
)

type _CmdAPI struct{}

// Cmd builds Redis commands. Builders copy argument slices shallowly.
// Keep mutable argument values such as []byte stable during execution.
//
// The JSON, Bloom, and Search command groups are experimental and may change.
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
}

// Raw prepares a command for Exec and copies the argument slice. Keep mutable
// argument values such as []byte stable while Exec is running.
func (_CmdAPI) Raw(cmd string, args ...any) CmdRaw {
	return CmdRaw{cmd: cmd, args: slices.Clone(args)}
}

// Exec sends the command and returns its reply for typed queries.
// A cluster connection can follow redirects while establishing its initial binding.
func (c CmdRaw) Exec(conn Conn) BaseRes {
	return c.exec(baseCtx(), conn)
}

// ExecWithCtx executes the command with cancellation.
func (c CmdRaw) ExecWithCtx(ctx context.Context, conn Conn) BaseRes {
	return c.exec(ctx, conn)
}

func (c CmdRaw) exec(ctx context.Context, conn Conn) BaseRes {
	state := resPending
	if strings.EqualFold(c.cmd, "GET") {
		state = resGetting
	}
	return BaseRes{state: state, replyData: newReplyData(conn.exec(ctx, c.cmd, c.args...))}
}

// Send writes the command to the connection's output buffer.
func (c CmdRaw) Send(conn Conn) error { return conn.Send(c.cmd, c.args...) }

func (c CmdRaw) rawCmd() CmdRaw { return c }
