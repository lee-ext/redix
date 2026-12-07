package redix

import (
	"context"
	"slices"
)

// CmdSet holds the key, value, and options for a SET command. Each option
// method returns a copy. The last write condition and expiration take effect.
type CmdSet struct {
	key       string
	value     any
	condition string
	expiry    string
	ttl       int64
	get       bool
}

// Set prepares a SET command for key and value.
// Use Set with EX, PX, or NX in place of SETEX, PSETEX, or SETNX, respectively.
func (_CmdAPI) Set(key string, value any) CmdSet {
	return CmdSet{key: key, value: value}
}

// NX sets the value only if the key does not exist.
func (s CmdSet) NX() CmdSet {
	s.condition = "NX"
	return s
}

// XX sets the value only if the key exists.
func (s CmdSet) XX() CmdSet {
	s.condition = "XX"
	return s
}

// EX sets the expiration in seconds.
func (s CmdSet) EX(seconds int64) CmdSet { return s.withExpiry("EX", seconds) }

// PX sets the expiration in milliseconds.
func (s CmdSet) PX(milliseconds int64) CmdSet { return s.withExpiry("PX", milliseconds) }

// EXAT sets the expiration as a Unix timestamp in seconds.
func (s CmdSet) EXAT(seconds int64) CmdSet { return s.withExpiry("EXAT", seconds) }

// PXAT sets the expiration as a Unix timestamp in milliseconds.
func (s CmdSet) PXAT(milliseconds int64) CmdSet { return s.withExpiry("PXAT", milliseconds) }

// KeepTTL retains the key's existing expiration.
func (s CmdSet) KeepTTL() CmdSet { return s.withExpiry("KEEPTTL", 0) }

func (s CmdSet) withExpiry(option string, n int64) CmdSet {
	s.expiry, s.ttl = option, n
	return s
}

// Get returns the key's previous value as the SET reply.
func (s CmdSet) Get() CmdSet {
	s.get = true
	return s
}

func (s CmdSet) rawCmd() CmdRaw {
	args := make([]any, 2, 6)
	args[0], args[1] = s.key, s.value
	if s.condition != "" {
		args = append(args, s.condition)
	}
	if s.get {
		args = append(args, "GET")
	}
	if s.expiry != "" {
		args = append(args, s.expiry)
		if s.expiry != "KEEPTTL" {
			args = append(args, s.ttl)
		}
	}
	return CmdRaw{cmd: "SET", args: args}
}

func (s CmdSet) Exec(conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: s.rawCmd()}).Exec(conn)
}

func (s CmdSet) ExecWithCtx(ctx context.Context, conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: s.rawCmd()}).ExecWithCtx(ctx, conn)
}

func (s CmdSet) Send(conn Conn) error {
	return s.rawCmd().Send(conn)
}

// Strings.

// CmdGet prepares GET.
type CmdGet struct{ cmdSpec[OneRes] }

// Get prepares GET. Decode its Exec or ExecWithCtx result with Get[[]byte]
// or Get[string] to use the reply payload without copying it.
func (_CmdAPI) Get(key string) CmdGet {
	return CmdGet{newCmd[OneRes]("GET", key)}
}

// CmdGetDel prepares GETDEL.
type CmdGetDel struct{ cmdSpec[OneRes] }

func (_CmdAPI) GetDel(key string) CmdGetDel {
	return CmdGetDel{newCmd[OneRes]("GETDEL", key)}
}

// CmdGetEx prepares GETEX.
type CmdGetEx struct{ cmdSpec[OneRes] }

func (_CmdAPI) GetEx(key string, options ...any) CmdGetEx {
	return CmdGetEx{newCmd[OneRes]("GETEX", cmdArgs([]any{key}, options)...)}
}

// CmdMGet prepares MGET.
type CmdMGet struct{ cmdSpec[MGetRes] }

func (_CmdAPI) MGet(keys ...string) CmdMGet {
	return CmdMGet{newCmd[MGetRes]("MGET", cmdArgs(nil, keys)...)}
}

// CmdMSet prepares MSET.
type CmdMSet struct{ cmdSpec[OneRes] }

func (_CmdAPI) MSet(pairs ...any) CmdMSet {
	return CmdMSet{newCmd[OneRes]("MSET", cmdArgs(nil, pairs)...)}
}

// CmdMSetNX prepares MSETNX.
type CmdMSetNX struct{ cmdSpec[OneRes] }

func (_CmdAPI) MSetNX(pairs ...any) CmdMSetNX {
	return CmdMSetNX{newCmd[OneRes]("MSETNX", cmdArgs(nil, pairs)...)}
}

// CmdMSetEx sets multiple keys atomically with an optional shared expiration.
// Each option returns a copy. The last condition and expiration take effect.
type CmdMSetEx struct {
	pairs     []any
	condition string
	expiry    string
	ttl       int64
}

// MSetEx accepts alternating keys and values and calculates numkeys from the pairs.
// It requires Valkey 9.1+ or Redis 8.4+.
func (_CmdAPI) MSetEx(pairs ...any) CmdMSetEx {
	return CmdMSetEx{pairs: slices.Clone(pairs)}
}

// NX sets the keys only if none of them exist.
func (c CmdMSetEx) NX() CmdMSetEx {
	c.condition = "NX"
	return c
}

// XX sets the keys only if all of them exist.
func (c CmdMSetEx) XX() CmdMSetEx {
	c.condition = "XX"
	return c
}

// EX sets the expiration in seconds.
func (c CmdMSetEx) EX(seconds int64) CmdMSetEx { return c.withExpiry("EX", seconds) }

// PX sets the expiration in milliseconds.
func (c CmdMSetEx) PX(milliseconds int64) CmdMSetEx { return c.withExpiry("PX", milliseconds) }

// EXAT sets the expiration as a Unix timestamp in seconds.
func (c CmdMSetEx) EXAT(seconds int64) CmdMSetEx { return c.withExpiry("EXAT", seconds) }

// PXAT sets the expiration as a Unix timestamp in milliseconds.
func (c CmdMSetEx) PXAT(milliseconds int64) CmdMSetEx { return c.withExpiry("PXAT", milliseconds) }

// KeepTTL retains the existing expiration of each key.
func (c CmdMSetEx) KeepTTL() CmdMSetEx { return c.withExpiry("KEEPTTL", 0) }

func (c CmdMSetEx) withExpiry(option string, ttl int64) CmdMSetEx {
	c.expiry, c.ttl = option, ttl
	return c
}

func (c CmdMSetEx) rawCmd() CmdRaw {
	if len(c.pairs)%2 != 0 {
		// A trailing key could be interpreted as an option. Send invalid arity instead.
		return CmdRaw{cmd: "MSETEX"}
	}
	args := make([]any, 1, 1+len(c.pairs)+3)
	args[0] = len(c.pairs) / 2
	args = append(args, c.pairs...)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	if c.expiry != "" {
		args = append(args, c.expiry)
		if c.expiry != "KEEPTTL" {
			args = append(args, c.ttl)
		}
	}
	return CmdRaw{cmd: "MSETEX", args: args}
}

// Exec returns 1 when all keys were written and 0 when the condition failed.
func (c CmdMSetEx) Exec(conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: c.rawCmd()}).Exec(conn)
}

// ExecWithCtx executes the command with cancellation.
func (c CmdMSetEx) ExecWithCtx(ctx context.Context, conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
}

// Send writes the command to the connection's output buffer.
func (c CmdMSetEx) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdIncr prepares INCR.
type CmdIncr struct{ cmdSpec[OneRes] }

func (_CmdAPI) Incr(key string) CmdIncr {
	return CmdIncr{newCmd[OneRes]("INCR", key)}
}

// CmdIncrBy prepares INCRBY.
type CmdIncrBy struct{ cmdSpec[OneRes] }

func (_CmdAPI) IncrBy(key string, amount int64) CmdIncrBy {
	return CmdIncrBy{newCmd[OneRes]("INCRBY", key, amount)}
}

// CmdIncrByFloat prepares INCRBYFLOAT.
type CmdIncrByFloat struct{ cmdSpec[OneRes] }

func (_CmdAPI) IncrByFloat(key string, amount float64) CmdIncrByFloat {
	return CmdIncrByFloat{newCmd[OneRes]("INCRBYFLOAT", key, amount)}
}

// CmdDecr prepares DECR.
type CmdDecr struct{ cmdSpec[OneRes] }

func (_CmdAPI) Decr(key string) CmdDecr {
	return CmdDecr{newCmd[OneRes]("DECR", key)}
}

// CmdDecrBy prepares DECRBY.
type CmdDecrBy struct{ cmdSpec[OneRes] }

func (_CmdAPI) DecrBy(key string, amount int64) CmdDecrBy {
	return CmdDecrBy{newCmd[OneRes]("DECRBY", key, amount)}
}

// CmdAppend prepares APPEND.
type CmdAppend struct{ cmdSpec[OneRes] }

func (_CmdAPI) Append(key string, value any) CmdAppend {
	return CmdAppend{newCmd[OneRes]("APPEND", key, value)}
}

// CmdStrLen prepares STRLEN.
type CmdStrLen struct{ cmdSpec[OneRes] }

func (_CmdAPI) StrLen(key string) CmdStrLen {
	return CmdStrLen{newCmd[OneRes]("STRLEN", key)}
}

// CmdGetRange prepares GETRANGE.
type CmdGetRange struct{ cmdSpec[OneRes] }

func (_CmdAPI) GetRange(key string, start, stop int64) CmdGetRange {
	return CmdGetRange{newCmd[OneRes]("GETRANGE", key, start, stop)}
}

// CmdSetRange prepares SETRANGE.
type CmdSetRange struct{ cmdSpec[OneRes] }

func (_CmdAPI) SetRange(key string, offset int64, value any) CmdSetRange {
	return CmdSetRange{newCmd[OneRes]("SETRANGE", key, offset, value)}
}
