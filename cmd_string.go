package redix

import (
	"context"
	"slices"
)

// CmdSet holds the key, value, and options for a SET command. Each option
// method returns a copy. The last write condition and expiration take effect.
type CmdSet struct {
	key         string
	value       any
	expiryValue int64
	flags       _CmdFlags
}

// Set prepares a SET command for key and value.
func (_CmdAPI) Set(key string, value any) CmdSet {
	return CmdSet{key: key, value: value}
}

// NX sets the value only if the key does not exist.
func (s CmdSet) NX() CmdSet {
	s.flags = s.flags&^_SetCondition | _SetNX
	return s
}

// XX sets the value only if the key exists.
func (s CmdSet) XX() CmdSet {
	s.flags = s.flags&^_SetCondition | _SetXX
	return s
}

// EX sets the expiration in seconds.
func (s CmdSet) EX(seconds int64) CmdSet {
	return s.withExpiry(checkedExpirySeconds(_ExpiryEX, seconds))
}

// PX sets the expiration in milliseconds.
func (s CmdSet) PX(milliseconds int64) CmdSet { return s.withExpiry(_ExpiryPX, milliseconds) }

// EXAT sets the expiration as a Unix timestamp in seconds.
func (s CmdSet) EXAT(unixSeconds int64) CmdSet {
	return s.withExpiry(checkedExpirySeconds(_ExpiryEXAT, unixSeconds))
}

// PXAT sets the expiration as a Unix timestamp in milliseconds.
func (s CmdSet) PXAT(unixMilliseconds int64) CmdSet {
	return s.withExpiry(_ExpiryPXAT, unixMilliseconds)
}

// KeepTTL retains the key's existing expiration.
func (s CmdSet) KeepTTL() CmdSet { return s.withExpiry(_ExpiryKeepTTL, 0) }

func (s CmdSet) withExpiry(option _CmdFlags, value int64) CmdSet {
	s.flags, s.expiryValue = s.flags&^_SetExpiry|option, value
	return s
}

// Get returns the key's previous value as the SET reply.
func (s CmdSet) Get() CmdSet {
	s.flags |= _SetGet
	return s
}

func (s CmdSet) rawCmd() _Command {
	return _Command{cmd: "SET", key: s.key, value: s.value, expiryValue: s.expiryValue, flags: _CmdKey | _CmdSet | s.flags}
}

func (s CmdSet) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: s.rawCmd().exec(baseCtx(), ex)}}
}

func (s CmdSet) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: s.rawCmd().exec(ctx, ex)}}
}

func (s CmdSet) Send(conn Conn) error {
	return s.rawCmd().Send(conn)
}

// Strings.

// CmdGet prepares GET.
type CmdGet struct{ _BulkCmd[OneRes, _KeyArg] }

// Get prepares GET.
func (_CmdAPI) Get(key string) CmdGet {
	return CmdGet{withWriteTo(newKeyCmd[OneRes]("GET", key))}
}

// CmdGetDel prepares GETDEL.
type CmdGetDel struct{ _BulkCmd[OneRes, _KeyArg] }

func (_CmdAPI) GetDel(key string) CmdGetDel {
	return CmdGetDel{withWriteTo(newKeyCmd[OneRes]("GETDEL", key))}
}

// CmdGetEx prepares GETEX.
type CmdGetEx struct{ _BulkCmd[OneRes, _AnyArgs] }

func (_CmdAPI) GetEx(key string, options ...any) CmdGetEx {
	return CmdGetEx{withWriteTo(newAnyCmd[OneRes]("GETEX", concatArgs([]any{key}, options)...))}
}

// CmdMGet prepares MGET.
type CmdMGet struct{ _StrCmd[MGetRes] }

func (_CmdAPI) MGet(keys ...string) CmdMGet {
	return CmdMGet{newStrCmd[MGetRes]("MGET", keys)}
}

// CmdMSet prepares MSET.
type CmdMSet struct{ _AnyCmd[OneRes] }

func (_CmdAPI) MSet(pairs ...any) CmdMSet {
	return CmdMSet{newAnyCmd[OneRes]("MSET", slices.Clone(pairs)...)}
}

// CmdMSetNX prepares MSETNX.
type CmdMSetNX struct{ _AnyCmd[OneRes] }

func (_CmdAPI) MSetNX(pairs ...any) CmdMSetNX {
	return CmdMSetNX{newAnyCmd[OneRes]("MSETNX", slices.Clone(pairs)...)}
}

// CmdMSetEx sets multiple keys atomically with an optional shared expiration.
// Each option returns a copy. The last condition and expiration take effect.
type CmdMSetEx struct {
	pairs       []any
	condition   string
	expiry      _CmdFlags
	expiryValue int64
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
func (c CmdMSetEx) EX(seconds int64) CmdMSetEx {
	return c.withExpiry(checkedExpirySeconds(_ExpiryEX, seconds))
}

// PX sets the expiration in milliseconds.
func (c CmdMSetEx) PX(milliseconds int64) CmdMSetEx { return c.withExpiry(_ExpiryPX, milliseconds) }

// EXAT sets the expiration as a Unix timestamp in seconds.
func (c CmdMSetEx) EXAT(unixSeconds int64) CmdMSetEx {
	return c.withExpiry(checkedExpirySeconds(_ExpiryEXAT, unixSeconds))
}

// PXAT sets the expiration as a Unix timestamp in milliseconds.
func (c CmdMSetEx) PXAT(unixMilliseconds int64) CmdMSetEx {
	return c.withExpiry(_ExpiryPXAT, unixMilliseconds)
}

// KeepTTL retains the existing expiration of each key.
func (c CmdMSetEx) KeepTTL() CmdMSetEx { return c.withExpiry(_ExpiryKeepTTL, 0) }

func (c CmdMSetEx) withExpiry(option _CmdFlags, value int64) CmdMSetEx {
	c.expiry, c.expiryValue = option, value
	return c
}

func (c CmdMSetEx) rawCmd() _Command {
	if c.expiry == _ExpiryOverflow {
		return _Command{cmd: "MSETEX", flags: _ExpiryOverflow}
	}
	if len(c.pairs)%2 != 0 {
		// A trailing key could be interpreted as an option. Send invalid arity instead.
		return _Command{cmd: "MSETEX"}
	}
	args := make([]any, 1, 1+len(c.pairs)+3)
	args[0] = len(c.pairs) / 2
	args = append(args, c.pairs...)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	args = appendExpiry(args, c.expiry, c.expiryValue)
	return rawCommand("MSETEX", args...)
}

// Exec returns 1 when all keys were written and 0 when the condition failed.
func (c CmdMSetEx) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

// ExecWithCtx executes the command with cancellation.
func (c CmdMSetEx) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// Send writes the command to the connection's output buffer.
func (c CmdMSetEx) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdIncr prepares INCR.
type CmdIncr struct{ _KeyCmd[OneRes] }

func (_CmdAPI) Incr(key string) CmdIncr {
	return CmdIncr{newKeyCmd[OneRes]("INCR", key)}
}

// CmdIncrBy prepares INCRBY.
type CmdIncrBy struct{ _AnyCmd[OneRes] }

func (_CmdAPI) IncrBy(key string, amount int64) CmdIncrBy {
	return CmdIncrBy{newAnyCmd[OneRes]("INCRBY", key, amount)}
}

// CmdIncrByFloat prepares INCRBYFLOAT.
type CmdIncrByFloat struct{ _AnyCmd[OneRes] }

func (_CmdAPI) IncrByFloat(key string, amount float64) CmdIncrByFloat {
	return CmdIncrByFloat{newAnyCmd[OneRes]("INCRBYFLOAT", key, amount)}
}

// CmdDecr prepares DECR.
type CmdDecr struct{ _KeyCmd[OneRes] }

func (_CmdAPI) Decr(key string) CmdDecr {
	return CmdDecr{newKeyCmd[OneRes]("DECR", key)}
}

// CmdDecrBy prepares DECRBY.
type CmdDecrBy struct{ _AnyCmd[OneRes] }

func (_CmdAPI) DecrBy(key string, amount int64) CmdDecrBy {
	return CmdDecrBy{newAnyCmd[OneRes]("DECRBY", key, amount)}
}

// CmdAppend prepares APPEND.
type CmdAppend struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Append(key string, value any) CmdAppend {
	return CmdAppend{newAnyCmd[OneRes]("APPEND", key, value)}
}

// CmdStrLen prepares STRLEN.
type CmdStrLen struct{ _KeyCmd[OneRes] }

func (_CmdAPI) StrLen(key string) CmdStrLen {
	return CmdStrLen{newKeyCmd[OneRes]("STRLEN", key)}
}

// CmdGetRange prepares GETRANGE.
type CmdGetRange struct{ _BulkCmd[OneRes, _AnyArgs] }

func (_CmdAPI) GetRange(key string, start, stop int64) CmdGetRange {
	return CmdGetRange{withWriteTo(newAnyCmd[OneRes]("GETRANGE", key, start, stop))}
}

// CmdSetRange prepares SETRANGE.
type CmdSetRange struct{ _AnyCmd[OneRes] }

func (_CmdAPI) SetRange(key string, offset int64, value any) CmdSetRange {
	return CmdSetRange{newAnyCmd[OneRes]("SETRANGE", key, offset, value)}
}
