package redix

import (
	"context"
	"slices"
)

// Hashes.

// CmdHSet prepares HSET.
type CmdHSet struct{ _AnyCmd[OneRes] }

func (CmdAPI) HSet(key string, pairs ...any) CmdHSet {
	return CmdHSet{newAnyCmd[OneRes]("HSET", concatArgs([]any{key}, pairs)...)}
}

// CmdHSetNX prepares HSETNX.
type CmdHSetNX struct{ _AnyCmd[OneRes] }

func (CmdAPI) HSetNX(key, field string, value any) CmdHSetNX {
	return CmdHSetNX{newAnyCmd[OneRes]("HSETNX", key, field, value)}
}

// CmdHGet prepares HGET.
type CmdHGet struct{ _BulkCmd[OneRes, _StrArgs] }

func (CmdAPI) HGet(key, field string) CmdHGet {
	return CmdHGet{withWriteTo(newKeyStrCmd[OneRes]("HGET", key, field))}
}

// CmdHMGet prepares HMGET.
type CmdHMGet struct{ _StrCmd[MGetRes] }

func (CmdAPI) HMGet(key string, fields ...string) CmdHMGet {
	return CmdHMGet{newKeyStrCmd[MGetRes]("HMGET", key, fields...)}
}

// CmdHGetAll prepares HGETALL.
type CmdHGetAll struct{ _KeyCmd[MapRes] }

func (CmdAPI) HGetAll(key string) CmdHGetAll {
	return CmdHGetAll{newKeyCmd[MapRes]("HGETALL", key)}
}

// CmdHDel prepares HDEL.
type CmdHDel struct{ _StrCmd[OneRes] }

func (CmdAPI) HDel(key string, fields ...string) CmdHDel {
	return CmdHDel{newKeyStrCmd[OneRes]("HDEL", key, fields...)}
}

// CmdHExists prepares HEXISTS.
type CmdHExists struct{ _StrCmd[OneRes] }

func (CmdAPI) HExists(key, field string) CmdHExists {
	return CmdHExists{newKeyStrCmd[OneRes]("HEXISTS", key, field)}
}

// CmdHLen prepares HLEN.
type CmdHLen struct{ _KeyCmd[OneRes] }

func (CmdAPI) HLen(key string) CmdHLen {
	return CmdHLen{newKeyCmd[OneRes]("HLEN", key)}
}

// CmdHKeys prepares HKEYS.
type CmdHKeys struct{ _KeyCmd[MGetRes] }

func (CmdAPI) HKeys(key string) CmdHKeys {
	return CmdHKeys{newKeyCmd[MGetRes]("HKEYS", key)}
}

// CmdHVals prepares HVALS.
type CmdHVals struct{ _KeyCmd[MGetRes] }

func (CmdAPI) HVals(key string) CmdHVals {
	return CmdHVals{newKeyCmd[MGetRes]("HVALS", key)}
}

// CmdHIncrBy prepares HINCRBY.
type CmdHIncrBy struct{ _AnyCmd[OneRes] }

func (CmdAPI) HIncrBy(key, field string, amount int64) CmdHIncrBy {
	return CmdHIncrBy{newAnyCmd[OneRes]("HINCRBY", key, field, amount)}
}

// CmdHIncrByFloat prepares HINCRBYFLOAT.
type CmdHIncrByFloat struct{ _AnyCmd[OneRes] }

func (CmdAPI) HIncrByFloat(key, field string, amount float64) CmdHIncrByFloat {
	return CmdHIncrByFloat{newAnyCmd[OneRes]("HINCRBYFLOAT", key, field, amount)}
}

// CmdHScan prepares HSCAN.
type CmdHScan struct {
	key      string
	cursor   uint64
	opts     _ScanOpts
	noValues bool
}

func (CmdAPI) HScan(key string, cursor uint64) CmdHScan {
	return CmdHScan{key: key, cursor: cursor}
}

func (c CmdHScan) Match(pattern string) CmdHScan {
	c.opts.match, c.opts.hasMatch = pattern, true
	return c
}

func (c CmdHScan) Count(count int64) CmdHScan {
	c.opts.count, c.opts.hasCount = count, true
	return c
}

// NoValues returns only field names without values (Redis 7.4+).
func (c CmdHScan) NoValues() CmdHScan {
	c.noValues = true
	return c
}

func (c CmdHScan) rawCmd() _Command {
	args := make([]any, 1, 6)
	args[0] = c.cursor
	args = c.opts.appendTo(args)
	if c.noValues {
		args = append(args, "NOVALUES")
	}
	return _Command{cmd: "HSCAN", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdHScan) Exec(ex Executor) ScanRes {
	return ScanRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdHScan) ExecWithCtx(ctx context.Context, ex Executor) ScanRes {
	return ScanRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdHExpire sets an expiration for one or more hash fields.
type CmdHExpire struct {
	cmd       string
	key       string
	expiry    int64
	fields    []string
	condition string
}

// HExpire sets the field TTL in seconds.
func (CmdAPI) HExpire(key string, seconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HEXPIRE", key: key, expiry: seconds, fields: slices.Clone(fields)}
}

// HPExpire sets the field TTL in milliseconds.
func (CmdAPI) HPExpire(key string, milliseconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HPEXPIRE", key: key, expiry: milliseconds, fields: slices.Clone(fields)}
}

// HExpireAt sets the field expiration to a Unix timestamp in seconds.
func (CmdAPI) HExpireAt(key string, unixSeconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HEXPIREAT", key: key, expiry: unixSeconds, fields: slices.Clone(fields)}
}

// HPExpireAt sets the field expiration to a Unix timestamp in milliseconds.
func (CmdAPI) HPExpireAt(key string, unixMilliseconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HPEXPIREAT", key: key, expiry: unixMilliseconds, fields: slices.Clone(fields)}
}

// NX sets expiration only for fields that have no existing TTL.
func (c CmdHExpire) NX() CmdHExpire {
	c.condition = "NX"
	return c
}

// XX sets expiration only for fields that already have a TTL.
func (c CmdHExpire) XX() CmdHExpire {
	c.condition = "XX"
	return c
}

// GT sets expiration only when the new TTL is greater.
func (c CmdHExpire) GT() CmdHExpire {
	c.condition = "GT"
	return c
}

// LT sets expiration only when the new TTL is shorter.
func (c CmdHExpire) LT() CmdHExpire {
	c.condition = "LT"
	return c
}

func (c CmdHExpire) rawCmd() _Command {
	args := make([]any, 0, 4)
	args = append(args, c.expiry)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	args = append(args, "FIELDS", len(c.fields))
	return _Command{key: c.key, flags: _CmdKey, words: c.fields, cmd: c.cmd, args: args}
}

// Exec returns one integer status per requested field when the hash exists.
func (c CmdHExpire) Exec(ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdHExpire) ExecWithCtx(ctx context.Context, ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdHashFieldTTL queries or clears expiration for one or more hash fields.
type CmdHashFieldTTL struct{ _MixedCmd[MGetRes] }

func newHashFieldTTLCmd(cmd, key string, fields []string) CmdHashFieldTTL {
	q := _MixedArgs{
		cmd: cmd, key: key, flags: _CmdKey,
		args: []any{"FIELDS", len(fields)}, words: slices.Clone(fields),
	}
	return CmdHashFieldTTL{_MixedCmd[MGetRes]{args: q}}
}

// HTTL returns the remaining field TTL in seconds.
func (CmdAPI) HTTL(key string, fields ...string) CmdHashFieldTTL {
	return newHashFieldTTLCmd("HTTL", key, fields)
}

// HPTTL returns the remaining field TTL in milliseconds.
func (CmdAPI) HPTTL(key string, fields ...string) CmdHashFieldTTL {
	return newHashFieldTTLCmd("HPTTL", key, fields)
}

// HExpireTime returns the field expiration timestamp in seconds.
func (CmdAPI) HExpireTime(key string, fields ...string) CmdHashFieldTTL {
	return newHashFieldTTLCmd("HEXPIRETIME", key, fields)
}

// HPExpireTime returns the field expiration timestamp in milliseconds.
func (CmdAPI) HPExpireTime(key string, fields ...string) CmdHashFieldTTL {
	return newHashFieldTTLCmd("HPEXPIRETIME", key, fields)
}

// HPersist removes the expiration from the specified hash fields.
func (CmdAPI) HPersist(key string, fields ...string) CmdHashFieldTTL {
	return newHashFieldTTLCmd("HPERSIST", key, fields)
}

// CmdHGetEx reads hash fields and optionally updates or clears their expiration.
type CmdHGetEx struct {
	key    string
	fields []string
	flags  _CmdFlags
	expiry int64
}

func (CmdAPI) HGetEx(key string, fields ...string) CmdHGetEx {
	return CmdHGetEx{key: key, fields: slices.Clone(fields)}
}

func (c CmdHGetEx) EX(seconds int64) CmdHGetEx {
	return c.withExpiry(checkedExpirySeconds(_ExpiryEX, seconds))
}

func (c CmdHGetEx) PX(milliseconds int64) CmdHGetEx { return c.withExpiry(_ExpiryPX, milliseconds) }

func (c CmdHGetEx) EXAT(unixSeconds int64) CmdHGetEx {
	return c.withExpiry(checkedExpirySeconds(_ExpiryEXAT, unixSeconds))
}

func (c CmdHGetEx) PXAT(unixMilliseconds int64) CmdHGetEx {
	return c.withExpiry(_ExpiryPXAT, unixMilliseconds)
}

// Persist clears the field TTLs when reading them.
func (c CmdHGetEx) Persist() CmdHGetEx { return c.withExpiry(_ExpiryPersist, 0) }

func (c CmdHGetEx) withExpiry(option _CmdFlags, value int64) CmdHGetEx {
	c.flags, c.expiry = option, value
	return c
}

func (c CmdHGetEx) rawCmd() _Command {
	if c.flags == _ExpiryOverflow {
		return _Command{cmd: "HGETEX", flags: _ExpiryOverflow}
	}
	args := make([]any, 0, 4)
	args = appendExpiry(args, c.flags, c.expiry)
	args = append(args, "FIELDS", len(c.fields))
	return _Command{key: c.key, flags: _CmdKey, words: c.fields, cmd: "HGETEX", args: args}
}

func (c CmdHGetEx) Exec(ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdHGetEx) ExecWithCtx(ctx context.Context, ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdHSetEx writes hash fields with optional expiration and field conditions.
type CmdHSetEx struct {
	key       string
	pairs     []any
	condition string
	flags     _CmdFlags
	expiry    int64
}

// HSetEx accepts alternating field names and values.
func (CmdAPI) HSetEx(key string, pairs ...any) CmdHSetEx {
	return CmdHSetEx{key: key, pairs: slices.Clone(pairs)}
}

// FNX writes the fields only if none of them exist.
func (c CmdHSetEx) FNX() CmdHSetEx {
	c.condition = "FNX"
	return c
}

// FXX writes the fields only if all of them exist.
func (c CmdHSetEx) FXX() CmdHSetEx {
	c.condition = "FXX"
	return c
}

func (c CmdHSetEx) EX(seconds int64) CmdHSetEx {
	return c.withExpiry(checkedExpirySeconds(_ExpiryEX, seconds))
}

func (c CmdHSetEx) PX(milliseconds int64) CmdHSetEx { return c.withExpiry(_ExpiryPX, milliseconds) }

func (c CmdHSetEx) EXAT(unixSeconds int64) CmdHSetEx {
	return c.withExpiry(checkedExpirySeconds(_ExpiryEXAT, unixSeconds))
}

func (c CmdHSetEx) PXAT(unixMilliseconds int64) CmdHSetEx {
	return c.withExpiry(_ExpiryPXAT, unixMilliseconds)
}

// KeepTTL preserves the fields' existing expiration times.
func (c CmdHSetEx) KeepTTL() CmdHSetEx { return c.withExpiry(_ExpiryKeepTTL, 0) }

func (c CmdHSetEx) withExpiry(option _CmdFlags, value int64) CmdHSetEx {
	c.flags, c.expiry = option, value
	return c
}

func (c CmdHSetEx) rawCmd() _Command {
	if c.flags == _ExpiryOverflow {
		return _Command{cmd: "HSETEX", flags: _ExpiryOverflow}
	}
	args := make([]any, 0, len(c.pairs)+6)
	args = append(args, c.key)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	args = appendExpiry(args, c.flags, c.expiry)
	args = append(args, "FIELDS", len(c.pairs)/2)
	args = append(args, c.pairs...)
	return _Command{cmd: "HSETEX", args: args}
}

// Exec returns 1 when the fields were written and 0 when the condition failed.
func (c CmdHSetEx) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdHSetEx) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}
