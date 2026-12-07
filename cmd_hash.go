package redix

import (
	"context"
	"slices"
)

// Hashes.

// CmdHSet prepares HSET.
type CmdHSet struct{ cmdSpec[OneRes] }

func (_CmdAPI) HSet(key string, fields ...any) CmdHSet {
	return CmdHSet{newCmd[OneRes]("HSET", cmdArgs([]any{key}, fields)...)}
}

// CmdHSetNX prepares HSETNX.
type CmdHSetNX struct{ cmdSpec[OneRes] }

func (_CmdAPI) HSetNX(key, field string, value any) CmdHSetNX {
	return CmdHSetNX{newCmd[OneRes]("HSETNX", key, field, value)}
}

// CmdHGet prepares HGET.
type CmdHGet struct{ cmdSpec[OneRes] }

func (_CmdAPI) HGet(key, field string) CmdHGet {
	return CmdHGet{newCmd[OneRes]("HGET", key, field)}
}

// CmdHMGet prepares HMGET.
type CmdHMGet struct{ cmdSpec[MGetRes] }

func (_CmdAPI) HMGet(key string, fields ...string) CmdHMGet {
	return CmdHMGet{newCmd[MGetRes]("HMGET", cmdArgs([]any{key}, fields)...)}
}

// CmdHGetAll prepares HGETALL.
type CmdHGetAll struct{ cmdSpec[MapRes] }

func (_CmdAPI) HGetAll(key string) CmdHGetAll {
	return CmdHGetAll{newCmd[MapRes]("HGETALL", key)}
}

// CmdHDel prepares HDEL.
type CmdHDel struct{ cmdSpec[OneRes] }

func (_CmdAPI) HDel(key string, fields ...string) CmdHDel {
	return CmdHDel{newCmd[OneRes]("HDEL", cmdArgs([]any{key}, fields)...)}
}

// CmdHExists prepares HEXISTS.
type CmdHExists struct{ cmdSpec[OneRes] }

func (_CmdAPI) HExists(key, field string) CmdHExists {
	return CmdHExists{newCmd[OneRes]("HEXISTS", key, field)}
}

// CmdHLen prepares HLEN.
type CmdHLen struct{ cmdSpec[OneRes] }

func (_CmdAPI) HLen(key string) CmdHLen {
	return CmdHLen{newCmd[OneRes]("HLEN", key)}
}

// CmdHKeys prepares HKEYS.
type CmdHKeys struct{ cmdSpec[MGetRes] }

func (_CmdAPI) HKeys(key string) CmdHKeys {
	return CmdHKeys{newCmd[MGetRes]("HKEYS", key)}
}

// CmdHVals prepares HVALS.
type CmdHVals struct{ cmdSpec[MGetRes] }

func (_CmdAPI) HVals(key string) CmdHVals {
	return CmdHVals{newCmd[MGetRes]("HVALS", key)}
}

// CmdHIncrBy prepares HINCRBY.
type CmdHIncrBy struct{ cmdSpec[OneRes] }

func (_CmdAPI) HIncrBy(key, field string, amount int64) CmdHIncrBy {
	return CmdHIncrBy{newCmd[OneRes]("HINCRBY", key, field, amount)}
}

// CmdHIncrByFloat prepares HINCRBYFLOAT.
type CmdHIncrByFloat struct{ cmdSpec[OneRes] }

func (_CmdAPI) HIncrByFloat(key, field string, amount float64) CmdHIncrByFloat {
	return CmdHIncrByFloat{newCmd[OneRes]("HINCRBYFLOAT", key, field, amount)}
}

// CmdHScan prepares HSCAN.
type CmdHScan struct{ cmdSpec[ScanRes] }

func (_CmdAPI) HScan(key string, cursor uint64, options ...any) CmdHScan {
	return CmdHScan{newCmd[ScanRes]("HSCAN", cmdArgs([]any{key, cursor}, options)...)}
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
func (_CmdAPI) HExpire(key string, seconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HEXPIRE", key: key, expiry: seconds, fields: slices.Clone(fields)}
}

// HPExpire sets the field TTL in milliseconds.
func (_CmdAPI) HPExpire(key string, milliseconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HPEXPIRE", key: key, expiry: milliseconds, fields: slices.Clone(fields)}
}

// HExpireAt sets the field expiration to a Unix timestamp in seconds.
func (_CmdAPI) HExpireAt(key string, seconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HEXPIREAT", key: key, expiry: seconds, fields: slices.Clone(fields)}
}

// HPExpireAt sets the field expiration to a Unix timestamp in milliseconds.
func (_CmdAPI) HPExpireAt(key string, milliseconds int64, fields ...string) CmdHExpire {
	return CmdHExpire{cmd: "HPEXPIREAT", key: key, expiry: milliseconds, fields: slices.Clone(fields)}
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

// Exec returns one integer status per requested field when the hash exists.
func (c CmdHExpire) rawCmd() CmdRaw {
	args := make([]any, 0, len(c.fields)+5)
	args = append(args, c.key, c.expiry)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	args = append(args, "FIELDS", len(c.fields))
	for _, field := range c.fields {
		args = append(args, field)
	}
	return CmdRaw{cmd: c.cmd, args: args}
}

func (c CmdHExpire) Exec(conn Conn) MGetRes {
	return (cmdSpec[MGetRes]{raw: c.rawCmd()}).Exec(conn)
}

func (c CmdHExpire) ExecWithCtx(ctx context.Context, conn Conn) MGetRes {
	return (cmdSpec[MGetRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
}

func (c CmdHExpire) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdHashFieldTTL queries or clears expiration for one or more hash fields.
type CmdHashFieldTTL struct{ cmdSpec[MGetRes] }

// HTTL returns the remaining field TTL in seconds.
func (_CmdAPI) HTTL(key string, fields ...string) CmdHashFieldTTL {
	args := cmdArgs([]any{key, "FIELDS", len(fields)}, fields)
	return CmdHashFieldTTL{newCmd[MGetRes]("HTTL", args...)}
}

// HPTTL returns the remaining field TTL in milliseconds.
func (_CmdAPI) HPTTL(key string, fields ...string) CmdHashFieldTTL {
	args := cmdArgs([]any{key, "FIELDS", len(fields)}, fields)
	return CmdHashFieldTTL{newCmd[MGetRes]("HPTTL", args...)}
}

// HExpireTime returns the field expiration timestamp in seconds.
func (_CmdAPI) HExpireTime(key string, fields ...string) CmdHashFieldTTL {
	args := cmdArgs([]any{key, "FIELDS", len(fields)}, fields)
	return CmdHashFieldTTL{newCmd[MGetRes]("HEXPIRETIME", args...)}
}

// HPExpireTime returns the field expiration timestamp in milliseconds.
func (_CmdAPI) HPExpireTime(key string, fields ...string) CmdHashFieldTTL {
	args := cmdArgs([]any{key, "FIELDS", len(fields)}, fields)
	return CmdHashFieldTTL{newCmd[MGetRes]("HPEXPIRETIME", args...)}
}

// HPersist removes the expiration from the specified hash fields.
func (_CmdAPI) HPersist(key string, fields ...string) CmdHashFieldTTL {
	args := cmdArgs([]any{key, "FIELDS", len(fields)}, fields)
	return CmdHashFieldTTL{newCmd[MGetRes]("HPERSIST", args...)}
}

// CmdHGetEx reads hash fields and optionally updates or clears their expiration.
type CmdHGetEx struct {
	key    string
	fields []string
	expiry string
	ttl    int64
}

func (_CmdAPI) HGetEx(key string, fields ...string) CmdHGetEx {
	return CmdHGetEx{key: key, fields: slices.Clone(fields)}
}

func (c CmdHGetEx) EX(seconds int64) CmdHGetEx { return c.withExpiry("EX", seconds) }

func (c CmdHGetEx) PX(milliseconds int64) CmdHGetEx { return c.withExpiry("PX", milliseconds) }

func (c CmdHGetEx) EXAT(seconds int64) CmdHGetEx { return c.withExpiry("EXAT", seconds) }

func (c CmdHGetEx) PXAT(milliseconds int64) CmdHGetEx { return c.withExpiry("PXAT", milliseconds) }

// Persist clears the field TTLs when reading them.
func (c CmdHGetEx) Persist() CmdHGetEx { return c.withExpiry("PERSIST", 0) }

func (c CmdHGetEx) withExpiry(expiry string, ttl int64) CmdHGetEx {
	c.expiry, c.ttl = expiry, ttl
	return c
}

func (c CmdHGetEx) rawCmd() CmdRaw {
	args := make([]any, 0, len(c.fields)+5)
	args = append(args, c.key)
	if c.expiry != "" {
		args = append(args, c.expiry)
		if c.expiry != "PERSIST" {
			args = append(args, c.ttl)
		}
	}
	args = append(args, "FIELDS", len(c.fields))
	for _, field := range c.fields {
		args = append(args, field)
	}
	return CmdRaw{cmd: "HGETEX", args: args}
}

func (c CmdHGetEx) Exec(conn Conn) MGetRes {
	return (cmdSpec[MGetRes]{raw: c.rawCmd()}).Exec(conn)
}

func (c CmdHGetEx) ExecWithCtx(ctx context.Context, conn Conn) MGetRes {
	return (cmdSpec[MGetRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
}

func (c CmdHGetEx) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdHSetEx writes hash fields with optional expiration and field conditions.
type CmdHSetEx struct {
	key       string
	pairs     []any
	condition string
	expiry    string
	ttl       int64
}

// HSetEx accepts alternating field names and values.
func (_CmdAPI) HSetEx(key string, pairs ...any) CmdHSetEx {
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

func (c CmdHSetEx) EX(seconds int64) CmdHSetEx { return c.withExpiry("EX", seconds) }

func (c CmdHSetEx) PX(milliseconds int64) CmdHSetEx { return c.withExpiry("PX", milliseconds) }

func (c CmdHSetEx) EXAT(seconds int64) CmdHSetEx { return c.withExpiry("EXAT", seconds) }

func (c CmdHSetEx) PXAT(milliseconds int64) CmdHSetEx { return c.withExpiry("PXAT", milliseconds) }

// KeepTTL preserves the fields' existing expiration times.
func (c CmdHSetEx) KeepTTL() CmdHSetEx { return c.withExpiry("KEEPTTL", 0) }

func (c CmdHSetEx) withExpiry(expiry string, ttl int64) CmdHSetEx {
	c.expiry, c.ttl = expiry, ttl
	return c
}

// Exec returns 1 when the fields were written and 0 when the condition failed.
func (c CmdHSetEx) rawCmd() CmdRaw {
	args := make([]any, 0, len(c.pairs)+6)
	args = append(args, c.key)
	if c.condition != "" {
		args = append(args, c.condition)
	}
	if c.expiry != "" {
		args = append(args, c.expiry)
		if c.expiry != "KEEPTTL" {
			args = append(args, c.ttl)
		}
	}
	args = append(args, "FIELDS", len(c.pairs)/2)
	args = append(args, c.pairs...)
	return CmdRaw{cmd: "HSETEX", args: args}
}

func (c CmdHSetEx) Exec(conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: c.rawCmd()}).Exec(conn)
}

func (c CmdHSetEx) ExecWithCtx(ctx context.Context, conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
}

func (c CmdHSetEx) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}
