package redix

import (
	"context"
	"slices"
)

// StreamRowsRes decodes stream entries.
type StreamRowsRes struct{ _CmdReply }

func (r StreamRowsRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r StreamRowsRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return r.base.MGetT2[R0, R1]()
}

// GetMap decodes stream entries by ID or batches by stream key.
func (r StreamRowsRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

// Msgs decodes an XRANGE, XREVRANGE, or XCLAIM entry list into StreamMsg values.
func (r StreamRowsRes) Msgs() ([]StreamMsg, error) {
	return decodeResult(r.base, decodeStreamMsgs)
}

// StreamPendingRes decodes the XPENDING summary or its per-message rows.
type StreamPendingRes struct{ _CmdReply }

func (r StreamPendingRes) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	return r.base.GetT4[R0, R1, R2, R3]()
}

func (r StreamPendingRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T4[R0, R1, R2, R3], [][4]bool, error) {
	return r.base.MGetT4[R0, R1, R2, R3]()
}

// Summary decodes an XPENDING summary reply into StreamPending.
func (r StreamPendingRes) Summary() (StreamPending, error) {
	return decodeResult(r.base, decodeStreamPending)
}

// Entries decodes an XPENDING range reply into StreamPendingEntry rows.
func (r StreamPendingRes) Entries() ([]StreamPendingEntry, error) {
	return decodeResult(r.base, decodeStreamPendingEntries)
}

// StreamAutoClaimRes decodes the XAUTOCLAIM cursor, entries, and optional deleted IDs.
type StreamAutoClaimRes struct{ _CmdReply }

func (r StreamAutoClaimRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

func (r StreamAutoClaimRes) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	return r.base.GetT3[R0, R1, R2]()
}

// AutoClaim decodes an XAUTOCLAIM reply into StreamAutoClaim.
func (r StreamAutoClaimRes) AutoClaim() (StreamAutoClaim, error) {
	return decodeResult(r.base, decodeStreamAutoClaim)
}

// AutoClaimIDs decodes an XAUTOCLAIM ... JUSTID reply into StreamAutoClaimIDs.
func (r StreamAutoClaimRes) AutoClaimIDs() (StreamAutoClaimIDs, error) {
	return decodeResult(r.base, decodeStreamAutoClaimIDs)
}

// StreamInfoRes decodes stream metadata or a collection of metadata replies.
type StreamInfoRes struct{ _CmdReply }

func (r StreamInfoRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r StreamInfoRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return MapRes(r).GetMap[K, V]()
}

// MGetT2 returns the fields in a metadata reply in reply order.
func (r StreamInfoRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return MapRes(r).MGetT2[R0, R1]()
}

// StreamInfo decodes an XINFO STREAM reply into StreamInfo.
func (r StreamInfoRes) StreamInfo() (StreamInfo, error) {
	return decodeResult(r.base, decodeStreamInfo)
}

// Groups decodes an XINFO GROUPS reply into StreamGroupInfo rows.
func (r StreamInfoRes) Groups() ([]StreamGroupInfo, error) {
	return decodeResult(r.base, decodeStreamGroups)
}

// Consumers decodes an XINFO CONSUMERS reply into StreamConsumerInfo rows.
func (r StreamInfoRes) Consumers() ([]StreamConsumerInfo, error) {
	return decodeResult(r.base, decodeStreamConsumers)
}

// Streams.

// CmdXAdd prepares XADD. Option methods return a copy of the command.
type CmdXAdd struct{ _KeyOptCmd }

func (CmdAPI) XAdd(key, id string, pairs ...any) CmdXAdd {
	return CmdXAdd{newKeyOptCmd("XADD", concatArgs([]any{key, id}, pairs))}
}

// NoMkStream appends the entry only if the stream already exists.
func (c CmdXAdd) NoMkStream() CmdXAdd { return CmdXAdd{c.withOpt("NOMKSTREAM")} }

// MaxLen trims the stream to at most length entries.
func (c CmdXAdd) MaxLen(length int64) CmdXAdd { return CmdXAdd{c.withOpt("MAXLEN", length)} }

// MaxLenApprox trims the stream to approximately length entries.
func (c CmdXAdd) MaxLenApprox(length int64) CmdXAdd {
	return CmdXAdd{c.withOpt("MAXLEN", "~", length)}
}

// MinID trims entries with IDs lower than id.
func (c CmdXAdd) MinID(id string) CmdXAdd { return CmdXAdd{c.withOpt("MINID", id)} }

// MinIDApprox trims entries approximately below id.
func (c CmdXAdd) MinIDApprox(id string) CmdXAdd { return CmdXAdd{c.withOpt("MINID", "~", id)} }

// Limit caps the entries examined by a preceding MaxLenApprox or MinIDApprox.
func (c CmdXAdd) Limit(count int64) CmdXAdd { return CmdXAdd{c.withOpt("LIMIT", count)} }

// CmdXLen prepares XLEN.
type CmdXLen struct{ _KeyCmd[OneRes] }

func (CmdAPI) XLen(key string) CmdXLen {
	return CmdXLen{newKeyCmd[OneRes]("XLEN", key)}
}

// CmdXRange prepares XRANGE.
type CmdXRange struct {
	key      string
	start    string
	end      string
	count    int64
	hasCount bool
}

func (CmdAPI) XRange(key, start, end string) CmdXRange {
	return CmdXRange{key: key, start: start, end: end}
}

func (c CmdXRange) Count(count int64) CmdXRange {
	c.count, c.hasCount = count, true
	return c
}

func (c CmdXRange) rawCmd() _Command {
	args := make([]any, 2, 4)
	args[0], args[1] = c.start, c.end
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	return _Command{cmd: "XRANGE", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdXRange) Exec(ex Executor) StreamRowsRes {
	return StreamRowsRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXRange) ExecWithCtx(ctx context.Context, ex Executor) StreamRowsRes {
	return StreamRowsRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXRevRange prepares XREVRANGE.
type CmdXRevRange struct {
	key      string
	end      string
	start    string
	count    int64
	hasCount bool
}

func (CmdAPI) XRevRange(key, end, start string) CmdXRevRange {
	return CmdXRevRange{key: key, end: end, start: start}
}

func (c CmdXRevRange) Count(count int64) CmdXRevRange {
	c.count, c.hasCount = count, true
	return c
}

func (c CmdXRevRange) rawCmd() _Command {
	args := make([]any, 2, 4)
	args[0], args[1] = c.end, c.start
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	return _Command{cmd: "XREVRANGE", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdXRevRange) Exec(ex Executor) StreamRowsRes {
	return StreamRowsRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXRevRange) ExecWithCtx(ctx context.Context, ex Executor) StreamRowsRes {
	return StreamRowsRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXAck prepares XACK.
type CmdXAck struct{ _StrCmd[OneRes] }

func (CmdAPI) XAck(key, group string, ids ...string) CmdXAck {
	q := _StrArgs{cmd: "XACK", key: key, flags: _CmdKey, words: slices.Concat([]string{group}, ids)}
	return CmdXAck{_StrCmd[OneRes]{args: q}}
}

// CmdXDel prepares XDEL.
type CmdXDel struct{ _StrCmd[OneRes] }

func (CmdAPI) XDel(key string, ids ...string) CmdXDel {
	return CmdXDel{newKeyStrCmd[OneRes]("XDEL", key, ids...)}
}

// CmdXTrim prepares XTRIM. Option methods return a copy of the command.
type CmdXTrim struct{ _KeyOptCmd }

func (CmdAPI) XTrim(key string) CmdXTrim {
	return CmdXTrim{newKeyOptCmd("XTRIM", []any{key})}
}

// MaxLen trims the stream to at most length entries.
func (c CmdXTrim) MaxLen(length int64) CmdXTrim { return CmdXTrim{c.withOpt("MAXLEN", length)} }

// MaxLenApprox trims the stream to approximately length entries.
func (c CmdXTrim) MaxLenApprox(length int64) CmdXTrim {
	return CmdXTrim{c.withOpt("MAXLEN", "~", length)}
}

// MinID trims entries with IDs lower than id.
func (c CmdXTrim) MinID(id string) CmdXTrim { return CmdXTrim{c.withOpt("MINID", id)} }

// MinIDApprox trims entries approximately below id.
func (c CmdXTrim) MinIDApprox(id string) CmdXTrim {
	return CmdXTrim{c.withOpt("MINID", "~", id)}
}

// Limit caps the entries examined by a preceding MaxLenApprox or MinIDApprox.
func (c CmdXTrim) Limit(count int64) CmdXTrim { return CmdXTrim{c.withOpt("LIMIT", count)} }

// CmdXPending prepares XPENDING.
type CmdXPending struct{ _AnyCmd[StreamPendingRes] }

// XPending inspects pending messages in a consumer group.
// Without options it returns a summary (decode with Summary).
// Range options: ["IDLE", minIdleMs,] start, end, count [, consumer] (decode with Entries).
func (CmdAPI) XPending(key, group string, options ...any) CmdXPending {
	return CmdXPending{newAnyCmd[StreamPendingRes]("XPENDING", concatArgs([]any{key, group}, options)...)}
}

// CmdXClaim prepares XCLAIM.
type CmdXClaim struct{ _AnyCmd[StreamRowsRes] }

// XClaim transfers ownership of pending stream entries by ID.
// Args: id [id ...] ["IDLE", ms] ["TIME", unixMs] ["RETRYCOUNT", count] ["FORCE"] ["JUSTID"] ["LASTID", id].
// Decode full entries with Msgs, or entry IDs with MGet[string] when using "JUSTID".
func (CmdAPI) XClaim(key, group, consumer string, minIdleMillis int64, args ...any) CmdXClaim {
	return CmdXClaim{newAnyCmd[StreamRowsRes]("XCLAIM", concatArgs([]any{key, group, consumer, minIdleMillis}, args)...)}
}

// CmdXAutoClaim prepares XAUTOCLAIM.
type CmdXAutoClaim struct {
	key           string
	group         string
	consumer      string
	minIdleMillis int64
	start         string
	count         int64
	hasCount      bool
	justID        bool
}

func (CmdAPI) XAutoClaim(key, group, consumer string, minIdleMillis int64, start string) CmdXAutoClaim {
	return CmdXAutoClaim{
		key:           key,
		group:         group,
		consumer:      consumer,
		minIdleMillis: minIdleMillis,
		start:         start,
	}
}

func (c CmdXAutoClaim) Count(count int64) CmdXAutoClaim {
	c.count, c.hasCount = count, true
	return c
}

// JustID returns only claimed entry IDs (decode with AutoClaimIDs).
func (c CmdXAutoClaim) JustID() CmdXAutoClaim {
	c.justID = true
	return c
}

func (c CmdXAutoClaim) rawCmd() _Command {
	args := make([]any, 4, 7)
	args[0], args[1], args[2], args[3] = c.group, c.consumer, c.minIdleMillis, c.start
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	if c.justID {
		args = append(args, "JUSTID")
	}
	return _Command{cmd: "XAUTOCLAIM", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdXAutoClaim) Exec(ex Executor) StreamAutoClaimRes {
	return StreamAutoClaimRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXAutoClaim) ExecWithCtx(ctx context.Context, ex Executor) StreamAutoClaimRes {
	return StreamAutoClaimRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXGroup prepares XGROUP.
type CmdXGroup struct{ _AnyCmd[MGetRes] }

// XGroup manages stream consumer groups.
// Common subcommands and args:
//   - "CREATE":         group, id [, "MKSTREAM"] [, "ENTRIESREAD", n]
//   - "CREATECONSUMER": group, consumer
//   - "DELCONSUMER":    group, consumer
//   - "DESTROY":        group
//   - "SETID":          group, id [, "ENTRIESREAD", n]
func (CmdAPI) XGroup(subcommand, key string, args ...any) CmdXGroup {
	return CmdXGroup{newAnyCmd[MGetRes]("XGROUP", concatArgs([]any{subcommand, key}, args)...)}
}

// CmdXInfo prepares XINFO.
type CmdXInfo struct{ _AnyCmd[StreamInfoRes] }

// XInfo inspects stream, group, or consumer metadata.
// Common subcommands and args:
//   - "STREAM":    ["FULL" [, "COUNT", n]] (decode with StreamInfo)
//   - "GROUPS":    (no extra args; decode with Groups)
//   - "CONSUMERS": group (decode with Consumers)
func (CmdAPI) XInfo(subcommand, key string, args ...any) CmdXInfo {
	return CmdXInfo{newAnyCmd[StreamInfoRes]("XINFO", concatArgs([]any{subcommand, key}, args)...)}
}
