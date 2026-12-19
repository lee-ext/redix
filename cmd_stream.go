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

// CmdXPending prepares an XPENDING summary query (decode with Summary).
// Call Range to switch to a range query (decode with Entries).
type CmdXPending struct {
	key   string
	group string
}

func (CmdAPI) XPending(key, group string) CmdXPending {
	return CmdXPending{key: key, group: group}
}

// Range switches XPENDING to a range query over [start, end] returning up to
// count pending entries (decode with Entries).
func (c CmdXPending) Range(start, end string, count int64) CmdXPendingRange {
	return CmdXPendingRange{
		key:   c.key,
		group: c.group,
		start: start,
		end:   end,
		count: count,
	}
}

func (c CmdXPending) rawCmd() _Command {
	return _Command{cmd: "XPENDING", key: c.key, flags: _CmdKey, words: []string{c.group}}
}

func (c CmdXPending) Exec(ex Executor) StreamPendingRes {
	return StreamPendingRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXPending) ExecWithCtx(ctx context.Context, ex Executor) StreamPendingRes {
	return StreamPendingRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXPendingRange prepares an XPENDING range query. Each option returns a copy.
type CmdXPendingRange struct {
	key      string
	group    string
	start    string
	end      string
	count    int64
	idleMs   int64
	hasIdle  bool
	consumer string
}

// Idle filters entries that have been idle for at least minIdleMillis.
func (c CmdXPendingRange) Idle(minIdleMillis int64) CmdXPendingRange {
	c.idleMs, c.hasIdle = minIdleMillis, true
	return c
}

// Consumer filters pending entries owned by consumer.
func (c CmdXPendingRange) Consumer(consumer string) CmdXPendingRange {
	c.consumer = consumer
	return c
}

func (c CmdXPendingRange) rawCmd() _Command {
	args := make([]any, 1, 7)
	args[0] = c.group
	if c.hasIdle {
		args = append(args, "IDLE", c.idleMs)
	}
	args = append(args, c.start, c.end, c.count)
	if c.consumer != "" {
		args = append(args, c.consumer)
	}
	return _Command{cmd: "XPENDING", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdXPendingRange) Exec(ex Executor) StreamPendingRes {
	return StreamPendingRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXPendingRange) ExecWithCtx(ctx context.Context, ex Executor) StreamPendingRes {
	return StreamPendingRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXClaim prepares XCLAIM. Each option returns a copy.
// Decode full entries with Msgs, or entry IDs with MGet[string] when using JustID.
type CmdXClaim struct {
	key           string
	group         string
	consumer      string
	minIdleMillis int64
	ids           []string
	idleMs        int64
	timeMs        int64
	retryCount    int64
	hasIdle       bool
	hasTime       bool
	hasRetryCount bool
	force         bool
	justID        bool
	lastID        string
}

func (CmdAPI) XClaim(key, group, consumer string, minIdleMillis int64, ids ...string) CmdXClaim {
	return CmdXClaim{
		key:           key,
		group:         group,
		consumer:      consumer,
		minIdleMillis: minIdleMillis,
		ids:           slices.Clone(ids),
	}
}

// IDs appends additional entry IDs to claim.
func (c CmdXClaim) IDs(ids ...string) CmdXClaim {
	c.ids = slices.Concat(c.ids, ids)
	return c
}

func (c CmdXClaim) Idle(ms int64) CmdXClaim {
	c.idleMs, c.hasIdle = ms, true
	return c
}

func (c CmdXClaim) Time(unixMs int64) CmdXClaim {
	c.timeMs, c.hasTime = unixMs, true
	return c
}

func (c CmdXClaim) RetryCount(count int64) CmdXClaim {
	c.retryCount, c.hasRetryCount = count, true
	return c
}

func (c CmdXClaim) Force() CmdXClaim {
	c.force = true
	return c
}

// JustID returns only claimed entry IDs (decode with MGet[string]).
func (c CmdXClaim) JustID() CmdXClaim {
	c.justID = true
	return c
}

func (c CmdXClaim) LastID(id string) CmdXClaim {
	c.lastID = id
	return c
}

func (c CmdXClaim) rawCmd() _Command {
	args := make([]any, 3, 3+len(c.ids)+10)
	args[0], args[1], args[2] = c.group, c.consumer, c.minIdleMillis
	for _, id := range c.ids {
		args = append(args, id)
	}
	if c.hasIdle {
		args = append(args, "IDLE", c.idleMs)
	}
	if c.hasTime {
		args = append(args, "TIME", c.timeMs)
	}
	if c.hasRetryCount {
		args = append(args, "RETRYCOUNT", c.retryCount)
	}
	if c.force {
		args = append(args, "FORCE")
	}
	if c.justID {
		args = append(args, "JUSTID")
	}
	if c.lastID != "" {
		args = append(args, "LASTID", c.lastID)
	}
	return _Command{cmd: "XCLAIM", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdXClaim) Exec(ex Executor) StreamRowsRes {
	return StreamRowsRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXClaim) ExecWithCtx(ctx context.Context, ex Executor) StreamRowsRes {
	return StreamRowsRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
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

// CmdXGroupCreate prepares XGROUP CREATE.
type CmdXGroupCreate struct {
	key            string
	group          string
	id             string
	mkStream       bool
	entriesRead    int64
	hasEntriesRead bool
}

func (CmdAPI) XGroupCreate(key, group, id string) CmdXGroupCreate {
	return CmdXGroupCreate{key: key, group: group, id: id}
}

// MKStream creates an empty stream if key does not exist.
func (c CmdXGroupCreate) MKStream() CmdXGroupCreate {
	c.mkStream = true
	return c
}

// EntriesRead sets the group's initial entries-read counter (Redis 7.0+).
func (c CmdXGroupCreate) EntriesRead(n int64) CmdXGroupCreate {
	c.entriesRead, c.hasEntriesRead = n, true
	return c
}

func (c CmdXGroupCreate) rawCmd() _Command {
	args := make([]any, 4, 7)
	args[0], args[1], args[2], args[3] = "CREATE", c.key, c.group, c.id
	if c.mkStream {
		args = append(args, "MKSTREAM")
	}
	if c.hasEntriesRead {
		args = append(args, "ENTRIESREAD", c.entriesRead)
	}
	return rawCommand("XGROUP", args...)
}

func (c CmdXGroupCreate) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXGroupCreate) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXGroupSetID prepares XGROUP SETID.
type CmdXGroupSetID struct {
	key            string
	group          string
	id             string
	entriesRead    int64
	hasEntriesRead bool
}

func (CmdAPI) XGroupSetID(key, group, id string) CmdXGroupSetID {
	return CmdXGroupSetID{key: key, group: group, id: id}
}

func (c CmdXGroupSetID) EntriesRead(n int64) CmdXGroupSetID {
	c.entriesRead, c.hasEntriesRead = n, true
	return c
}

func (c CmdXGroupSetID) rawCmd() _Command {
	args := make([]any, 4, 6)
	args[0], args[1], args[2], args[3] = "SETID", c.key, c.group, c.id
	if c.hasEntriesRead {
		args = append(args, "ENTRIESREAD", c.entriesRead)
	}
	return rawCommand("XGROUP", args...)
}

func (c CmdXGroupSetID) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXGroupSetID) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXGroupDestroy prepares XGROUP DESTROY.
type CmdXGroupDestroy struct{ _AnyCmd[OneRes] }

func (CmdAPI) XGroupDestroy(key, group string) CmdXGroupDestroy {
	return CmdXGroupDestroy{newAnyCmd[OneRes]("XGROUP", "DESTROY", key, group)}
}

// CmdXGroupCreateConsumer prepares XGROUP CREATECONSUMER.
type CmdXGroupCreateConsumer struct{ _AnyCmd[OneRes] }

func (CmdAPI) XGroupCreateConsumer(key, group, consumer string) CmdXGroupCreateConsumer {
	return CmdXGroupCreateConsumer{newAnyCmd[OneRes]("XGROUP", "CREATECONSUMER", key, group, consumer)}
}

// CmdXGroupDelConsumer prepares XGROUP DELCONSUMER.
type CmdXGroupDelConsumer struct{ _AnyCmd[OneRes] }

func (CmdAPI) XGroupDelConsumer(key, group, consumer string) CmdXGroupDelConsumer {
	return CmdXGroupDelConsumer{newAnyCmd[OneRes]("XGROUP", "DELCONSUMER", key, group, consumer)}
}

// CmdXInfoStream prepares XINFO STREAM (decode with StreamInfo).
// Call Full to include full stream entries and consumer group state.
type CmdXInfoStream struct {
	key string
}

func (CmdAPI) XInfoStream(key string) CmdXInfoStream {
	return CmdXInfoStream{key: key}
}

// Full returns the full stream state including entries and consumer groups.
func (c CmdXInfoStream) Full() CmdXInfoStreamFull {
	return CmdXInfoStreamFull{key: c.key}
}

func (c CmdXInfoStream) rawCmd() _Command {
	return rawCommand("XINFO", "STREAM", c.key)
}

func (c CmdXInfoStream) Exec(ex Executor) StreamInfoRes {
	return StreamInfoRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXInfoStream) ExecWithCtx(ctx context.Context, ex Executor) StreamInfoRes {
	return StreamInfoRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXInfoStreamFull prepares XINFO STREAM key FULL [COUNT count].
type CmdXInfoStreamFull struct {
	key      string
	count    int64
	hasCount bool
}

// Count limits the entries returned (0 means unlimited).
func (c CmdXInfoStreamFull) Count(count int64) CmdXInfoStreamFull {
	c.count, c.hasCount = count, true
	return c
}

func (c CmdXInfoStreamFull) rawCmd() _Command {
	args := make([]any, 3, 5)
	args[0], args[1], args[2] = "STREAM", c.key, "FULL"
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	return rawCommand("XINFO", args...)
}

func (c CmdXInfoStreamFull) Exec(ex Executor) StreamInfoRes {
	return StreamInfoRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdXInfoStreamFull) ExecWithCtx(ctx context.Context, ex Executor) StreamInfoRes {
	return StreamInfoRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdXInfoGroups prepares XINFO GROUPS (decode with Groups).
type CmdXInfoGroups struct{ _AnyCmd[StreamInfoRes] }

func (CmdAPI) XInfoGroups(key string) CmdXInfoGroups {
	return CmdXInfoGroups{newAnyCmd[StreamInfoRes]("XINFO", "GROUPS", key)}
}

// CmdXInfoConsumers prepares XINFO CONSUMERS (decode with Consumers).
type CmdXInfoConsumers struct{ _AnyCmd[StreamInfoRes] }

func (CmdAPI) XInfoConsumers(key, group string) CmdXInfoConsumers {
	return CmdXInfoConsumers{newAnyCmd[StreamInfoRes]("XINFO", "CONSUMERS", key, group)}
}
