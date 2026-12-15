package redix

import "slices"

// StreamRowsRes decodes stream entries or per-stream batches.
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

// Batches decodes an XREAD or XREADGROUP reply into StreamBatch values.
func (r StreamRowsRes) Batches() ([]StreamBatch, error) {
	reply, err := r.base.reply()
	if err != nil {
		return nil, err
	}
	if reply.Kind() == KindNull {
		return nil, nil
	}
	return decodeStreamBatches(reply)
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
type CmdXRange struct{ _AnyCmd[StreamRowsRes] }

func (CmdAPI) XRange(key, start, end string, options ...any) CmdXRange {
	return CmdXRange{newAnyCmd[StreamRowsRes]("XRANGE", concatArgs([]any{key, start, end}, options)...)}
}

// CmdXRevRange prepares XREVRANGE.
type CmdXRevRange struct{ _AnyCmd[StreamRowsRes] }

func (CmdAPI) XRevRange(key, end, start string, options ...any) CmdXRevRange {
	return CmdXRevRange{newAnyCmd[StreamRowsRes]("XREVRANGE", concatArgs([]any{key, end, start}, options)...)}
}

// CmdXRead prepares XREAD.
type CmdXRead struct{ _AnyCmd[StreamRowsRes] }

func (CmdAPI) XRead(args ...any) CmdXRead {
	return CmdXRead{newAnyCmd[StreamRowsRes]("XREAD", slices.Clone(args)...)}
}

// CmdXReadGroup prepares XREADGROUP.
type CmdXReadGroup struct{ _AnyCmd[StreamRowsRes] }

func (CmdAPI) XReadGroup(group, consumer string, args ...any) CmdXReadGroup {
	return CmdXReadGroup{newAnyCmd[StreamRowsRes]("XREADGROUP", concatArgs([]any{"GROUP", group, consumer}, args)...)}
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

// CmdXTrim prepares XTRIM.
type CmdXTrim struct{ _AnyCmd[OneRes] }

func (CmdAPI) XTrim(key string, options ...any) CmdXTrim {
	return CmdXTrim{newAnyCmd[OneRes]("XTRIM", concatArgs([]any{key}, options)...)}
}

// CmdXPending prepares XPENDING.
type CmdXPending struct{ _AnyCmd[StreamPendingRes] }

func (CmdAPI) XPending(key, group string, options ...any) CmdXPending {
	return CmdXPending{newAnyCmd[StreamPendingRes]("XPENDING", concatArgs([]any{key, group}, options)...)}
}

// CmdXClaim prepares XCLAIM.
type CmdXClaim struct{ _AnyCmd[StreamRowsRes] }

func (CmdAPI) XClaim(key, group, consumer string, minIdleMillis int64, args ...any) CmdXClaim {
	return CmdXClaim{newAnyCmd[StreamRowsRes]("XCLAIM", concatArgs([]any{key, group, consumer, minIdleMillis}, args)...)}
}

// CmdXAutoClaim prepares XAUTOCLAIM.
type CmdXAutoClaim struct{ _AnyCmd[StreamAutoClaimRes] }

func (CmdAPI) XAutoClaim(key, group, consumer string, minIdleMillis int64, start string, options ...any) CmdXAutoClaim {
	return CmdXAutoClaim{newAnyCmd[StreamAutoClaimRes]("XAUTOCLAIM", concatArgs([]any{key, group, consumer, minIdleMillis, start}, options)...)}
}

// CmdXGroup prepares XGROUP.
type CmdXGroup struct{ _AnyCmd[MGetRes] }

func (CmdAPI) XGroup(subcommand, key string, args ...any) CmdXGroup {
	return CmdXGroup{newAnyCmd[MGetRes]("XGROUP", concatArgs([]any{subcommand, key}, args)...)}
}

// CmdXInfo prepares XINFO.
type CmdXInfo struct{ _AnyCmd[StreamInfoRes] }

func (CmdAPI) XInfo(subcommand, key string, args ...any) CmdXInfo {
	return CmdXInfo{newAnyCmd[StreamInfoRes]("XINFO", concatArgs([]any{subcommand, key}, args)...)}
}
