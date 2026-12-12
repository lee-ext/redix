package redix

import "slices"

// StreamRowsRes decodes stream entries or per-stream batches.
type StreamRowsRes struct{ _CmdReply }

func (r *StreamRowsRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r *StreamRowsRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2[R0, R1]()
}

// GetMap decodes stream entries by ID or batches by stream key.
func (r *StreamRowsRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

// StreamPendingRes decodes the XPENDING summary or its per-message rows.
type StreamPendingRes struct{ _CmdReply }

func (r *StreamPendingRes) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	return r.base.GetT4[R0, R1, R2, R3]()
}

func (r *StreamPendingRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T2[T4[R0, R1, R2, R3], [4]bool], error) {
	return r.base.MGetT4[R0, R1, R2, R3]()
}

// StreamAutoClaimRes decodes the XAUTOCLAIM cursor, entries, and optional deleted IDs.
type StreamAutoClaimRes struct{ _CmdReply }

func (r *StreamAutoClaimRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

func (r *StreamAutoClaimRes) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	return r.base.GetT3[R0, R1, R2]()
}

// StreamInfoRes decodes stream metadata or a collection of metadata replies.
type StreamInfoRes struct{ _CmdReply }

func (r *StreamInfoRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r *StreamInfoRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return (*MapRes)(r).GetMap[K, V]()
}

// MGetT2 returns the fields in a metadata reply in reply order.
func (r *StreamInfoRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return (*MapRes)(r).MGetT2[R0, R1]()
}

// Streams.

// CmdXAdd prepares XADD. Option methods return a copy of the command.
type CmdXAdd struct{ _KeyOptionsCmd }

func (_CmdAPI) XAdd(key, id string, pairs ...any) CmdXAdd {
	return CmdXAdd{newKeyOptionsCmd("XADD", concatArgs([]any{key, id}, pairs))}
}

// WithOptions adds options before the entry ID in command order.
func (c CmdXAdd) WithOptions(options ...any) CmdXAdd {
	return CmdXAdd{c.withOptions(options...)}
}

// NoMkStream appends the entry only if the stream already exists.
func (c CmdXAdd) NoMkStream() CmdXAdd { return c.WithOptions("NOMKSTREAM") }

// MaxLen trims the stream to at most length entries.
func (c CmdXAdd) MaxLen(length int64) CmdXAdd { return c.WithOptions("MAXLEN", length) }

// MaxLenApprox trims the stream to approximately length entries.
func (c CmdXAdd) MaxLenApprox(length int64) CmdXAdd {
	return c.WithOptions("MAXLEN", "~", length)
}

// MinID trims entries with IDs lower than id.
func (c CmdXAdd) MinID(id string) CmdXAdd { return c.WithOptions("MINID", id) }

// MinIDApprox trims entries approximately below id.
func (c CmdXAdd) MinIDApprox(id string) CmdXAdd { return c.WithOptions("MINID", "~", id) }

// Limit caps the entries examined by a preceding MaxLenApprox or MinIDApprox.
func (c CmdXAdd) Limit(count int64) CmdXAdd { return c.WithOptions("LIMIT", count) }

// CmdXLen prepares XLEN.
type CmdXLen struct{ _KeyCmd[OneRes] }

func (_CmdAPI) XLen(key string) CmdXLen {
	return CmdXLen{newKeyCmd[OneRes]("XLEN", key)}
}

// CmdXRange prepares XRANGE.
type CmdXRange struct{ _AnyCmd[StreamRowsRes] }

func (_CmdAPI) XRange(key, start, end string, options ...any) CmdXRange {
	return CmdXRange{newAnyCmd[StreamRowsRes]("XRANGE", concatArgs([]any{key, start, end}, options)...)}
}

// CmdXRevRange prepares XREVRANGE.
type CmdXRevRange struct{ _AnyCmd[StreamRowsRes] }

func (_CmdAPI) XRevRange(key, end, start string, options ...any) CmdXRevRange {
	return CmdXRevRange{newAnyCmd[StreamRowsRes]("XREVRANGE", concatArgs([]any{key, end, start}, options)...)}
}

// CmdXRead prepares XREAD.
type CmdXRead struct{ _AnyCmd[StreamRowsRes] }

func (_CmdAPI) XRead(args ...any) CmdXRead {
	return CmdXRead{newAnyCmd[StreamRowsRes]("XREAD", slices.Clone(args)...)}
}

// CmdXReadGroup prepares XREADGROUP.
type CmdXReadGroup struct{ _AnyCmd[StreamRowsRes] }

func (_CmdAPI) XReadGroup(group, consumer string, args ...any) CmdXReadGroup {
	return CmdXReadGroup{newAnyCmd[StreamRowsRes]("XREADGROUP", concatArgs([]any{"GROUP", group, consumer}, args)...)}
}

// CmdXAck prepares XACK.
type CmdXAck struct{ _StrCmd[OneRes] }

func (_CmdAPI) XAck(key, group string, ids ...string) CmdXAck {
	q := _StrArgs{cmd: "XACK", key: key, flags: _CmdKey, words: slices.Concat([]string{group}, ids)}
	return CmdXAck{_StrCmd[OneRes]{args: q}}
}

// CmdXDel prepares XDEL.
type CmdXDel struct{ _StrCmd[OneRes] }

func (_CmdAPI) XDel(key string, ids ...string) CmdXDel {
	return CmdXDel{newKeyStrCmd[OneRes]("XDEL", key, ids...)}
}

// CmdXTrim prepares XTRIM.
type CmdXTrim struct{ _AnyCmd[OneRes] }

func (_CmdAPI) XTrim(key string, options ...any) CmdXTrim {
	return CmdXTrim{newAnyCmd[OneRes]("XTRIM", concatArgs([]any{key}, options)...)}
}

// CmdXPending prepares XPENDING.
type CmdXPending struct{ _AnyCmd[StreamPendingRes] }

func (_CmdAPI) XPending(key, group string, options ...any) CmdXPending {
	return CmdXPending{newAnyCmd[StreamPendingRes]("XPENDING", concatArgs([]any{key, group}, options)...)}
}

// CmdXClaim prepares XCLAIM.
type CmdXClaim struct{ _AnyCmd[StreamRowsRes] }

func (_CmdAPI) XClaim(key, group, consumer string, minIdleMillis int64, args ...any) CmdXClaim {
	return CmdXClaim{newAnyCmd[StreamRowsRes]("XCLAIM", concatArgs([]any{key, group, consumer, minIdleMillis}, args)...)}
}

// CmdXAutoClaim prepares XAUTOCLAIM.
type CmdXAutoClaim struct{ _AnyCmd[StreamAutoClaimRes] }

func (_CmdAPI) XAutoClaim(key, group, consumer string, minIdleMillis int64, start string, options ...any) CmdXAutoClaim {
	return CmdXAutoClaim{newAnyCmd[StreamAutoClaimRes]("XAUTOCLAIM", concatArgs([]any{key, group, consumer, minIdleMillis, start}, options)...)}
}

// CmdXGroup prepares XGROUP.
type CmdXGroup struct{ _AnyCmd[MGetRes] }

func (_CmdAPI) XGroup(subcommand, key string, args ...any) CmdXGroup {
	return CmdXGroup{newAnyCmd[MGetRes]("XGROUP", concatArgs([]any{subcommand, key}, args)...)}
}

// CmdXInfo prepares XINFO.
type CmdXInfo struct{ _AnyCmd[StreamInfoRes] }

func (_CmdAPI) XInfo(subcommand, key string, args ...any) CmdXInfo {
	return CmdXInfo{newAnyCmd[StreamInfoRes]("XINFO", concatArgs([]any{subcommand, key}, args)...)}
}
