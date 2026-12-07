package redix

// StreamRowsRes decodes stream entries or per-stream batches.
type StreamRowsRes cmdReply

func (r *StreamRowsRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r *StreamRowsRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r *StreamRowsRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2[R0, R1]()
}

// GetMap decodes stream entries by ID or batches by stream name.
func (r *StreamRowsRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

// PendingRes decodes the XPENDING summary or its per-message rows.
type PendingRes cmdReply

func (r *PendingRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r *PendingRes) GetT4[R0, R1, R2, R3 RedisType]() (T4[R0, R1, R2, R3], [4]bool, error) {
	return r.base.GetT4[R0, R1, R2, R3]()
}

func (r *PendingRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T2[T4[R0, R1, R2, R3], [4]bool], error) {
	return r.base.MGetT4[R0, R1, R2, R3]()
}

// AutoClaimRes decodes the XAUTOCLAIM cursor, entries, and optional deleted IDs.
type AutoClaimRes cmdReply

func (r *AutoClaimRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r *AutoClaimRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

func (r *AutoClaimRes) GetT3[R0, R1, R2 RedisType]() (T3[R0, R1, R2], [3]bool, error) {
	return r.base.GetT3[R0, R1, R2]()
}

// StreamInfoRes decodes stream metadata or a collection of metadata replies.
type StreamInfoRes cmdReply

func (r *StreamInfoRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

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
type CmdXAdd struct{ cmdKeyOptions }

func (_CmdAPI) XAdd(key, id string, fields ...any) CmdXAdd {
	return CmdXAdd{newCmdKeyOptions("XADD", cmdArgs([]any{key, id}, fields))}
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
type CmdXLen struct{ cmdSpec[OneRes] }

func (_CmdAPI) XLen(key string) CmdXLen {
	return CmdXLen{newCmd[OneRes]("XLEN", key)}
}

// CmdXRange prepares XRANGE.
type CmdXRange struct{ cmdSpec[StreamRowsRes] }

func (_CmdAPI) XRange(key, start, end string, options ...any) CmdXRange {
	return CmdXRange{newCmd[StreamRowsRes]("XRANGE", cmdArgs([]any{key, start, end}, options)...)}
}

// CmdXRevRange prepares XREVRANGE.
type CmdXRevRange struct{ cmdSpec[StreamRowsRes] }

func (_CmdAPI) XRevRange(key, end, start string, options ...any) CmdXRevRange {
	return CmdXRevRange{newCmd[StreamRowsRes]("XREVRANGE", cmdArgs([]any{key, end, start}, options)...)}
}

// CmdXRead prepares XREAD.
type CmdXRead struct{ cmdSpec[StreamRowsRes] }

func (_CmdAPI) XRead(args ...any) CmdXRead {
	return CmdXRead{newCmd[StreamRowsRes]("XREAD", cmdArgs(nil, args)...)}
}

// CmdXReadGroup prepares XREADGROUP.
type CmdXReadGroup struct{ cmdSpec[StreamRowsRes] }

func (_CmdAPI) XReadGroup(group, consumer string, args ...any) CmdXReadGroup {
	return CmdXReadGroup{newCmd[StreamRowsRes]("XREADGROUP", cmdArgs([]any{"GROUP", group, consumer}, args)...)}
}

// CmdXAck prepares XACK.
type CmdXAck struct{ cmdSpec[OneRes] }

func (_CmdAPI) XAck(key, group string, ids ...string) CmdXAck {
	return CmdXAck{newCmd[OneRes]("XACK", cmdArgs([]any{key, group}, ids)...)}
}

// CmdXDel prepares XDEL.
type CmdXDel struct{ cmdSpec[OneRes] }

func (_CmdAPI) XDel(key string, ids ...string) CmdXDel {
	return CmdXDel{newCmd[OneRes]("XDEL", cmdArgs([]any{key}, ids)...)}
}

// CmdXTrim prepares XTRIM.
type CmdXTrim struct{ cmdSpec[OneRes] }

func (_CmdAPI) XTrim(key string, options ...any) CmdXTrim {
	return CmdXTrim{newCmd[OneRes]("XTRIM", cmdArgs([]any{key}, options)...)}
}

// CmdXPending prepares XPENDING.
type CmdXPending struct{ cmdSpec[PendingRes] }

func (_CmdAPI) XPending(key, group string, options ...any) CmdXPending {
	return CmdXPending{newCmd[PendingRes]("XPENDING", cmdArgs([]any{key, group}, options)...)}
}

// CmdXClaim prepares XCLAIM.
type CmdXClaim struct{ cmdSpec[StreamRowsRes] }

func (_CmdAPI) XClaim(key, group, consumer string, minIdle int64, args ...any) CmdXClaim {
	return CmdXClaim{newCmd[StreamRowsRes]("XCLAIM", cmdArgs([]any{key, group, consumer, minIdle}, args)...)}
}

// CmdXAutoClaim prepares XAUTOCLAIM.
type CmdXAutoClaim struct{ cmdSpec[AutoClaimRes] }

func (_CmdAPI) XAutoClaim(key, group, consumer string, minIdle int64, start string, options ...any) CmdXAutoClaim {
	return CmdXAutoClaim{newCmd[AutoClaimRes]("XAUTOCLAIM", cmdArgs([]any{key, group, consumer, minIdle, start}, options)...)}
}

// CmdXGroup prepares XGROUP.
type CmdXGroup struct{ cmdSpec[MGetRes] }

func (_CmdAPI) XGroup(subCmd, key string, args ...any) CmdXGroup {
	return CmdXGroup{newCmd[MGetRes]("XGROUP", cmdArgs([]any{subCmd, key}, args)...)}
}

// CmdXInfo prepares XINFO.
type CmdXInfo struct{ cmdSpec[StreamInfoRes] }

func (_CmdAPI) XInfo(subCmd, key string, args ...any) CmdXInfo {
	return CmdXInfo{newCmd[StreamInfoRes]("XINFO", cmdArgs([]any{subCmd, key}, args)...)}
}
