package redix

import "slices"

// TSSampleRes decodes the latest sample returned by TS.GET. This API is experimental.
type TSSampleRes struct{ _CmdReply }

// GetT2 decodes the timestamp and value. An empty series has no present fields.
func (r TSSampleRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	reply, err := r.base.reply()
	if err != nil {
		return T2[R0, R1]{}, [2]bool{}, err
	}
	row, err := reply.arrayReply()
	if err != nil || row.Len() == 0 {
		return T2[R0, R1]{}, [2]bool{}, err
	}
	return getT2(row, valueConverter[R0](), valueConverter[R1]())
}

// TSRowsRes decodes range or read replies. Use Get[Value] for rows
// with multiple aggregators or MGetT2[int64, Value] for TS.NRANGE values.
// This API is experimental.
type TSRowsRes struct{ _CmdReply }

// MGetT2 decodes two-field rows in reply order with parallel presence flags.
func (r TSRowsRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return r.base.MGetT2[R0, R1]()
}

type _TSLabelCmd struct{ _MixedCmd[OneRes] }

func newTSLabelCmd(cmd string, args ...any) _TSLabelCmd {
	return _TSLabelCmd{_MixedCmd[OneRes]{args: _MixedArgs{cmd: cmd, args: args, info: lookupCmdInfo(cmd)}}}
}

func (c _TSLabelCmd) withLabels(pairs []string) _TSLabelCmd {
	if len(c.args.words) == 0 {
		words := make([]string, 0, len(pairs)+1)
		words = append(words, "LABELS")
		c.args.words = append(words, pairs...)
	} else {
		c.args.words = append(slices.Clone(c.args.words), pairs...)
	}
	return c
}

// CmdTSCreate prepares TS.CREATE. This API is experimental.
type CmdTSCreate struct{ _TSLabelCmd }

// TSCreate creates a series with optional retention, encoding, and labels. This API is experimental.
func (CmdAPI) TSCreate(key string, options ...any) CmdTSCreate {
	return CmdTSCreate{newTSLabelCmd("TS.CREATE", concatArgs([]any{key}, options)...)}
}

// Labels appends LABELS field-value pairs at the end of the command.
// Do not also pass "LABELS" in options.
func (c CmdTSCreate) Labels(pairs ...string) CmdTSCreate {
	return CmdTSCreate{c.withLabels(pairs)}
}

// CmdTSAlter prepares TS.ALTER. This API is experimental.
type CmdTSAlter struct{ _TSLabelCmd }

// TSAlter updates a series' configuration. This API is experimental.
func (CmdAPI) TSAlter(key string, options ...any) CmdTSAlter {
	return CmdTSAlter{newTSLabelCmd("TS.ALTER", concatArgs([]any{key}, options)...)}
}

// Labels appends LABELS field-value pairs at the end of the command.
// Calling Labels() with no arguments clears all labels. Do not also pass "LABELS" in options.
func (c CmdTSAlter) Labels(pairs ...string) CmdTSAlter {
	return CmdTSAlter{c.withLabels(pairs)}
}

// CmdTSAdd prepares TS.ADD. This API is experimental.
type CmdTSAdd struct{ _TSLabelCmd }

// TSAdd writes a sample and returns its timestamp. Pass a timestamp in
// milliseconds, or "*" to use the current server time.
// This API is experimental.
func (CmdAPI) TSAdd(key string, timestamp any, value float64, options ...any) CmdTSAdd {
	return CmdTSAdd{newTSLabelCmd("TS.ADD", concatArgs([]any{key, timestamp, value}, options)...)}
}

// Labels appends LABELS field-value pairs at the end of the command.
// Do not also pass "LABELS" in options.
func (c CmdTSAdd) Labels(pairs ...string) CmdTSAdd {
	return CmdTSAdd{c.withLabels(pairs)}
}

// CmdTSMAdd prepares TS.MADD. This API is experimental.
type CmdTSMAdd struct{ _AnyCmd[MGetRes] }

// TSMAdd writes samples supplied as key, timestamp, value triples. This API is experimental.
func (CmdAPI) TSMAdd(samples ...any) CmdTSMAdd {
	return CmdTSMAdd{newAnyCmd[MGetRes]("TS.MADD", slices.Clone(samples)...)}
}

// CmdTSIncrBy prepares TS.INCRBY. This API is experimental.
type CmdTSIncrBy struct{ _TSLabelCmd }

// TSIncrBy increments the latest value and returns the written timestamp. This API is experimental.
func (CmdAPI) TSIncrBy(key string, value float64, options ...any) CmdTSIncrBy {
	return CmdTSIncrBy{newTSLabelCmd("TS.INCRBY", concatArgs([]any{key, value}, options)...)}
}

// Labels appends LABELS field-value pairs at the end of the command.
// Do not also pass "LABELS" in options.
func (c CmdTSIncrBy) Labels(pairs ...string) CmdTSIncrBy {
	return CmdTSIncrBy{c.withLabels(pairs)}
}

// CmdTSDecrBy prepares TS.DECRBY. This API is experimental.
type CmdTSDecrBy struct{ _TSLabelCmd }

// TSDecrBy decrements the latest value and returns the written timestamp. This API is experimental.
func (CmdAPI) TSDecrBy(key string, value float64, options ...any) CmdTSDecrBy {
	return CmdTSDecrBy{newTSLabelCmd("TS.DECRBY", concatArgs([]any{key, value}, options)...)}
}

// Labels appends LABELS field-value pairs at the end of the command.
// Do not also pass "LABELS" in options.
func (c CmdTSDecrBy) Labels(pairs ...string) CmdTSDecrBy {
	return CmdTSDecrBy{c.withLabels(pairs)}
}

// CmdTSDel prepares TS.DEL. This API is experimental.
type CmdTSDel struct{ _AnyCmd[OneRes] }

// TSDel deletes samples within an inclusive timestamp range. This API is experimental.
func (CmdAPI) TSDel(key string, from, to int64) CmdTSDel {
	return CmdTSDel{newAnyCmd[OneRes]("TS.DEL", key, from, to)}
}

// CmdTSCreateRule prepares TS.CREATERULE. This API is experimental.
type CmdTSCreateRule struct{ _AnyCmd[OneRes] }

// TSCreateRule creates a compaction rule. An optional align timestamp sets the
// bucket alignment. Duration and timestamp use milliseconds.
// This API is experimental.
func (CmdAPI) TSCreateRule(source, destination, aggregator string, bucketDuration int64, alignTimestamp ...int64) CmdTSCreateRule {
	return CmdTSCreateRule{newAnyCmd[OneRes]("TS.CREATERULE",
		concatArgs([]any{source, destination, "AGGREGATION", aggregator, bucketDuration}, alignTimestamp)...)}
}

// CmdTSDeleteRule prepares TS.DELETERULE. This API is experimental.
type CmdTSDeleteRule struct{ _StrCmd[OneRes] }

// TSDeleteRule removes a compaction rule. This API is experimental.
func (CmdAPI) TSDeleteRule(source, destination string) CmdTSDeleteRule {
	return CmdTSDeleteRule{newKeyStrCmd[OneRes]("TS.DELETERULE", source, destination)}
}

// CmdTSGet prepares TS.GET. This API is experimental.
type CmdTSGet struct {
	_StrCmd[TSSampleRes]
}

// TSGet reads the sample with the highest timestamp. Pass "LATEST" to include
// the latest possibly partial compaction bucket.
// This API is experimental.
func (CmdAPI) TSGet(key string, options ...string) CmdTSGet {
	return CmdTSGet{newKeyStrCmd[TSSampleRes]("TS.GET", key, options...)}
}

// CmdTSRange prepares TS.RANGE. This API is experimental.
type CmdTSRange struct{ _AnyCmd[TSRowsRes] }

// TSRange reads samples in increasing timestamp order. Use milliseconds or
// "-" and "+" for the range boundaries.
// This API is experimental.
func (CmdAPI) TSRange(key string, from, to any, options ...any) CmdTSRange {
	return CmdTSRange{newAnyCmd[TSRowsRes]("TS.RANGE", concatArgs([]any{key, from, to}, options)...)}
}

// CmdTSRevRange prepares TS.REVRANGE. This API is experimental.
type CmdTSRevRange struct{ _AnyCmd[TSRowsRes] }

// TSRevRange reads samples in decreasing timestamp order. Pass the lower
// boundary first.
// This API is experimental.
func (CmdAPI) TSRevRange(key string, from, to any, options ...any) CmdTSRevRange {
	return CmdTSRevRange{newAnyCmd[TSRowsRes]("TS.REVRANGE", concatArgs([]any{key, from, to}, options)...)}
}

// CmdTSRead prepares TS.READ. This API is experimental.
type CmdTSRead struct{ _AnyCmd[TSRowsRes] }

// TSRead reads samples from a timestamp, with optional blocking. It requires
// Redis 8.10 or later.
// This API is experimental.
func (CmdAPI) TSRead(key string, timestamp any, options ...any) CmdTSRead {
	return CmdTSRead{newAnyCmd[TSRowsRes]("TS.READ", concatArgs([]any{key, timestamp}, options)...)}
}

// TSMGet reads the latest sample of each series matching the supplied FILTER.
// Use BaseRes to decode the series, labels, and values.
// This API is experimental.
func (CmdAPI) TSMGet(options ...any) CmdRaw {
	return newRaw("TS.MGET", slices.Clone(options)...)
}

// TSMRange reads a range across series matching the supplied FILTER. This API is experimental.
func (CmdAPI) TSMRange(from, to any, options ...any) CmdRaw {
	return newRaw("TS.MRANGE", concatArgs([]any{from, to}, options)...)
}

// TSMRevRange reads a range across matching series in decreasing timestamp order. This API is experimental.
func (CmdAPI) TSMRevRange(from, to any, options ...any) CmdRaw {
	return newRaw("TS.MREVRANGE", concatArgs([]any{from, to}, options)...)
}

// CmdTSNRange prepares TS.NRANGE. This API is experimental.
type CmdTSNRange struct{ _MixedCmd[TSRowsRes] }

// TSNRange reads a range across explicit keys and groups values by timestamp.
// It requires Redis 8.10 or later. Cluster keys must share a slot.
// This API is experimental.
func (CmdAPI) TSNRange(keys []string, from, to any, options ...any) CmdTSNRange {
	return CmdTSNRange{newTSNRangeCmd("TS.NRANGE", keys, from, to, options)}
}

// CmdTSNRevRange prepares TS.NREVRANGE. This API is experimental.
type CmdTSNRevRange struct{ _MixedCmd[TSRowsRes] }

// TSNRevRange is like TSNRange with timestamps in decreasing order. This API is experimental.
func (CmdAPI) TSNRevRange(keys []string, from, to any, options ...any) CmdTSNRevRange {
	return CmdTSNRevRange{newTSNRangeCmd("TS.NREVRANGE", keys, from, to, options)}
}

func newTSNRangeCmd(cmd string, keys []string, from, to any, options []any) _MixedCmd[TSRowsRes] {
	return _MixedCmd[TSRowsRes]{args: _MixedArgs{
		cmd: cmd, words: slices.Clone(keys), flags: _CmdWordsFirst | _CmdKeyCount,
		args: concatArgs([]any{from, to}, options), info: lookupCmdInfo(cmd),
	}}
}

// CmdTSInfo prepares TS.INFO. This API is experimental.
type CmdTSInfo struct{ _StrCmd[MapRes] }

// TSInfo returns a series' metadata. Pass "DEBUG" for chunk details. This API is experimental.
func (CmdAPI) TSInfo(key string, options ...string) CmdTSInfo {
	return CmdTSInfo{newKeyStrCmd[MapRes]("TS.INFO", key, options...)}
}

// CmdTSQueryIndex prepares TS.QUERYINDEX. This API is experimental.
type CmdTSQueryIndex struct{ _StrCmd[MGetRes] }

// TSQueryIndex lists series matching the filters. This API is experimental.
func (CmdAPI) TSQueryIndex(filters ...string) CmdTSQueryIndex {
	return CmdTSQueryIndex{newStrCmd[MGetRes]("TS.QUERYINDEX", filters)}
}

// CmdTSQueryLabels prepares TS.QUERYLABELS. This API is experimental.
type CmdTSQueryLabels struct{ _StrCmd[MGetRes] }

// TSQueryLabels lists label names with "LABELS", or values with "VALUES" and
// a label name. Filters can follow. It requires Redis 8.10 or later.
// This API is experimental.
func (CmdAPI) TSQueryLabels(subcommand string, args ...string) CmdTSQueryLabels {
	q := newStrArgs("TS.QUERYLABELS")
	q.words = slices.Concat([]string{subcommand}, args)
	return CmdTSQueryLabels{_StrCmd[MGetRes]{args: q}}
}
