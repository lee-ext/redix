package redix

import "slices"

// TimeSeriesSampleRes decodes the latest sample returned by TS.GET. This API is experimental.
type TimeSeriesSampleRes struct{ cmdReply }

// GetT2 decodes the timestamp and value. An empty series has no present fields.
func (r *TimeSeriesSampleRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	reply, err := r.base.consume()
	if err != nil {
		return T2[R0, R1]{}, [2]bool{}, err
	}
	row, err := reply.arrayReply()
	if err != nil || row.Len() == 0 {
		return T2[R0, R1]{}, [2]bool{}, err
	}
	return getT2(row, getConvFunc[R0](), getConvFunc[R1]())
}

// TimeSeriesRowsRes decodes range or read replies. Use Get[Value] for rows
// with multiple aggregators or MGetT2[int64, Value] for TS.NRANGE values.
// This API is experimental.
type TimeSeriesRowsRes struct{ cmdReply }

// MGetT2 decodes two-field rows in reply order.
func (r *TimeSeriesRowsRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2[R0, R1]()
}

// CmdTSCreate prepares TS.CREATE. This API is experimental.
type CmdTSCreate struct{ cmdSpec[OneRes] }

// TSCreate creates a series with optional retention, encoding, and labels. This API is experimental.
func (_CmdAPI) TSCreate(key string, options ...any) CmdTSCreate {
	return CmdTSCreate{newCmd[OneRes]("TS.CREATE", cmdArgs([]any{key}, options)...)}
}

// CmdTSAlter prepares TS.ALTER. This API is experimental.
type CmdTSAlter struct{ cmdSpec[OneRes] }

// TSAlter updates a series' configuration. This API is experimental.
func (_CmdAPI) TSAlter(key string, options ...any) CmdTSAlter {
	return CmdTSAlter{newCmd[OneRes]("TS.ALTER", cmdArgs([]any{key}, options)...)}
}

// CmdTSAdd prepares TS.ADD. This API is experimental.
type CmdTSAdd struct{ cmdSpec[OneRes] }

// TSAdd writes a sample and returns its timestamp. Pass a timestamp in
// milliseconds, or "*" to use the current server time.
// This API is experimental.
func (_CmdAPI) TSAdd(key string, timestamp any, value float64, options ...any) CmdTSAdd {
	return CmdTSAdd{newCmd[OneRes]("TS.ADD", cmdArgs([]any{key, timestamp, value}, options)...)}
}

// CmdTSMAdd prepares TS.MADD. This API is experimental.
type CmdTSMAdd struct{ cmdSpec[MGetRes] }

// TSMAdd writes samples supplied as key, timestamp, value triples. This API is experimental.
func (_CmdAPI) TSMAdd(samples ...any) CmdTSMAdd {
	return CmdTSMAdd{newCmd[MGetRes]("TS.MADD", cmdArgs(nil, samples)...)}
}

// CmdTSIncrBy prepares TS.INCRBY. This API is experimental.
type CmdTSIncrBy struct{ cmdSpec[OneRes] }

// TSIncrBy increments the latest value and returns the written timestamp. This API is experimental.
func (_CmdAPI) TSIncrBy(key string, value float64, options ...any) CmdTSIncrBy {
	return CmdTSIncrBy{newCmd[OneRes]("TS.INCRBY", cmdArgs([]any{key, value}, options)...)}
}

// CmdTSDecrBy prepares TS.DECRBY. This API is experimental.
type CmdTSDecrBy struct{ cmdSpec[OneRes] }

// TSDecrBy decrements the latest value and returns the written timestamp. This API is experimental.
func (_CmdAPI) TSDecrBy(key string, value float64, options ...any) CmdTSDecrBy {
	return CmdTSDecrBy{newCmd[OneRes]("TS.DECRBY", cmdArgs([]any{key, value}, options)...)}
}

// CmdTSDel prepares TS.DEL. This API is experimental.
type CmdTSDel struct{ cmdSpec[OneRes] }

// TSDel deletes samples within an inclusive timestamp range. This API is experimental.
func (_CmdAPI) TSDel(key string, from, to int64) CmdTSDel {
	return CmdTSDel{newCmd[OneRes]("TS.DEL", key, from, to)}
}

// CmdTSCreateRule prepares TS.CREATERULE. This API is experimental.
type CmdTSCreateRule struct{ cmdSpec[OneRes] }

// TSCreateRule creates a compaction rule. An optional align timestamp sets the
// bucket alignment. Duration and timestamp use milliseconds.
// This API is experimental.
func (_CmdAPI) TSCreateRule(source, destination, aggregator string, bucketDuration int64, alignTimestamp ...int64) CmdTSCreateRule {
	return CmdTSCreateRule{newCmd[OneRes]("TS.CREATERULE",
		cmdArgs([]any{source, destination, "AGGREGATION", aggregator, bucketDuration}, alignTimestamp)...)}
}

// CmdTSDeleteRule prepares TS.DELETERULE. This API is experimental.
type CmdTSDeleteRule struct{ cmdStrings[OneRes] }

// TSDeleteRule removes a compaction rule. This API is experimental.
func (_CmdAPI) TSDeleteRule(source, destination string) CmdTSDeleteRule {
	return CmdTSDeleteRule{newKeyStringsCmd[OneRes]("TS.DELETERULE", source, destination)}
}

// CmdTSGet prepares TS.GET. This API is experimental.
type CmdTSGet struct {
	cmdStrings[TimeSeriesSampleRes]
}

// TSGet reads the sample with the highest timestamp. Pass "LATEST" to include
// the latest possibly partial compaction bucket.
// This API is experimental.
func (_CmdAPI) TSGet(key string, options ...string) CmdTSGet {
	return CmdTSGet{newKeyStringsCmd[TimeSeriesSampleRes]("TS.GET", key, options...)}
}

// CmdTSRange prepares TS.RANGE. This API is experimental.
type CmdTSRange struct{ cmdSpec[TimeSeriesRowsRes] }

// TSRange reads samples in increasing timestamp order. Use milliseconds or
// "-" and "+" for the range boundaries.
// This API is experimental.
func (_CmdAPI) TSRange(key string, from, to any, options ...any) CmdTSRange {
	return CmdTSRange{newCmd[TimeSeriesRowsRes]("TS.RANGE", cmdArgs([]any{key, from, to}, options)...)}
}

// CmdTSRevRange prepares TS.REVRANGE. This API is experimental.
type CmdTSRevRange struct{ cmdSpec[TimeSeriesRowsRes] }

// TSRevRange reads samples in decreasing timestamp order. Pass the lower
// boundary first.
// This API is experimental.
func (_CmdAPI) TSRevRange(key string, from, to any, options ...any) CmdTSRevRange {
	return CmdTSRevRange{newCmd[TimeSeriesRowsRes]("TS.REVRANGE", cmdArgs([]any{key, from, to}, options)...)}
}

// CmdTSRead prepares TS.READ. This API is experimental.
type CmdTSRead struct{ cmdSpec[TimeSeriesRowsRes] }

// TSRead reads samples from a timestamp, with optional blocking. It requires
// Redis 8.10 or later.
// This API is experimental.
func (_CmdAPI) TSRead(key string, timestamp any, options ...any) CmdTSRead {
	return CmdTSRead{newCmd[TimeSeriesRowsRes]("TS.READ", cmdArgs([]any{key, timestamp}, options)...)}
}

// TSMGet reads the latest sample of each series matching the supplied FILTER.
// Use BaseRes to decode the series, labels, and values.
// This API is experimental.
func (_CmdAPI) TSMGet(options ...any) CmdRaw {
	return newRaw("TS.MGET", cmdArgs(nil, options)...)
}

// TSMRange reads a range across series matching the supplied FILTER. This API is experimental.
func (_CmdAPI) TSMRange(from, to any, options ...any) CmdRaw {
	return newRaw("TS.MRANGE", cmdArgs([]any{from, to}, options)...)
}

// TSMRevRange reads a range across matching series in decreasing timestamp order. This API is experimental.
func (_CmdAPI) TSMRevRange(from, to any, options ...any) CmdRaw {
	return newRaw("TS.MREVRANGE", cmdArgs([]any{from, to}, options)...)
}

// CmdTSNRange prepares TS.NRANGE. This API is experimental.
type CmdTSNRange struct{ cmdStrings[TimeSeriesRowsRes] }

// TSNRange reads a range across explicit keys and groups values by timestamp.
// It requires Redis 8.10 or later. Cluster keys must share a slot.
// This API is experimental.
func (_CmdAPI) TSNRange(keys []string, from, to any, options ...any) CmdTSNRange {
	return CmdTSNRange{newTSNRange("TS.NRANGE", keys, from, to, options)}
}

// CmdTSNRevRange prepares TS.NREVRANGE. This API is experimental.
type CmdTSNRevRange struct{ cmdStrings[TimeSeriesRowsRes] }

// TSNRevRange is like TSNRange with timestamps in decreasing order. This API is experimental.
func (_CmdAPI) TSNRevRange(keys []string, from, to any, options ...any) CmdTSNRevRange {
	return CmdTSNRevRange{newTSNRange("TS.NREVRANGE", keys, from, to, options)}
}

func newTSNRange(cmd string, keys []string, from, to any, options []any) cmdStrings[TimeSeriesRowsRes] {
	return cmdStrings[TimeSeriesRowsRes]{raw: command{
		cmd: cmd, words: slices.Clone(keys), flags: _CmdWordsFirst | _CmdKeyCount,
		args: cmdArgs([]any{from, to}, options),
	}}
}

// CmdTSInfo prepares TS.INFO. This API is experimental.
type CmdTSInfo struct{ cmdStrings[MapRes] }

// TSInfo returns a series' metadata. Pass "DEBUG" for chunk details. This API is experimental.
func (_CmdAPI) TSInfo(key string, options ...string) CmdTSInfo {
	return CmdTSInfo{newKeyStringsCmd[MapRes]("TS.INFO", key, options...)}
}

// CmdTSQueryIndex prepares TS.QUERYINDEX. This API is experimental.
type CmdTSQueryIndex struct{ cmdStrings[MGetRes] }

// TSQueryIndex lists series matching the filters. This API is experimental.
func (_CmdAPI) TSQueryIndex(filters ...string) CmdTSQueryIndex {
	return CmdTSQueryIndex{newStringsCmd[MGetRes]("TS.QUERYINDEX", filters)}
}

// CmdTSQueryLabels prepares TS.QUERYLABELS. This API is experimental.
type CmdTSQueryLabels struct{ cmdStrings[MGetRes] }

// TSQueryLabels lists label names with "LABELS", or values with "VALUES" and
// a label name. Filters can follow. It requires Redis 8.10 or later.
// This API is experimental.
func (_CmdAPI) TSQueryLabels(subcommand string, args ...string) CmdTSQueryLabels {
	q := rawCommand("TS.QUERYLABELS")
	q.words = slices.Concat([]string{subcommand}, args)
	return CmdTSQueryLabels{cmdStrings[MGetRes]{raw: q}}
}
