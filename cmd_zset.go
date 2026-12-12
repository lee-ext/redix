package redix

import (
	"context"
	"slices"
)

// ScoredRes decodes sorted-set members or member-score pairs.
type ScoredRes struct{ _CmdReply }

func (r *ScoredRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r *ScoredRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	if r.base.data.nestedPairs() {
		return r.base.MGetT2[R0, R1]()
	}
	return r.base.MGetT2Flat[R0, R1]()
}

func (r *ScoredRes) MGetT2Flat[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2Flat[R0, R1]()
}

// GetMap decodes a member-score reply. Use WithScores when building a ZRange.
func (r *ScoredRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	if r.base.data.nestedPairs() {
		return r.base.GetMap[K, V]()
	}
	return r.base.GetMapFlat[K, V]()
}

func (v Value) nestedPairs() bool {
	items, _, ok := v.aggregate(v.Kind())
	return ok && len(items) > 0 && items[0] == byte(KindArray)
}

// Sorted sets.

// CmdZAdd prepares ZADD. Option methods return a copy of the command.
type CmdZAdd struct{ _KeyOptionsCmd }

func (_CmdAPI) ZAdd(key string, entries ...any) CmdZAdd {
	return CmdZAdd{newKeyOptionsCmd("ZADD", concatArgs([]any{key}, entries))}
}

// NX adds new members only.
func (c CmdZAdd) NX() CmdZAdd { return CmdZAdd{c.withOptions("NX")} }

// XX updates existing members only.
func (c CmdZAdd) XX() CmdZAdd { return CmdZAdd{c.withOptions("XX")} }

// GT updates an existing member only if the new score is greater.
func (c CmdZAdd) GT() CmdZAdd { return CmdZAdd{c.withOptions("GT")} }

// LT updates an existing member only if the new score is lower.
func (c CmdZAdd) LT() CmdZAdd { return CmdZAdd{c.withOptions("LT")} }

// CH counts updated members as well as new members.
func (c CmdZAdd) CH() CmdZAdd { return CmdZAdd{c.withOptions("CH")} }

// Incr adds the score to the existing score and returns the new score.
// Use it with one score and member pair.
func (c CmdZAdd) Incr() CmdZAdd { return CmdZAdd{c.withOptions("INCR")} }

// CmdZRem prepares ZREM.
type CmdZRem struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZRem(key string, members ...any) CmdZRem {
	return CmdZRem{newAnyCmd[OneRes]("ZREM", concatArgs([]any{key}, members)...)}
}

// CmdZScore prepares ZSCORE.
type CmdZScore struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZScore(key string, member any) CmdZScore {
	return CmdZScore{newAnyCmd[OneRes]("ZSCORE", key, member)}
}

// CmdZMScore prepares ZMSCORE.
type CmdZMScore struct{ _AnyCmd[MGetRes] }

func (_CmdAPI) ZMScore(key string, members ...any) CmdZMScore {
	return CmdZMScore{newAnyCmd[MGetRes]("ZMSCORE", concatArgs([]any{key}, members)...)}
}

// CmdZRange prepares ZRANGE.
type CmdZRange struct {
	key     string
	start   any
	stop    any
	options []any
}

func (_CmdAPI) ZRange(key string, start, stop any, options ...any) CmdZRange {
	return CmdZRange{key: key, start: start, stop: stop, options: slices.Clone(options)}
}

func (c CmdZRange) rawCmd() _Command {
	return _Command{cmd: "ZRANGE", args: concatArgs([]any{c.key, c.start, c.stop}, c.options)}
}

func (c CmdZRange) Exec(ex Executor) ScoredRes {
	return ScoredRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdZRange) ExecWithCtx(ctx context.Context, ex Executor) ScoredRes {
	return ScoredRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

func (c CmdZRange) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// WithScores includes each member's score in the reply.
func (c CmdZRange) WithScores() CmdZRange {
	c.options = slices.Concat(c.options, []any{"WITHSCORES"})
	return c
}

// CmdZRank prepares ZRANK.
type CmdZRank struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZRank(key string, member any) CmdZRank {
	return CmdZRank{newAnyCmd[OneRes]("ZRANK", key, member)}
}

// CmdZRevRank prepares ZREVRANK.
type CmdZRevRank struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZRevRank(key string, member any) CmdZRevRank {
	return CmdZRevRank{newAnyCmd[OneRes]("ZREVRANK", key, member)}
}

// CmdZCard prepares ZCARD.
type CmdZCard struct{ _KeyCmd[OneRes] }

func (_CmdAPI) ZCard(key string) CmdZCard {
	return CmdZCard{newKeyCmd[OneRes]("ZCARD", key)}
}

// CmdZCount prepares ZCOUNT.
type CmdZCount struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZCount(key string, min, max any) CmdZCount {
	return CmdZCount{newAnyCmd[OneRes]("ZCOUNT", key, min, max)}
}

// CmdZIncrBy prepares ZINCRBY.
type CmdZIncrBy struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZIncrBy(key string, amount float64, member any) CmdZIncrBy {
	return CmdZIncrBy{newAnyCmd[OneRes]("ZINCRBY", key, amount, member)}
}

// CmdZPopMin prepares ZPOPMIN.
type CmdZPopMin struct{ _AnyCmd[ScoredRes] }

func (_CmdAPI) ZPopMin(key string, count ...int64) CmdZPopMin {
	return CmdZPopMin{newAnyCmd[ScoredRes]("ZPOPMIN", concatArgs([]any{key}, count)...)}
}

// CmdZPopMax prepares ZPOPMAX.
type CmdZPopMax struct{ _AnyCmd[ScoredRes] }

func (_CmdAPI) ZPopMax(key string, count ...int64) CmdZPopMax {
	return CmdZPopMax{newAnyCmd[ScoredRes]("ZPOPMAX", concatArgs([]any{key}, count)...)}
}

// CmdZRemRangeByRank prepares ZREMRANGEBYRANK.
type CmdZRemRangeByRank struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZRemRangeByRank(key string, start, stop int64) CmdZRemRangeByRank {
	return CmdZRemRangeByRank{newAnyCmd[OneRes]("ZREMRANGEBYRANK", key, start, stop)}
}

// CmdZRemRangeByScore prepares ZREMRANGEBYSCORE.
type CmdZRemRangeByScore struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ZRemRangeByScore(key string, min, max any) CmdZRemRangeByScore {
	return CmdZRemRangeByScore{newAnyCmd[OneRes]("ZREMRANGEBYSCORE", key, min, max)}
}

// CmdZScan prepares ZSCAN.
type CmdZScan struct{ _AnyCmd[ScanRes] }

func (_CmdAPI) ZScan(key string, cursor uint64, options ...any) CmdZScan {
	return CmdZScan{newAnyCmd[ScanRes]("ZSCAN", concatArgs([]any{key, cursor}, options)...)}
}
