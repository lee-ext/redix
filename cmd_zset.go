package redix

import (
	"context"
	"slices"
)

// ScoredRes decodes sorted-set members or member-score pairs.
type ScoredRes cmdReply

func (r *ScoredRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

func (r *ScoredRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r *ScoredRes) MGetT2[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	reply, _ := r.base.take()
	if reply.nestedPairs() {
		return reply.mgetT2[R0, R1]()
	}
	return reply.mgetT2Flat[R0, R1]()
}

func (r *ScoredRes) MGetT2Flat[R0, R1 RedisType]() ([]T2[T2[R0, R1], [2]bool], error) {
	return r.base.MGetT2Flat[R0, R1]()
}

// GetMap decodes a member-score reply. Use WithScores when building a ZRange.
func (r *ScoredRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	reply, _ := r.base.take()
	if reply.nestedPairs() {
		return reply.getMap[K, V]()
	}
	return reply.getMapFlat[K, V]()
}

func (r replyData) nestedPairs() bool {
	items, _, ok := r.data.aggregate(r.data.Kind())
	return ok && len(items) > 0 && items[0] == byte(KindArray)
}

// Sorted sets.

// CmdZAdd prepares ZADD. Option methods return a copy of the command.
type CmdZAdd struct{ cmdKeyOptions }

func (_CmdAPI) ZAdd(key string, entries ...any) CmdZAdd {
	return CmdZAdd{newCmdKeyOptions("ZADD", cmdArgs([]any{key}, entries))}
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
type CmdZRem struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZRem(key string, members ...any) CmdZRem {
	return CmdZRem{newCmd[OneRes]("ZREM", cmdArgs([]any{key}, members)...)}
}

// CmdZScore prepares ZSCORE.
type CmdZScore struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZScore(key string, member any) CmdZScore {
	return CmdZScore{newCmd[OneRes]("ZSCORE", key, member)}
}

// CmdZMScore prepares ZMSCORE.
type CmdZMScore struct{ cmdSpec[MGetRes] }

func (_CmdAPI) ZMScore(key string, members ...any) CmdZMScore {
	return CmdZMScore{newCmd[MGetRes]("ZMSCORE", cmdArgs([]any{key}, members)...)}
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

func (c CmdZRange) rawCmd() CmdRaw {
	return CmdRaw{cmd: "ZRANGE", args: cmdArgs([]any{c.key, c.start, c.stop}, c.options)}
}

func (c CmdZRange) Exec(conn Conn) ScoredRes {
	return (cmdSpec[ScoredRes]{raw: c.rawCmd()}).Exec(conn)
}

func (c CmdZRange) ExecWithCtx(ctx context.Context, conn Conn) ScoredRes {
	return (cmdSpec[ScoredRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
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
type CmdZRank struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZRank(key string, member any) CmdZRank {
	return CmdZRank{newCmd[OneRes]("ZRANK", key, member)}
}

// CmdZRevRank prepares ZREVRANK.
type CmdZRevRank struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZRevRank(key string, member any) CmdZRevRank {
	return CmdZRevRank{newCmd[OneRes]("ZREVRANK", key, member)}
}

// CmdZCard prepares ZCARD.
type CmdZCard struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZCard(key string) CmdZCard {
	return CmdZCard{newCmd[OneRes]("ZCARD", key)}
}

// CmdZCount prepares ZCOUNT.
type CmdZCount struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZCount(key string, min, max any) CmdZCount {
	return CmdZCount{newCmd[OneRes]("ZCOUNT", key, min, max)}
}

// CmdZIncrBy prepares ZINCRBY.
type CmdZIncrBy struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZIncrBy(key string, amount float64, member any) CmdZIncrBy {
	return CmdZIncrBy{newCmd[OneRes]("ZINCRBY", key, amount, member)}
}

// CmdZPopMin prepares ZPOPMIN.
type CmdZPopMin struct{ cmdSpec[ScoredRes] }

func (_CmdAPI) ZPopMin(key string, count ...int64) CmdZPopMin {
	return CmdZPopMin{newCmd[ScoredRes]("ZPOPMIN", cmdArgs([]any{key}, count)...)}
}

// CmdZPopMax prepares ZPOPMAX.
type CmdZPopMax struct{ cmdSpec[ScoredRes] }

func (_CmdAPI) ZPopMax(key string, count ...int64) CmdZPopMax {
	return CmdZPopMax{newCmd[ScoredRes]("ZPOPMAX", cmdArgs([]any{key}, count)...)}
}

// CmdZRemRangeByRank prepares ZREMRANGEBYRANK.
type CmdZRemRangeByRank struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZRemRangeByRank(key string, start, stop int64) CmdZRemRangeByRank {
	return CmdZRemRangeByRank{newCmd[OneRes]("ZREMRANGEBYRANK", key, start, stop)}
}

// CmdZRemRangeByScore prepares ZREMRANGEBYSCORE.
type CmdZRemRangeByScore struct{ cmdSpec[OneRes] }

func (_CmdAPI) ZRemRangeByScore(key string, min, max any) CmdZRemRangeByScore {
	return CmdZRemRangeByScore{newCmd[OneRes]("ZREMRANGEBYSCORE", key, min, max)}
}

// CmdZScan prepares ZSCAN.
type CmdZScan struct{ cmdSpec[ScanRes] }

func (_CmdAPI) ZScan(key string, cursor uint64, options ...any) CmdZScan {
	return CmdZScan{newCmd[ScanRes]("ZSCAN", cmdArgs([]any{key, cursor}, options)...)}
}
