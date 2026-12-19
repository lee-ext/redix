package redix

import "context"

// ScoredRes decodes sorted-set members or member-score pairs.
type ScoredRes struct{ _CmdReply }

func (r ScoredRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r ScoredRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return r.base.MGetT2[R0, R1]()
}

// GetMap decodes a member-score reply. Use WithScores when building a ZRange.
func (r ScoredRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

// Sorted sets.

// CmdZAdd prepares ZADD. Option methods return a copy of the command.
type CmdZAdd struct{ _KeyOptCmd }

func (CmdAPI) ZAdd(key string, entries ...any) CmdZAdd {
	return CmdZAdd{newKeyOptCmd("ZADD", concatArgs([]any{key}, entries))}
}

// NX adds new members only.
func (c CmdZAdd) NX() CmdZAdd { return CmdZAdd{c.withOpt("NX")} }

// XX updates existing members only.
func (c CmdZAdd) XX() CmdZAdd { return CmdZAdd{c.withOpt("XX")} }

// GT updates an existing member only if the new score is greater.
func (c CmdZAdd) GT() CmdZAdd { return CmdZAdd{c.withOpt("GT")} }

// LT updates an existing member only if the new score is lower.
func (c CmdZAdd) LT() CmdZAdd { return CmdZAdd{c.withOpt("LT")} }

// CH counts updated members as well as new members.
func (c CmdZAdd) CH() CmdZAdd { return CmdZAdd{c.withOpt("CH")} }

// Incr adds the score to the existing score and returns the new score.
// Use it with one score and member pair.
func (c CmdZAdd) Incr() CmdZAdd { return CmdZAdd{c.withOpt("INCR")} }

// CmdZRem prepares ZREM.
type CmdZRem struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZRem(key string, members ...any) CmdZRem {
	return CmdZRem{newAnyCmd[OneRes]("ZREM", concatArgs([]any{key}, members)...)}
}

// CmdZScore prepares ZSCORE.
type CmdZScore struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZScore(key string, member any) CmdZScore {
	return CmdZScore{newAnyCmd[OneRes]("ZSCORE", key, member)}
}

// CmdZMScore prepares ZMSCORE.
type CmdZMScore struct{ _AnyCmd[MGetRes] }

func (CmdAPI) ZMScore(key string, members ...any) CmdZMScore {
	return CmdZMScore{newAnyCmd[MGetRes]("ZMSCORE", concatArgs([]any{key}, members)...)}
}

// CmdZRange prepares ZRANGE. Each option returns a copy.
type CmdZRange struct {
	key        string
	start      any
	stop       any
	by         string
	rev        bool
	offset     int64
	count      int64
	hasLimit   bool
	withScores bool
}

func (CmdAPI) ZRange(key string, start, stop any) CmdZRange {
	return CmdZRange{key: key, start: start, stop: stop}
}

func (c CmdZRange) ByScore() CmdZRange {
	c.by = "BYSCORE"
	return c
}

func (c CmdZRange) ByLex() CmdZRange {
	c.by = "BYLEX"
	return c
}

func (c CmdZRange) Rev() CmdZRange {
	c.rev = true
	return c
}

func (c CmdZRange) Limit(offset, count int64) CmdZRange {
	c.offset, c.count, c.hasLimit = offset, count, true
	return c
}

// WithScores includes each member's score in the reply.
func (c CmdZRange) WithScores() CmdZRange {
	c.withScores = true
	return c
}

func (c CmdZRange) rawCmd() _Command {
	args := make([]any, 2, 8)
	args[0], args[1] = c.start, c.stop
	if c.by != "" {
		args = append(args, c.by)
	}
	if c.rev {
		args = append(args, "REV")
	}
	if c.hasLimit {
		args = append(args, "LIMIT", c.offset, c.count)
	}
	if c.withScores {
		args = append(args, "WITHSCORES")
	}
	return _Command{cmd: "ZRANGE", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdZRange) Exec(ex Executor) ScoredRes {
	return ScoredRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdZRange) ExecWithCtx(ctx context.Context, ex Executor) ScoredRes {
	return ScoredRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdZRank prepares ZRANK.
type CmdZRank struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZRank(key string, member any) CmdZRank {
	return CmdZRank{newAnyCmd[OneRes]("ZRANK", key, member)}
}

// CmdZRevRank prepares ZREVRANK.
type CmdZRevRank struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZRevRank(key string, member any) CmdZRevRank {
	return CmdZRevRank{newAnyCmd[OneRes]("ZREVRANK", key, member)}
}

// CmdZCard prepares ZCARD.
type CmdZCard struct{ _KeyCmd[OneRes] }

func (CmdAPI) ZCard(key string) CmdZCard {
	return CmdZCard{newKeyCmd[OneRes]("ZCARD", key)}
}

// CmdZCount prepares ZCOUNT.
type CmdZCount struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZCount(key string, min, max any) CmdZCount {
	return CmdZCount{newAnyCmd[OneRes]("ZCOUNT", key, min, max)}
}

// CmdZIncrBy prepares ZINCRBY.
type CmdZIncrBy struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZIncrBy(key string, amount float64, member any) CmdZIncrBy {
	return CmdZIncrBy{newAnyCmd[OneRes]("ZINCRBY", key, amount, member)}
}

// CmdZPopMin prepares ZPOPMIN.
type CmdZPopMin struct{ _AnyCmd[ScoredRes] }

func (CmdAPI) ZPopMin(key string, count ...int64) CmdZPopMin {
	return CmdZPopMin{newAnyCmd[ScoredRes]("ZPOPMIN", concatArgs([]any{key}, count)...)}
}

// CmdZPopMax prepares ZPOPMAX.
type CmdZPopMax struct{ _AnyCmd[ScoredRes] }

func (CmdAPI) ZPopMax(key string, count ...int64) CmdZPopMax {
	return CmdZPopMax{newAnyCmd[ScoredRes]("ZPOPMAX", concatArgs([]any{key}, count)...)}
}

// CmdZRemRangeByRank prepares ZREMRANGEBYRANK.
type CmdZRemRangeByRank struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZRemRangeByRank(key string, start, stop int64) CmdZRemRangeByRank {
	return CmdZRemRangeByRank{newAnyCmd[OneRes]("ZREMRANGEBYRANK", key, start, stop)}
}

// CmdZRemRangeByScore prepares ZREMRANGEBYSCORE.
type CmdZRemRangeByScore struct{ _AnyCmd[OneRes] }

func (CmdAPI) ZRemRangeByScore(key string, min, max any) CmdZRemRangeByScore {
	return CmdZRemRangeByScore{newAnyCmd[OneRes]("ZREMRANGEBYSCORE", key, min, max)}
}

// CmdZScan prepares ZSCAN.
type CmdZScan struct {
	key    string
	cursor uint64
	opts   _ScanOpts
}

func (CmdAPI) ZScan(key string, cursor uint64) CmdZScan {
	return CmdZScan{key: key, cursor: cursor}
}

func (c CmdZScan) Match(pattern string) CmdZScan {
	c.opts.match, c.opts.hasMatch = pattern, true
	return c
}

func (c CmdZScan) Count(count int64) CmdZScan {
	c.opts.count, c.opts.hasCount = count, true
	return c
}

func (c CmdZScan) rawCmd() _Command {
	args := make([]any, 1, 5)
	args[0] = c.cursor
	args = c.opts.appendTo(args)
	return _Command{cmd: "ZSCAN", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdZScan) Exec(ex Executor) ScanRes {
	return ScanRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdZScan) ExecWithCtx(ctx context.Context, ex Executor) ScanRes {
	return ScanRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}
