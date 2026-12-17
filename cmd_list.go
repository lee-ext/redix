package redix

import (
	"context"
	"slices"
	"time"
)

// Lists.

// ListPopRes decodes a list key and the element popped by BLPOP or BRPOP.
type ListPopRes struct{ _CmdReply }

// GetT2 returns the key, the element, and their presence flags.
// A server timeout leaves both flags false.
func (r ListPopRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

// ListMPopRes decodes the list key and the elements popped by LMPOP.
type ListMPopRes struct{ _CmdReply }

// GetT2 returns the key and the nested reply. Use Value for the elements.
func (r ListMPopRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

// GetKeyValues returns the key and a new slice of decoded elements, with one presence
// flag per element. When all lists are empty, it returns a zero tuple and nil flags.
func (r ListMPopRes) GetKeyValues[T RedisType]() (T2[string, []T], []bool, error) {
	type R = T2[string, []T]
	row, present, err := r.base.GetT2[string, Value]()
	if err != nil || !present[0] || !present[1] {
		return R{}, nil, err
	}
	values, found, err := row.V1.MGet[T]()
	if err != nil {
		return R{}, nil, err
	}
	return R{V0: row.V0, V1: values}, found, nil
}

// CmdLPush prepares LPUSH.
type CmdLPush struct{ _AnyCmd[OneRes] }

func (CmdAPI) LPush(key string, values ...any) CmdLPush {
	return CmdLPush{newAnyCmd[OneRes]("LPUSH", concatArgs([]any{key}, values)...)}
}

// CmdRPush prepares RPUSH.
type CmdRPush struct{ _AnyCmd[OneRes] }

func (CmdAPI) RPush(key string, values ...any) CmdRPush {
	return CmdRPush{newAnyCmd[OneRes]("RPUSH", concatArgs([]any{key}, values)...)}
}

// CmdLPop prepares LPOP.
type CmdLPop struct{ _AnyCmd[MGetRes] }

func (CmdAPI) LPop(key string, count ...int64) CmdLPop {
	return CmdLPop{newAnyCmd[MGetRes]("LPOP", concatArgs([]any{key}, count)...)}
}

// CmdRPop prepares RPOP.
type CmdRPop struct{ _AnyCmd[MGetRes] }

func (CmdAPI) RPop(key string, count ...int64) CmdRPop {
	return CmdRPop{newAnyCmd[MGetRes]("RPOP", concatArgs([]any{key}, count)...)}
}

func newPopCmd(cmd string, keys []string, timeout time.Duration) _MixedCmd[ListPopRes] {
	return _MixedCmd[ListPopRes]{args: _MixedArgs{
		cmd: cmd, words: slices.Clone(keys), flags: _CmdWordsFirst,
		args: []any{timeout.Seconds()}, info: lookupCmdInfo(cmd),
	}}
}

// CmdBLPop prepares BLPOP.
type CmdBLPop struct{ _MixedCmd[ListPopRes] }

// BLPop waits for an element at the head of the first nonempty list.
// A zero timeout waits indefinitely on the server.
func (CmdAPI) BLPop(timeout time.Duration, keys ...string) CmdBLPop {
	return CmdBLPop{newPopCmd("BLPOP", keys, timeout)}
}

// CmdBRPop prepares BRPOP.
type CmdBRPop struct{ _MixedCmd[ListPopRes] }

// BRPop waits for an element at the tail of the first nonempty list.
// A zero timeout waits indefinitely on the server.
func (CmdAPI) BRPop(timeout time.Duration, keys ...string) CmdBRPop {
	return CmdBRPop{newPopCmd("BRPOP", keys, timeout)}
}

// CmdLMPop prepares LMPOP.
type CmdLMPop struct {
	side     string
	keys     []string
	count    int64
	hasCount bool
}

// LMPop prepares a pop from the first nonempty list, using LEFT or RIGHT.
func (CmdAPI) LMPop(side string, keys ...string) CmdLMPop {
	return CmdLMPop{side: side, keys: slices.Clone(keys)}
}

// Count sets the maximum number of elements to pop. The server default is one.
func (c CmdLMPop) Count(count int64) CmdLMPop {
	c.count, c.hasCount = count, true
	return c
}

func (c CmdLMPop) rawCmd() _Command {
	args := make([]any, 0, 3)
	args = append(args, c.side)
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	return _Command{cmd: "LMPOP", words: c.keys, flags: _CmdWordsFirst | _CmdKeyCount, args: args, info: _CmdInfo{route: _RouteCounted}}
}

func (c CmdLMPop) Exec(ex Executor) ListMPopRes {
	return ListMPopRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdLMPop) ExecWithCtx(ctx context.Context, ex Executor) ListMPopRes {
	return ListMPopRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

func (c CmdLMPop) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdLRange prepares LRANGE.
type CmdLRange struct{ _AnyCmd[MGetRes] }

func (CmdAPI) LRange(key string, start, stop int64) CmdLRange {
	return CmdLRange{newAnyCmd[MGetRes]("LRANGE", key, start, stop)}
}

// CmdLLen prepares LLEN.
type CmdLLen struct{ _KeyCmd[OneRes] }

func (CmdAPI) LLen(key string) CmdLLen {
	return CmdLLen{newKeyCmd[OneRes]("LLEN", key)}
}

// CmdLIndex prepares LINDEX.
type CmdLIndex struct{ _AnyCmd[OneRes] }

func (CmdAPI) LIndex(key string, index int64) CmdLIndex {
	return CmdLIndex{newAnyCmd[OneRes]("LINDEX", key, index)}
}

// CmdLInsert prepares LINSERT.
type CmdLInsert struct{ _AnyCmd[OneRes] }

// LInsert inserts value BEFORE or AFTER the first occurrence of pivot.
func (CmdAPI) LInsert(key, where string, pivot, value any) CmdLInsert {
	return CmdLInsert{newAnyCmd[OneRes]("LINSERT", key, where, pivot, value)}
}

// CmdLPos prepares LPOS.
type CmdLPos struct {
	key       string
	element   any
	rank      int64
	count     int64
	maxLen    int64
	hasRank   bool
	hasCount  bool
	hasMaxLen bool
}

// LPos prepares a search for the index of element in a list.
func (CmdAPI) LPos(key string, element any) CmdLPos {
	return CmdLPos{key: key, element: element}
}

// Rank selects the first match to return. A negative rank searches from the tail.
func (c CmdLPos) Rank(rank int64) CmdLPos {
	c.rank, c.hasRank = rank, true
	return c
}

// Count returns up to count indexes as an array. Zero returns all matches.
func (c CmdLPos) Count(count int64) CmdLPos {
	c.count, c.hasCount = count, true
	return c
}

// MaxLen limits how many list elements the server examines. Zero scans the full list.
func (c CmdLPos) MaxLen(maxLen int64) CmdLPos {
	c.maxLen, c.hasMaxLen = maxLen, true
	return c
}

func (c CmdLPos) rawCmd() _Command {
	args := make([]any, 0, 8)
	args = append(args, c.key, c.element)
	if c.hasRank {
		args = append(args, "RANK", c.rank)
	}
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	if c.hasMaxLen {
		args = append(args, "MAXLEN", c.maxLen)
	}
	return _Command{cmd: "LPOS", args: args}
}

func (c CmdLPos) Exec(ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdLPos) ExecWithCtx(ctx context.Context, ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

func (c CmdLPos) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdLSet prepares LSET.
type CmdLSet struct{ _AnyCmd[OneRes] }

func (CmdAPI) LSet(key string, index int64, value any) CmdLSet {
	return CmdLSet{newAnyCmd[OneRes]("LSET", key, index, value)}
}

// CmdLRem prepares LREM.
type CmdLRem struct{ _AnyCmd[OneRes] }

func (CmdAPI) LRem(key string, count int64, value any) CmdLRem {
	return CmdLRem{newAnyCmd[OneRes]("LREM", key, count, value)}
}

// CmdLTrim prepares LTRIM.
type CmdLTrim struct{ _AnyCmd[OneRes] }

func (CmdAPI) LTrim(key string, start, stop int64) CmdLTrim {
	return CmdLTrim{newAnyCmd[OneRes]("LTRIM", key, start, stop)}
}

// CmdLMove prepares LMOVE.
type CmdLMove struct{ _StrCmd[OneRes] }

func (CmdAPI) LMove(source, destination, from, to string) CmdLMove {
	return CmdLMove{newKeyStrCmd[OneRes]("LMOVE", source, destination, from, to)}
}

// CmdBLMove prepares BLMOVE.
type CmdBLMove struct{ _AnyCmd[OneRes] }

// BLMove waits for an element in source and moves it to destination.
// A zero timeout waits indefinitely on the server.
func (CmdAPI) BLMove(source, destination, from, to string, timeout time.Duration) CmdBLMove {
	return CmdBLMove{newAnyCmd[OneRes]("BLMOVE", source, destination, from, to, timeout.Seconds())}
}
