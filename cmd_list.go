package redix

import (
	"context"
	"slices"
	"time"
)

// Lists.

// ListPopRes decodes a list key and the element popped by BLPOP or BRPOP.
type ListPopRes cmdReply

func (r *ListPopRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// GetT2 returns the key, the element, and their presence flags.
// A server timeout leaves both flags false.
func (r *ListPopRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

// ListMPopRes decodes the list key and the elements popped by LMPOP.
type ListMPopRes cmdReply

func (r *ListMPopRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// GetT2 returns the key and the nested reply. Use Value for the elements.
func (r *ListMPopRes) GetT2[R0, R1 RedisType]() (T2[R0, R1], [2]bool, error) {
	return r.base.GetT2[R0, R1]()
}

// MGet returns the key and a new slice of decoded elements, with one presence
// flag per element. When all lists are empty, it returns a zero tuple and nil flags.
func (r *ListMPopRes) MGet[T RedisType]() (T2[string, []T], []bool, error) {
	type R = T2[string, []T]
	row, present, err := r.base.GetT2[string, Value]()
	if err != nil || !present[0] || !present[1] {
		return R{}, nil, err
	}
	values, found, err := (replyData{data: row.V1}).mget[T]()
	if err != nil {
		return R{}, nil, err
	}
	return R{V0: row.V0, V1: values}, found, nil
}

// CmdLPush prepares LPUSH.
type CmdLPush struct{ cmdSpec[OneRes] }

func (_CmdAPI) LPush(key string, values ...any) CmdLPush {
	return CmdLPush{newCmd[OneRes]("LPUSH", cmdArgs([]any{key}, values)...)}
}

// CmdRPush prepares RPUSH.
type CmdRPush struct{ cmdSpec[OneRes] }

func (_CmdAPI) RPush(key string, values ...any) CmdRPush {
	return CmdRPush{newCmd[OneRes]("RPUSH", cmdArgs([]any{key}, values)...)}
}

// CmdLPop prepares LPOP.
type CmdLPop struct{ cmdSpec[MGetRes] }

func (_CmdAPI) LPop(key string, count ...int64) CmdLPop {
	return CmdLPop{newCmd[MGetRes]("LPOP", cmdArgs([]any{key}, count)...)}
}

// CmdRPop prepares RPOP.
type CmdRPop struct{ cmdSpec[MGetRes] }

func (_CmdAPI) RPop(key string, count ...int64) CmdRPop {
	return CmdRPop{newCmd[MGetRes]("RPOP", cmdArgs([]any{key}, count)...)}
}

// CmdBLPop prepares BLPOP.
type CmdBLPop struct{ cmdSpec[ListPopRes] }

// BLPop waits for an element at the head of the first nonempty list.
// A zero timeout waits indefinitely on the server.
func (_CmdAPI) BLPop(timeout time.Duration, keys ...string) CmdBLPop {
	args := append(cmdArgs(nil, keys), timeout.Seconds())
	return CmdBLPop{newCmd[ListPopRes]("BLPOP", args...)}
}

// CmdBRPop prepares BRPOP.
type CmdBRPop struct{ cmdSpec[ListPopRes] }

// BRPop waits for an element at the tail of the first nonempty list.
// A zero timeout waits indefinitely on the server.
func (_CmdAPI) BRPop(timeout time.Duration, keys ...string) CmdBRPop {
	args := append(cmdArgs(nil, keys), timeout.Seconds())
	return CmdBRPop{newCmd[ListPopRes]("BRPOP", args...)}
}

// CmdLMPop prepares LMPOP.
type CmdLMPop struct {
	side     string
	keys     []string
	count    int64
	hasCount bool
}

// LMPop prepares a pop from the first nonempty list, using LEFT or RIGHT.
func (_CmdAPI) LMPop(side string, keys ...string) CmdLMPop {
	return CmdLMPop{side: side, keys: slices.Clone(keys)}
}

// Count sets the maximum number of elements to pop. The server default is one.
func (c CmdLMPop) Count(count int64) CmdLMPop {
	c.count, c.hasCount = count, true
	return c
}

func (c CmdLMPop) rawCmd() CmdRaw {
	args := make([]any, 0, len(c.keys)+4)
	args = append(args, len(c.keys))
	for _, key := range c.keys {
		args = append(args, key)
	}
	args = append(args, c.side)
	if c.hasCount {
		args = append(args, "COUNT", c.count)
	}
	return CmdRaw{cmd: "LMPOP", args: args}
}

func (c CmdLMPop) Exec(conn Conn) ListMPopRes {
	return (cmdSpec[ListMPopRes]{raw: c.rawCmd()}).Exec(conn)
}

func (c CmdLMPop) ExecWithCtx(ctx context.Context, conn Conn) ListMPopRes {
	return (cmdSpec[ListMPopRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
}

func (c CmdLMPop) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdLRange prepares LRANGE.
type CmdLRange struct{ cmdSpec[MGetRes] }

func (_CmdAPI) LRange(key string, start, stop int64) CmdLRange {
	return CmdLRange{newCmd[MGetRes]("LRANGE", key, start, stop)}
}

// CmdLLen prepares LLEN.
type CmdLLen struct{ cmdSpec[OneRes] }

func (_CmdAPI) LLen(key string) CmdLLen {
	return CmdLLen{newCmd[OneRes]("LLEN", key)}
}

// CmdLIndex prepares LINDEX.
type CmdLIndex struct{ cmdSpec[OneRes] }

func (_CmdAPI) LIndex(key string, index int64) CmdLIndex {
	return CmdLIndex{newCmd[OneRes]("LINDEX", key, index)}
}

// CmdLInsert prepares LINSERT.
type CmdLInsert struct{ cmdSpec[OneRes] }

// LInsert inserts value BEFORE or AFTER the first occurrence of pivot.
func (_CmdAPI) LInsert(key, where string, pivot, value any) CmdLInsert {
	return CmdLInsert{newCmd[OneRes]("LINSERT", key, where, pivot, value)}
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
func (_CmdAPI) LPos(key string, element any) CmdLPos {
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

func (c CmdLPos) rawCmd() CmdRaw {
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
	return CmdRaw{cmd: "LPOS", args: args}
}

func (c CmdLPos) Exec(conn Conn) MGetRes {
	return (cmdSpec[MGetRes]{raw: c.rawCmd()}).Exec(conn)
}

func (c CmdLPos) ExecWithCtx(ctx context.Context, conn Conn) MGetRes {
	return (cmdSpec[MGetRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
}

func (c CmdLPos) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdLSet prepares LSET.
type CmdLSet struct{ cmdSpec[OneRes] }

func (_CmdAPI) LSet(key string, index int64, value any) CmdLSet {
	return CmdLSet{newCmd[OneRes]("LSET", key, index, value)}
}

// CmdLRem prepares LREM.
type CmdLRem struct{ cmdSpec[OneRes] }

func (_CmdAPI) LRem(key string, count int64, value any) CmdLRem {
	return CmdLRem{newCmd[OneRes]("LREM", key, count, value)}
}

// CmdLTrim prepares LTRIM.
type CmdLTrim struct{ cmdSpec[OneRes] }

func (_CmdAPI) LTrim(key string, start, stop int64) CmdLTrim {
	return CmdLTrim{newCmd[OneRes]("LTRIM", key, start, stop)}
}

// CmdLMove prepares LMOVE.
type CmdLMove struct{ cmdSpec[OneRes] }

func (_CmdAPI) LMove(source, destination, from, to string) CmdLMove {
	return CmdLMove{newCmd[OneRes]("LMOVE", source, destination, from, to)}
}

// CmdBLMove prepares BLMOVE.
type CmdBLMove struct{ cmdSpec[OneRes] }

// BLMove waits for an element in source and moves it to destination.
// A zero timeout waits indefinitely on the server.
func (_CmdAPI) BLMove(source, destination, from, to string, timeout time.Duration) CmdBLMove {
	return CmdBLMove{newCmd[OneRes]("BLMOVE", source, destination, from, to, timeout.Seconds())}
}
