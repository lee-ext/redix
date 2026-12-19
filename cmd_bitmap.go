package redix

import (
	"context"
	"slices"
)

// CmdGetBit prepares GETBIT.
type CmdGetBit struct{ _AnyCmd[OneRes] }

func (CmdAPI) GetBit(key string, offset int64) CmdGetBit {
	return CmdGetBit{newAnyCmd[OneRes]("GETBIT", key, offset)}
}

// CmdSetBit prepares SETBIT.
type CmdSetBit struct{ _AnyCmd[OneRes] }

// SetBit prepares SETBIT. The result is the previous bit at the offset.
func (CmdAPI) SetBit(key string, offset, bit int64) CmdSetBit {
	return CmdSetBit{newAnyCmd[OneRes]("SETBIT", key, offset, bit)}
}

// CmdBitCount prepares BITCOUNT. Call Range to restrict counting to a byte or bit range.
type CmdBitCount struct {
	key string
}

func (CmdAPI) BitCount(key string) CmdBitCount {
	return CmdBitCount{key: key}
}

// Range restricts BITCOUNT to [start, end] (default unit is BYTE).
func (c CmdBitCount) Range(start, end int64) CmdBitCountRange {
	return CmdBitCountRange{key: c.key, start: start, end: end}
}

func (c CmdBitCount) rawCmd() _Command {
	return _Command{cmd: "BITCOUNT", key: c.key, flags: _CmdKey}
}

func (c CmdBitCount) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBitCount) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdBitCountRange prepares a ranged BITCOUNT query.
type CmdBitCountRange struct {
	key   string
	start int64
	end   int64
	unit  string
}

func (c CmdBitCountRange) Byte() CmdBitCountRange {
	c.unit = "BYTE"
	return c
}

func (c CmdBitCountRange) Bit() CmdBitCountRange {
	c.unit = "BIT"
	return c
}

func (c CmdBitCountRange) rawCmd() _Command {
	args := make([]any, 2, 3)
	args[0], args[1] = c.start, c.end
	if c.unit != "" {
		args = append(args, c.unit)
	}
	return _Command{cmd: "BITCOUNT", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdBitCountRange) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBitCountRange) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdBitPos prepares BITPOS. Call Start or Range to bound the search.
type CmdBitPos struct {
	key      string
	bit      int64
	start    int64
	hasStart bool
}

func (CmdAPI) BitPos(key string, bit int64) CmdBitPos {
	return CmdBitPos{key: key, bit: bit}
}

func (c CmdBitPos) Start(start int64) CmdBitPos {
	c.start, c.hasStart = start, true
	return c
}

// Range restricts BITPOS to [start, end] (default unit is BYTE).
func (c CmdBitPos) Range(start, end int64) CmdBitPosRange {
	return CmdBitPosRange{key: c.key, bit: c.bit, start: start, end: end}
}

func (c CmdBitPos) rawCmd() _Command {
	args := make([]any, 1, 2)
	args[0] = c.bit
	if c.hasStart {
		args = append(args, c.start)
	}
	return _Command{cmd: "BITPOS", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdBitPos) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBitPos) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdBitPosRange prepares a ranged BITPOS query.
type CmdBitPosRange struct {
	key   string
	bit   int64
	start int64
	end   int64
	unit  string
}

func (c CmdBitPosRange) Byte() CmdBitPosRange {
	c.unit = "BYTE"
	return c
}

func (c CmdBitPosRange) Bit() CmdBitPosRange {
	c.unit = "BIT"
	return c
}

func (c CmdBitPosRange) rawCmd() _Command {
	args := make([]any, 3, 4)
	args[0], args[1], args[2] = c.bit, c.start, c.end
	if c.unit != "" {
		args = append(args, c.unit)
	}
	return _Command{cmd: "BITPOS", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdBitPosRange) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBitPosRange) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdBitOp prepares BITOP.
type CmdBitOp struct{ _StrCmd[OneRes] }

func (CmdAPI) BitOp(operation, destination string, sources ...string) CmdBitOp {
	q := newStrArgs("BITOP")
	q.words = slices.Concat([]string{operation, destination}, sources)
	return CmdBitOp{_StrCmd[OneRes]{args: q}}
}

// CmdBitField prepares ordered bitfield reads and writes.
type CmdBitField struct {
	key string
	ops []any
}

func (CmdAPI) BitField(key string) CmdBitField {
	return CmdBitField{key: key}
}

// Get reads an integer. An offset such as "#1" is scaled by the encoding width.
func (c CmdBitField) Get(encoding string, offset any) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"GET", encoding, offset})
	return c
}

// Set writes an integer and returns its previous value.
func (c CmdBitField) Set(encoding string, offset any, value int64) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"SET", encoding, offset, value})
	return c
}

// IncrBy increments an integer and returns its new value.
func (c CmdBitField) IncrBy(encoding string, offset any, increment int64) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"INCRBY", encoding, offset, increment})
	return c
}

// Overflow sets the mode (WRAP, SAT, or FAIL) for subsequent writes.
func (c CmdBitField) Overflow(mode string) CmdBitField {
	c.ops = slices.Concat(c.ops, []any{"OVERFLOW", mode})
	return c
}

func (c CmdBitField) rawCmd() _Command {
	return _Command{cmd: "BITFIELD", args: concatArgs([]any{c.key}, c.ops)}
}

// Exec returns subcommand results in order. Overflow with FAIL produces a null
// item, reported by MGet with a false presence flag.
func (c CmdBitField) Exec(ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBitField) ExecWithCtx(ctx context.Context, ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdBitFieldRO prepares ordered, read-only bitfield operations.
type CmdBitFieldRO struct {
	key string
	ops []any
}

func (CmdAPI) BitFieldRO(key string) CmdBitFieldRO {
	return CmdBitFieldRO{key: key}
}

func (c CmdBitFieldRO) Get(encoding string, offset any) CmdBitFieldRO {
	c.ops = slices.Concat(c.ops, []any{"GET", encoding, offset})
	return c
}

func (c CmdBitFieldRO) rawCmd() _Command {
	return _Command{cmd: "BITFIELD_RO", args: concatArgs([]any{c.key}, c.ops)}
}

func (c CmdBitFieldRO) Exec(ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBitFieldRO) ExecWithCtx(ctx context.Context, ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}
