package redix

import (
	"context"
	"slices"
)

// CmdGetBit prepares GETBIT.
type CmdGetBit struct{ _AnyCmd[OneRes] }

func (_CmdAPI) GetBit(key string, offset int64) CmdGetBit {
	return CmdGetBit{newAnyCmd[OneRes]("GETBIT", key, offset)}
}

// CmdSetBit prepares SETBIT.
type CmdSetBit struct{ _AnyCmd[OneRes] }

// SetBit prepares SETBIT. The result is the previous bit at the offset.
func (_CmdAPI) SetBit(key string, offset, bit int64) CmdSetBit {
	return CmdSetBit{newAnyCmd[OneRes]("SETBIT", key, offset, bit)}
}

// CmdBitCount prepares BITCOUNT.
type CmdBitCount struct{ _AnyCmd[OneRes] }

// BitCount accepts an optional start, end, and unit (BYTE or BIT).
func (_CmdAPI) BitCount(key string, options ...any) CmdBitCount {
	return CmdBitCount{newAnyCmd[OneRes]("BITCOUNT", concatArgs([]any{key}, options)...)}
}

// CmdBitPos prepares BITPOS.
type CmdBitPos struct{ _AnyCmd[OneRes] }

// BitPos accepts an optional start, end, and unit (BYTE or BIT).
func (_CmdAPI) BitPos(key string, bit int64, options ...any) CmdBitPos {
	return CmdBitPos{newAnyCmd[OneRes]("BITPOS", concatArgs([]any{key, bit}, options)...)}
}

// CmdBitOp prepares BITOP.
type CmdBitOp struct{ _StrCmd[OneRes] }

func (_CmdAPI) BitOp(operation, destination string, sources ...string) CmdBitOp {
	q := newStrArgs("BITOP")
	q.words = slices.Concat([]string{operation, destination}, sources)
	return CmdBitOp{_StrCmd[OneRes]{args: q}}
}

// CmdBitField prepares ordered bitfield reads and writes.
type CmdBitField struct {
	key string
	ops []any
}

func (_CmdAPI) BitField(key string) CmdBitField {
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

func (c CmdBitField) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// CmdBitFieldRO prepares ordered, read-only bitfield operations.
type CmdBitFieldRO struct {
	key string
	ops []any
}

func (_CmdAPI) BitFieldRO(key string) CmdBitFieldRO {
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

func (c CmdBitFieldRO) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}
