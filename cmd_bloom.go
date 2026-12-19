package redix

import (
	"context"
	"slices"
)

// CmdBFReserve prepares BF.RESERVE.
type CmdBFReserve struct {
	key          string
	errorRate    float64
	capacity     int64
	expansion    int64
	hasExpansion bool
	nonScaling   bool
}

// BFReserve creates a Bloom filter with a target false-positive rate and an
// initial capacity.
func (CmdAPI) BFReserve(key string, errorRate float64, capacity int64) CmdBFReserve {
	return CmdBFReserve{key: key, errorRate: errorRate, capacity: capacity}
}

func (c CmdBFReserve) Expansion(rate int64) CmdBFReserve {
	c.expansion, c.hasExpansion = rate, true
	return c
}

func (c CmdBFReserve) NonScaling() CmdBFReserve {
	c.nonScaling = true
	return c
}

func (c CmdBFReserve) rawCmd() _Command {
	args := make([]any, 2, 5)
	args[0], args[1] = c.errorRate, c.capacity
	if c.hasExpansion {
		args = append(args, "EXPANSION", c.expansion)
	}
	if c.nonScaling {
		args = append(args, "NONSCALING")
	}
	return _Command{cmd: "BF.RESERVE", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdBFReserve) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBFReserve) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdBFAdd prepares BF.ADD.
type CmdBFAdd struct{ _AnyCmd[OneRes] }

// BFAdd adds an item to a Bloom filter.
func (CmdAPI) BFAdd(key string, item any) CmdBFAdd {
	return CmdBFAdd{newAnyCmd[OneRes]("BF.ADD", key, item)}
}

// CmdBFExists prepares BF.EXISTS.
type CmdBFExists struct{ _AnyCmd[OneRes] }

// BFExists checks whether an item might be in a Bloom filter.
func (CmdAPI) BFExists(key string, item any) CmdBFExists {
	return CmdBFExists{newAnyCmd[OneRes]("BF.EXISTS", key, item)}
}

// CmdBFMAdd prepares BF.MADD.
type CmdBFMAdd struct{ _AnyCmd[MGetRes] }

// BFMAdd adds items to a Bloom filter and returns a reply per item.
func (CmdAPI) BFMAdd(key string, items ...any) CmdBFMAdd {
	return CmdBFMAdd{newAnyCmd[MGetRes]("BF.MADD", concatArgs([]any{key}, items)...)}
}

// CmdBFMExists prepares BF.MEXISTS.
type CmdBFMExists struct{ _AnyCmd[MGetRes] }

// BFMExists checks whether each item might be in a Bloom filter.
func (CmdAPI) BFMExists(key string, items ...any) CmdBFMExists {
	return CmdBFMExists{newAnyCmd[MGetRes]("BF.MEXISTS", concatArgs([]any{key}, items)...)}
}

// CmdBFInsert prepares BF.INSERT.
type CmdBFInsert struct {
	key          string
	items        []any
	capacity     int64
	errorRate    float64
	expansion    int64
	hasCapacity  bool
	hasError     bool
	hasExpansion bool
	noCreate     bool
	nonScaling   bool
}

// BFInsert creates a Bloom filter if needed and adds items.
func (CmdAPI) BFInsert(key string, items ...any) CmdBFInsert {
	return CmdBFInsert{key: key, items: slices.Clone(items)}
}

func (c CmdBFInsert) Capacity(capacity int64) CmdBFInsert {
	c.capacity, c.hasCapacity = capacity, true
	return c
}

func (c CmdBFInsert) Error(errorRate float64) CmdBFInsert {
	c.errorRate, c.hasError = errorRate, true
	return c
}

func (c CmdBFInsert) Expansion(rate int64) CmdBFInsert {
	c.expansion, c.hasExpansion = rate, true
	return c
}

func (c CmdBFInsert) NoCreate() CmdBFInsert {
	c.noCreate = true
	return c
}

func (c CmdBFInsert) NonScaling() CmdBFInsert {
	c.nonScaling = true
	return c
}

func (c CmdBFInsert) rawCmd() _Command {
	args := make([]any, 0, len(c.items)+9)
	if c.hasCapacity {
		args = append(args, "CAPACITY", c.capacity)
	}
	if c.hasError {
		args = append(args, "ERROR", c.errorRate)
	}
	if c.hasExpansion {
		args = append(args, "EXPANSION", c.expansion)
	}
	if c.noCreate {
		args = append(args, "NOCREATE")
	}
	if c.nonScaling {
		args = append(args, "NONSCALING")
	}
	args = append(args, "ITEMS")
	args = append(args, c.items...)
	return _Command{cmd: "BF.INSERT", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdBFInsert) Exec(ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdBFInsert) ExecWithCtx(ctx context.Context, ex Executor) MGetRes {
	return MGetRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdBFInfo prepares BF.INFO.
type CmdBFInfo struct{ _StrCmd[MapRes] }

// BFInfo returns metadata for a Bloom filter, or a single field when an option
// such as "CAPACITY", "SIZE", "FILTERS", "ITEMS", or "EXPANSION" is passed.
func (CmdAPI) BFInfo(key string, options ...string) CmdBFInfo {
	return CmdBFInfo{newKeyStrCmd[MapRes]("BF.INFO", key, options...)}
}

// CmdBFCard prepares BF.CARD.
type CmdBFCard struct{ _KeyCmd[OneRes] }

// BFCard returns the estimated number of items in a Bloom filter.
func (CmdAPI) BFCard(key string) CmdBFCard {
	return CmdBFCard{newKeyCmd[OneRes]("BF.CARD", key)}
}
