package redix

// CmdBFReserve prepares BF.RESERVE.
type CmdBFReserve struct{ _AnyCmd[OneRes] }

// BFReserve creates a Bloom filter with a target false-positive rate and an
// initial capacity.
func (CmdAPI) BFReserve(key string, errorRate float64, capacity int64, options ...any) CmdBFReserve {
	return CmdBFReserve{newAnyCmd[OneRes]("BF.RESERVE", concatArgs([]any{key, errorRate, capacity}, options)...)}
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
type CmdBFInsert struct{ _AnyCmd[MGetRes] }

// BFInsert creates a Bloom filter if needed and adds items (e.g. "CAPACITY", 1000, "ITEMS", "a", "b").
func (CmdAPI) BFInsert(key string, args ...any) CmdBFInsert {
	return CmdBFInsert{newAnyCmd[MGetRes]("BF.INSERT", concatArgs([]any{key}, args)...)}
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
