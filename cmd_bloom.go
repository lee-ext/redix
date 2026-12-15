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
