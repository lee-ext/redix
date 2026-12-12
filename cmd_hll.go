package redix

// CmdPFAdd prepares PFADD.
type CmdPFAdd struct{ _AnyCmd[OneRes] }

// PFAdd prepares PFADD. The result reports whether the HyperLogLog changed.
func (_CmdAPI) PFAdd(key string, elements ...any) CmdPFAdd {
	return CmdPFAdd{newAnyCmd[OneRes]("PFADD", concatArgs([]any{key}, elements)...)}
}

// CmdPFCount prepares PFCOUNT.
type CmdPFCount struct{ _StrCmd[OneRes] }

// PFCount prepares PFCOUNT. The result estimates the cardinality of the union.
func (_CmdAPI) PFCount(keys ...string) CmdPFCount {
	return CmdPFCount{newStrCmd[OneRes]("PFCOUNT", keys)}
}

// CmdPFMerge prepares PFMERGE.
type CmdPFMerge struct{ _StrCmd[OneRes] }

func (_CmdAPI) PFMerge(destination string, sources ...string) CmdPFMerge {
	return CmdPFMerge{newKeyStrCmd[OneRes]("PFMERGE", destination, sources...)}
}
