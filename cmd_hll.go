package redix

// CmdPFAdd prepares PFADD.
type CmdPFAdd struct{ cmdSpec[OneRes] }

func (_CmdAPI) PFAdd(key string, elements ...any) CmdPFAdd {
	return CmdPFAdd{newCmd[OneRes]("PFADD", cmdArgs([]any{key}, elements)...)}
}

// Exec reports whether Redis updated the HyperLogLog.

// CmdPFCount prepares PFCOUNT.
type CmdPFCount struct{ cmdStrings[OneRes] }

func (_CmdAPI) PFCount(keys ...string) CmdPFCount {
	return CmdPFCount{newStringsCmd[OneRes]("PFCOUNT", keys)}
}

// Exec returns the estimated cardinality of the union.

// CmdPFMerge prepares PFMERGE.
type CmdPFMerge struct{ cmdStrings[OneRes] }

func (_CmdAPI) PFMerge(destination string, sources ...string) CmdPFMerge {
	return CmdPFMerge{newKeyStringsCmd[OneRes]("PFMERGE", destination, sources...)}
}
