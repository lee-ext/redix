package redix

// CmdFTCreate prepares FT.CREATE. This API is experimental.
type CmdFTCreate struct{ _AnyCmd[OneRes] }

// FTCreate creates a search index. This API is experimental.
func (CmdAPI) FTCreate(index string, args ...any) CmdFTCreate {
	return CmdFTCreate{newAnyCmd[OneRes]("FT.CREATE", concatArgs([]any{index}, args)...)}
}

// CmdFTAlter prepares FT.ALTER. This API is experimental.
type CmdFTAlter struct{ _AnyCmd[OneRes] }

// FTAlter adds fields to an existing search index schema. This API is experimental.
func (CmdAPI) FTAlter(index string, args ...any) CmdFTAlter {
	return CmdFTAlter{newAnyCmd[OneRes]("FT.ALTER", concatArgs([]any{index}, args)...)}
}

// CmdFTDropIndex prepares FT.DROPINDEX. This API is experimental.
type CmdFTDropIndex struct{ _StrCmd[OneRes] }

// FTDropIndex drops a search index. Pass "DD" to also delete indexed documents.
// This API is experimental.
func (CmdAPI) FTDropIndex(index string, options ...string) CmdFTDropIndex {
	return CmdFTDropIndex{newKeyStrCmd[OneRes]("FT.DROPINDEX", index, options...)}
}

// FTSearch searches an index. Exec and ExecWithCtx return BaseRes so callers
// can choose how to decode the reply. This API is experimental.
func (CmdAPI) FTSearch(index, query string, args ...any) CmdRaw {
	return newRaw("FT.SEARCH", concatArgs([]any{index, query}, args)...)
}

// FTAggregate runs an aggregation pipeline on an index and returns BaseRes.
// This API is experimental.
func (CmdAPI) FTAggregate(index, query string, args ...any) CmdRaw {
	return newRaw("FT.AGGREGATE", concatArgs([]any{index, query}, args)...)
}

// FTInfo returns index metadata through the BaseRes API. This API is experimental.
func (CmdAPI) FTInfo(index string) CmdRaw {
	return newRaw("FT.INFO", index)
}

// CmdFTList prepares FT._LIST. This API is experimental.
type CmdFTList struct{ _StrCmd[MGetRes] }

// FTList returns the names of all search indexes. This API is experimental.
func (CmdAPI) FTList() CmdFTList {
	return CmdFTList{newStrCmd[MGetRes]("FT._LIST", nil)}
}

// CmdFTAliasAdd prepares FT.ALIASADD. This API is experimental.
type CmdFTAliasAdd struct{ _StrCmd[OneRes] }

// FTAliasAdd adds an alias for a search index. This API is experimental.
func (CmdAPI) FTAliasAdd(alias, index string) CmdFTAliasAdd {
	return CmdFTAliasAdd{newKeyStrCmd[OneRes]("FT.ALIASADD", alias, index)}
}

// CmdFTAliasUpdate prepares FT.ALIASUPDATE. This API is experimental.
type CmdFTAliasUpdate struct{ _StrCmd[OneRes] }

// FTAliasUpdate points an alias to a different search index. This API is experimental.
func (CmdAPI) FTAliasUpdate(alias, index string) CmdFTAliasUpdate {
	return CmdFTAliasUpdate{newKeyStrCmd[OneRes]("FT.ALIASUPDATE", alias, index)}
}

// CmdFTAliasDel prepares FT.ALIASDEL. This API is experimental.
type CmdFTAliasDel struct{ _StrCmd[OneRes] }

// FTAliasDel removes an alias from a search index. This API is experimental.
func (CmdAPI) FTAliasDel(alias string) CmdFTAliasDel {
	return CmdFTAliasDel{newKeyStrCmd[OneRes]("FT.ALIASDEL", alias)}
}
