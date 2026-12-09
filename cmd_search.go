package redix

// CmdFTCreate prepares FT.CREATE. This API is experimental.
type CmdFTCreate struct{ cmdSpec[OneRes] }

// FTCreate creates a search index. This API is experimental.
func (_CmdAPI) FTCreate(index string, args ...any) CmdFTCreate {
	return CmdFTCreate{newCmd[OneRes]("FT.CREATE", cmdArgs([]any{index}, args)...)}
}

// FTSearch searches an index. Exec and ExecWithCtx return BaseRes so callers
// can choose how to decode the reply. This API is experimental.
func (_CmdAPI) FTSearch(index, query string, args ...any) CmdRaw {
	return CmdRaw{cmd: "FT.SEARCH", args: cmdArgs([]any{index, query}, args)}
}

// FTInfo returns index metadata through the BaseRes API. This API is experimental.
func (_CmdAPI) FTInfo(index string) CmdRaw {
	return CmdRaw{cmd: "FT.INFO", args: []any{index}}
}
