package redix

import (
	"context"
	"encoding/json/v2"
	"slices"
)

func jsonArg(value any, opts []json.Options) any {
	switch value.(type) {
	case []byte, string, Argument:
		if len(opts) > 0 {
			return JSON(value, opts...)
		}
		return value
	default:
		return JSON(value, opts...)
	}
}

func jsonValueArg(value any) any {
	if _, ok := value.(Argument); ok {
		return value
	}
	return JSON(value)
}

// CmdJSONGet prepares JSON.GET.
type CmdJSONGet struct{ _BulkCmd[OneRes, _StrArgs] }

// JSONGet reads JSON at the given paths.
func (CmdAPI) JSONGet(key string, paths ...string) CmdJSONGet {
	return CmdJSONGet{withWriteTo(newKeyStrCmd[OneRes]("JSON.GET", key, paths...))}
}

// CmdJSONMGet prepares JSON.MGET.
type CmdJSONMGet struct{ _MixedCmd[MGetRes] }

// JSONMGet reads JSON at path across multiple keys.
func (CmdAPI) JSONMGet(path string, keys ...string) CmdJSONMGet {
	return CmdJSONMGet{_MixedCmd[MGetRes]{args: _MixedArgs{
		cmd:   "JSON.MGET",
		words: slices.Clone(keys),
		args:  []any{path},
		flags: _CmdWordsFirst,
		info:  lookupCmdInfo("JSON.MGET"),
	}}}
}

// CmdJSONSet prepares JSON.SET.
type CmdJSONSet struct {
	key       string
	path      string
	value     any
	condition string
}

// JSONSet writes JSON at path. Pass []byte or string for pre-encoded JSON,
// a redix.JSON(...) argument, or any Go value to marshal with encoding/json/v2.
// Keep mutable byte slices stable during execution.
func (CmdAPI) JSONSet(key, path string, value any, opts ...json.Options) CmdJSONSet {
	return CmdJSONSet{key: key, path: path, value: jsonArg(value, opts)}
}

// NX writes only if the path does not exist.
func (c CmdJSONSet) NX() CmdJSONSet {
	c.condition = "NX"
	return c
}

// XX writes only if the path already exists.
func (c CmdJSONSet) XX() CmdJSONSet {
	c.condition = "XX"
	return c
}

func (c CmdJSONSet) rawCmd() _Command {
	args := make([]any, 3, 4)
	args[0], args[1], args[2] = c.key, c.path, c.value
	if c.condition != "" {
		args = append(args, c.condition)
	}
	return _Command{cmd: "JSON.SET", args: args}
}

// Exec executes JSON.SET and returns its status or a null reply.
func (c CmdJSONSet) Exec(ex Executor) OneRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes JSON.SET with cancellation.
func (c CmdJSONSet) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// Send buffers JSON.SET on conn.
func (c CmdJSONSet) Send(conn Conn) error { return c.rawCmd().Send(conn) }

// CmdJSONDel prepares JSON.DEL.
type CmdJSONDel struct{ _StrCmd[OneRes] }

// JSONDel deletes matches at path.
func (CmdAPI) JSONDel(key, path string) CmdJSONDel {
	return CmdJSONDel{newKeyStrCmd[OneRes]("JSON.DEL", key, path)}
}

// CmdJSONMerge prepares JSON.MERGE.
type CmdJSONMerge struct{ _AnyCmd[OneRes] }

// JSONMerge merges an RFC 7396 JSON patch at path. Pass []byte or string for
// pre-encoded JSON, a redix.JSON(...) argument, or any Go value to marshal
// with encoding/json/v2.
func (CmdAPI) JSONMerge(key, path string, value any, opts ...json.Options) CmdJSONMerge {
	return CmdJSONMerge{newAnyCmd[OneRes]("JSON.MERGE", key, path, jsonArg(value, opts))}
}

// CmdJSONNumIncrBy prepares JSON.NUMINCRBY.
type CmdJSONNumIncrBy struct{ _AnyCmd[OneRes] }

// JSONNumIncrBy increments numeric values at path by value.
func (CmdAPI) JSONNumIncrBy(key, path string, value any) CmdJSONNumIncrBy {
	return CmdJSONNumIncrBy{newAnyCmd[OneRes]("JSON.NUMINCRBY", key, path, value)}
}

// CmdJSONArrAppend prepares JSON.ARRAPPEND.
type CmdJSONArrAppend struct{ _AnyCmd[MGetRes] }

// JSONArrAppend appends JSON-encoded values to arrays at path. Plain Go values
// (including string) are marshaled with encoding/json/v2; pass redix.JSON(...)
// or another Argument to supply custom encoding.
func (CmdAPI) JSONArrAppend(key, path string, values ...any) CmdJSONArrAppend {
	args := make([]any, 2, 2+len(values))
	args[0], args[1] = key, path
	for _, value := range values {
		args = append(args, jsonValueArg(value))
	}
	return CmdJSONArrAppend{newAnyCmd[MGetRes]("JSON.ARRAPPEND", args...)}
}

// CmdJSONArrIndex prepares JSON.ARRINDEX.
type CmdJSONArrIndex struct{ _AnyCmd[MGetRes] }

// JSONArrIndex returns the first index of value in arrays at path, optionally
// bounded by start and stop. Plain Go values (including string) are marshaled
// with encoding/json/v2.
func (CmdAPI) JSONArrIndex(key, path string, value any, bounds ...int64) CmdJSONArrIndex {
	args := make([]any, 3, 3+len(bounds))
	args[0], args[1], args[2] = key, path, jsonValueArg(value)
	for _, bound := range bounds {
		args = append(args, bound)
	}
	return CmdJSONArrIndex{newAnyCmd[MGetRes]("JSON.ARRINDEX", args...)}
}

// CmdJSONArrTrim prepares JSON.ARRTRIM.
type CmdJSONArrTrim struct{ _AnyCmd[MGetRes] }

// JSONArrTrim trims arrays at path to the inclusive [start, stop] range.
func (CmdAPI) JSONArrTrim(key, path string, start, stop int64) CmdJSONArrTrim {
	return CmdJSONArrTrim{newAnyCmd[MGetRes]("JSON.ARRTRIM", key, path, start, stop)}
}

// CmdJSONStrAppend prepares JSON.STRAPPEND.
type CmdJSONStrAppend struct{ _AnyCmd[MGetRes] }

// JSONStrAppend appends text to JSON strings at path.
func (CmdAPI) JSONStrAppend(key, path, text string) CmdJSONStrAppend {
	return CmdJSONStrAppend{newAnyCmd[MGetRes]("JSON.STRAPPEND", key, path, JSON(text))}
}

// CmdJSONToggle prepares JSON.TOGGLE.
type CmdJSONToggle struct{ _StrCmd[MGetRes] }

// JSONToggle negates boolean values at path.
func (CmdAPI) JSONToggle(key, path string) CmdJSONToggle {
	return CmdJSONToggle{newKeyStrCmd[MGetRes]("JSON.TOGGLE", key, path)}
}

// CmdJSONObjLen prepares JSON.OBJLEN.
type CmdJSONObjLen struct{ _StrCmd[MGetRes] }

// JSONObjLen returns the number of keys in JSON objects at path.
func (CmdAPI) JSONObjLen(key string, path ...string) CmdJSONObjLen {
	return CmdJSONObjLen{newKeyStrCmd[MGetRes]("JSON.OBJLEN", key, path...)}
}
