package redix

import (
	"context"
	"encoding/json/v2"
)

// JSONGetRes holds the JSON text returned by JSON.GET. This API is experimental.
type JSONGetRes struct{ _CmdReply }

// CmdJSONGet prepares JSON.GET. This API is experimental.
type CmdJSONGet struct{ _BulkCmd[JSONGetRes, _StrArgs] }

// JSONGet reads JSON at the given paths. This API is experimental.
func (CmdAPI) JSONGet(key string, paths ...string) CmdJSONGet {
	return CmdJSONGet{withWriteTo(newKeyStrCmd[JSONGetRes]("JSON.GET", key, paths...))}
}

// CmdJSONSet prepares JSON.SET. This API is experimental.
type CmdJSONSet struct {
	key       string
	path      string
	value     any
	condition string
}

// JSONSet writes JSON at path. Pass []byte or string for pre-encoded JSON,
// a redix.JSON(...) argument, or any Go value to marshal with encoding/json/v2.
// Keep mutable byte slices stable during execution. This API is experimental.
func (CmdAPI) JSONSet(key, path string, value any, opts ...json.Options) CmdJSONSet {
	switch value.(type) {
	case []byte, string, Argument:
		if len(opts) > 0 {
			value = JSON(value, opts...)
		}
	default:
		value = JSON(value, opts...)
	}
	return CmdJSONSet{key: key, path: path, value: value}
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

// CmdJSONDel prepares JSON.DEL. This API is experimental.
type CmdJSONDel struct{ _StrCmd[OneRes] }

// JSONDel deletes matches at path. This API is experimental.
func (CmdAPI) JSONDel(key, path string) CmdJSONDel {
	return CmdJSONDel{newKeyStrCmd[OneRes]("JSON.DEL", key, path)}
}
