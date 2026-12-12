package redix

import (
	"context"
	"encoding/json/v2"
	"fmt"
)

// JSONGetRes holds the JSON text returned by JSON.GET. This API is experimental.
type JSONGetRes struct{ _CmdReply }

// GetJSON decodes the JSON text into T using encoding/json/v2. The presence
// flag is false for a null Redis reply. JSON null is decoded as a present value.
// The reply remains available after decoding, including on error.
func (r *JSONGetRes) GetJSON[T any]() (T, bool, error) {
	var result T
	reply, err := r.base.reply()
	if err != nil || reply.Kind() == KindNull {
		return result, false, err
	}
	payload, err := reply.toBytesView()
	if err != nil {
		return result, false, err
	}
	if err := json.Unmarshal(payload, &result); err != nil {
		return *new(T), false, fmt.Errorf("redix: decode JSON: %w", err)
	}
	return result, true, nil
}

// CmdJSONGet prepares JSON.GET. This API is experimental.
type CmdJSONGet struct{ _BulkCmd[JSONGetRes, _StrArgs] }

// JSONGet reads JSON at the given paths. This API is experimental.
func (_CmdAPI) JSONGet(key string, paths ...string) CmdJSONGet {
	return CmdJSONGet{withWriteTo(newKeyStrCmd[JSONGetRes]("JSON.GET", key, paths...))}
}

// CmdJSONSet prepares JSON.SET. This API is experimental.
type CmdJSONSet struct {
	key       string
	path      string
	data      []byte
	condition string
}

// JSONSet writes encoded JSON at path. Keep data stable during execution.
// This API is experimental.
func (_CmdAPI) JSONSet(key, path string, data []byte) CmdJSONSet {
	return CmdJSONSet{key: key, path: path, data: data}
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
	args[0], args[1], args[2] = c.key, c.path, c.data
	if c.condition != "" {
		args = append(args, c.condition)
	}
	return _Command{cmd: "JSON.SET", args: args}
}

// Exec executes JSON.SET and returns its status or a null reply.
func (c CmdJSONSet) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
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
func (_CmdAPI) JSONDel(key, path string) CmdJSONDel {
	return CmdJSONDel{newKeyStrCmd[OneRes]("JSON.DEL", key, path)}
}
