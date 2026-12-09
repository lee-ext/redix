package redix

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
)

// JSONGetRes holds the JSON text returned by JSON.GET. This API is experimental.
type JSONGetRes cmdReply

// Get decodes the reply as a Redis value. Use []byte or string for JSON text.
func (r *JSONGetRes) Get[T RedisType]() (T, bool, error) { return r.base.Get[T]() }

// GetJSON decodes the JSON text into T using encoding/json/v2. The presence
// flag is false for a null Redis reply. JSON null is decoded as a present value.
// A decode attempt consumes the reply.
func (r *JSONGetRes) GetJSON[T any]() (T, bool, error) {
	var zero T
	value, present, err := r.base.Get[Value]()
	if err != nil || !present {
		return zero, false, err
	}
	payload, err := value.toBytesView()
	if err != nil {
		return zero, false, err
	}
	var result T
	if err := jsonv2.Unmarshal(payload, &result); err != nil {
		return zero, false, fmt.Errorf("redix: decode JSON: %w", err)
	}
	return result, true, nil
}

// CmdJSONGet prepares JSON.GET. This API is experimental.
type CmdJSONGet struct{ cmdSpec[JSONGetRes] }

// JSONGet reads JSON at the given paths. This API is experimental.
func (_CmdAPI) JSONGet(key string, paths ...string) CmdJSONGet {
	return CmdJSONGet{newCmd[JSONGetRes]("JSON.GET", cmdArgs([]any{key}, paths)...)}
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

func (c CmdJSONSet) rawCmd() CmdRaw {
	args := make([]any, 3, 4)
	args[0], args[1], args[2] = c.key, c.path, c.data
	if c.condition != "" {
		args = append(args, c.condition)
	}
	return CmdRaw{cmd: "JSON.SET", args: args}
}

// Exec executes JSON.SET and returns its status or a null reply.
func (c CmdJSONSet) Exec(conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: c.rawCmd()}).Exec(conn)
}

// ExecWithCtx executes JSON.SET with cancellation.
func (c CmdJSONSet) ExecWithCtx(ctx context.Context, conn Conn) OneRes {
	return (cmdSpec[OneRes]{raw: c.rawCmd()}).ExecWithCtx(ctx, conn)
}

// Send buffers JSON.SET on conn.
func (c CmdJSONSet) Send(conn Conn) error { return c.rawCmd().Send(conn) }

// CmdJSONDel prepares JSON.DEL. This API is experimental.
type CmdJSONDel struct{ cmdSpec[OneRes] }

// JSONDel deletes matches at path. This API is experimental.
func (_CmdAPI) JSONDel(key, path string) CmdJSONDel {
	return CmdJSONDel{newCmd[OneRes]("JSON.DEL", key, path)}
}
