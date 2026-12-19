// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redix

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"slices"
)

// ScriptAPI builds Redis Lua scripts and Redis Functions.
type ScriptAPI struct{}

// Script builds Redis Lua scripts and Redis Functions.
var Script ScriptAPI

// LuaScript holds the source and SHA1 hash of a Redis Lua script.
// Concurrent use is safe.
type LuaScript struct {
	src  string
	hash string
}

var _ErrNilScript = errors.New("redix: nil script")

// Lua creates a reusable Redis Lua script from src.
// A single leading newline (common with Go raw string literals) is trimmed.
//
// Redis cjson encodes an empty table as {} rather than []. Since Redis 8.4,
// cjson.encode emits [] for tables whose metatable sets __is_cjson_array:
//
//	local arr_mt = {__is_cjson_array = true}
//
//	local function new_arr()
//	    return setmetatable({}, arr_mt)
//	end
//
//	local function is_arr(t)
//	    local mt = getmetatable(t)
//	    return mt ~= nil and mt.__is_cjson_array == true
//	end
//
//	return cjson.encode({items = new_arr()}) -- {"items":[]}
//
// To keep [] across a decode/encode round trip on Redis 8.4+, use a separate
// instance: local j = cjson.new(); j.decode_array_with_array_mt(true).
// Redis before 8.4 and Valkey (including its unstable branch) ignore the
// metatable and still emit {}. For portable code, return Lua tables directly
// and decode them with GetStruct, or omit empty arrays and treat null as empty.
func (ScriptAPI) Lua(src string) *LuaScript {
	src = trimLeadingNewline(src)
	hash := sha1.Sum([]byte(src))
	return &LuaScript{src: src, hash: hex.EncodeToString(hash[:])}
}

func trimLeadingNewline(s string) string {
	if len(s) >= 2 && s[0] == '\r' && s[1] == '\n' {
		return s[2:]
	}
	if len(s) >= 1 && s[0] == '\n' {
		return s[1:]
	}
	return s
}

type _EvalCmd struct{ _AnyArgs }

func newEvalCmd(cmd, spec string, keys []string) _EvalCmd {
	args := make([]any, 2, 2+len(keys))
	args[0] = spec
	args[1] = len(keys)
	for _, k := range keys {
		args = append(args, k)
	}
	return _EvalCmd{newAnyArgs(cmd, args)}
}

func (c _EvalCmd) appendArgs(extra []any) _EvalCmd {
	if c.cmd == "" || len(extra) == 0 {
		return c
	}
	args := make([]any, len(c.args), len(c.args)+len(extra))
	copy(args, c.args)
	args = append(args, extra...)
	c._AnyArgs = newAnyArgs(c.cmd, args)
	return c
}

// Hash returns the SHA1 hash of the script source.
func (s *LuaScript) Hash() string {
	if s == nil {
		return ""
	}
	return s.hash
}

// Source returns the Lua script source.
func (s *LuaScript) Source() string {
	if s == nil {
		return ""
	}
	return s.src
}

// CmdEval prepares EVAL or EVAL_RO.
type CmdEval struct{ _EvalCmd }

// CmdEvalSHA prepares EVALSHA or EVALSHA_RO and retains the source for optional fallback.
type CmdEvalSHA struct {
	_EvalCmd
	src string
}

// Eval prepares EVAL with the script source and keys.
// Chain Args(...) to pass ARGV values.
func (s *LuaScript) Eval(keys ...string) CmdEval {
	if s == nil {
		return CmdEval{}
	}
	return CmdEval{newEvalCmd("EVAL", s.src, keys)}
}

// EvalRO prepares read-only EVAL_RO with the script source and keys.
// Chain Args(...) to pass ARGV values.
func (s *LuaScript) EvalRO(keys ...string) CmdEval {
	if s == nil {
		return CmdEval{}
	}
	return CmdEval{newEvalCmd("EVAL_RO", s.src, keys)}
}

// EvalSHA prepares EVALSHA with the script hash and keys. Redis returns NOSCRIPT
// if the script is missing from the target server's cache. Chain Args(...) for
// ARGV values and Fallback() to retry with EVAL.
func (s *LuaScript) EvalSHA(keys ...string) CmdEvalSHA {
	if s == nil {
		return CmdEvalSHA{}
	}
	return CmdEvalSHA{newEvalCmd("EVALSHA", s.hash, keys), s.src}
}

// EvalSHARO prepares read-only EVALSHA_RO with the script hash and keys.
// Chain Args(...) for ARGV values and Fallback() to retry with EVAL_RO.
func (s *LuaScript) EvalSHARO(keys ...string) CmdEvalSHA {
	if s == nil {
		return CmdEvalSHA{}
	}
	return CmdEvalSHA{newEvalCmd("EVALSHA_RO", s.hash, keys), s.src}
}

// Args appends ARGV values to the script invocation.
// Keep mutable values such as []byte stable during execution.
func (c CmdEval) Args(args ...any) CmdEval {
	c._EvalCmd = c.appendArgs(args)
	return c
}

// Args appends ARGV values to the script invocation.
// Keep mutable values such as []byte stable during execution.
func (c CmdEvalSHA) Args(args ...any) CmdEvalSHA {
	c._EvalCmd = c.appendArgs(args)
	return c
}

// Exec sends the prepared command and reads its reply.
func (c _EvalCmd) Exec(ex Executor) BaseRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes the command with cancellation.
func (c _EvalCmd) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if c.cmd == "" {
		return newBaseRes(Value{}, _ErrNilScript)
	}
	return c.rawCmd().exec(ctx, ex)
}

// Send queues the prepared command without reading its reply.
func (c _EvalCmd) Send(conn Conn) error {
	if c.cmd == "" {
		return _ErrNilScript
	}
	return c.rawCmd().Send(conn)
}

// Fallback retries EVALSHA once with EVAL (or EVALSHA_RO with EVAL_RO) only on
// a NOSCRIPT reply. Reserve NOSCRIPT for cache misses. Returning that error
// from Lua can cause the script to run twice.
func (c CmdEvalSHA) Fallback() ScriptFallback {
	return ScriptFallback{sha: c}
}

// ScriptFallback requires the EVALSHA reply before deciding whether to send
// EVAL, so it supports direct execution only. Give each execution exclusive
// use of its connection and keep mutable arguments stable.
// Concurrent use is safe.
type ScriptFallback struct{ sha CmdEvalSHA }

// Exec runs EVALSHA with an optional EVAL retry.
func (f ScriptFallback) Exec(ex Executor) BaseRes {
	return f.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx uses one borrow and one context for both commands. A borrowed
// connection must have no pending replies or active MULTI or subscription.
func (f ScriptFallback) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if f.sha.cmd == "" {
		return newBaseRes(Value{}, _ErrNilScript)
	}
	if ex == nil {
		return newBaseRes(Value{}, _ErrNoConn)
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	if err := ctx.Err(); err != nil {
		return newBaseRes(Value{}, err)
	}
	conn, release, err := ex.connForExec(ctx)
	if err != nil {
		return newBaseRes(Value{}, err)
	}
	if release {
		defer conn.CloseQuiet()
	}

	q := f.sha.rawCmd()
	ac, _ := conn.(*_ActiveConn)
	cluster, _ := conn.(*_ClusterConn)
	slot, follow := -1, false
	if cluster != nil {
		// An ASK target can have a cold cache. Preserve the initial routing
		// decision so EVAL can follow ASK again on a fresh connection.
		slot = q.slot()
		ac, follow, err = cluster.bind(ctx, slot)
		if err != nil {
			return newBaseRes(Value{}, err)
		}
	}
	if err := ac.checkPending(); err != nil {
		return newBaseRes(Value{}, err)
	}
	if ac.state&(_ConnMultiState|_ConnSubscribeState|_ConnShardSubscribeState) != 0 {
		return newBaseRes(Value{}, errors.New("redix: script fallback requires a connection outside MULTI and Pub/Sub"))
	}
	run := func() (Value, error) {
		if cluster != nil {
			return cluster.doQueryAtSlot(ctx, slot, follow, &q)
		}
		return ac.exec(ctx, q)
	}
	reply, err := run()
	if err == nil || !isRedisErr(err, "NOSCRIPT") {
		return newConnBaseRes(conn, reply, err)
	}
	// The hash and argument slice belong to the reusable EVALSHA builder.
	args := slices.Clone(q.args)
	args[0] = f.sha.src
	fallbackCmd := "EVAL"
	if f.sha.cmd == "EVALSHA_RO" {
		fallbackCmd = "EVAL_RO"
	}
	q = rawCommand(fallbackCmd, args...)
	reply, err = run()
	return newConnBaseRes(conn, reply, err)
}

// CmdScriptLoad prepares SCRIPT LOAD.
type CmdScriptLoad struct{ _AnyCmd[OneRes] }

// Load prepares SCRIPT LOAD, which caches the source and returns its SHA1 hash.
func (s *LuaScript) Load() CmdScriptLoad {
	if s == nil {
		return CmdScriptLoad{}
	}
	return CmdScriptLoad{newAnyCmd[OneRes]("SCRIPT", "LOAD", s.src)}
}
