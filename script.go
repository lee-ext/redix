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
	"strings"
)

type _ScriptAPI struct{}

// Script builds Redis scripts.
var Script _ScriptAPI

// LuaScript holds the source, hash and key count of a Redis Lua script.
type LuaScript struct {
	keyCount int
	src      string
	hash     string
}

var errNilScript = errors.New("redix: nil script")

// Lua creates a script. If keyCount is negative, pass the key count before the
// keys and arguments when executing or sending the script.
func (_ScriptAPI) Lua(src string, keyCount int) *LuaScript {
	hash := sha1.Sum([]byte(src))
	return &LuaScript{keyCount: keyCount, src: src, hash: hex.EncodeToString(hash[:])}
}

// NewScript creates a Lua script using Script.Lua.
func NewScript(keyCount int, src string) *LuaScript {
	return Script.Lua(src, keyCount)
}

func (s *LuaScript) args(spec string, keysAndArgs []any) []any {
	args := make([]any, 1, len(keysAndArgs)+2)
	args[0] = spec
	if s.keyCount >= 0 {
		args = append(args, s.keyCount)
	}
	return append(args, keysAndArgs...)
}

// Hash returns the script hash.
func (s *LuaScript) Hash() string {
	return s.hash
}

// CmdScript holds a Lua script and its arguments.
type CmdScript struct {
	script *LuaScript
	args   []any
}

// Eval prepares a Lua script for execution.
func (_CmdAPI) Eval(script *LuaScript, keysAndArgs ...any) CmdScript {
	return CmdScript{script: script, args: slices.Clone(keysAndArgs)}
}

// Exec tries EVALSHA first and falls back to EVAL on a NOSCRIPT reply.
func (c CmdScript) Exec(conn Conn) BaseRes {
	return c.ExecWithCtx(baseCtx(), conn)
}

// ExecWithCtx executes the script with cancellation.
func (c CmdScript) ExecWithCtx(ctx context.Context, conn Conn) BaseRes {
	if conn.conn == nil {
		return newBaseRes(Value{}, errNoConn)
	}
	script := c.script
	if script == nil {
		return newBaseRes(Value{}, errNilScript)
	}
	reply, err := doConn(conn.conn, ctx, "EVALSHA", script.args(script.hash, c.args)...)
	if err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT ") {
		return newBaseRes(doConn(conn.conn, ctx, "EVAL", script.args(script.src, c.args)...))
	}
	return newBaseRes(reply, err)
}

// Send queues the script source for execution without reading its reply.
func (c CmdScript) Send(conn Conn) error {
	if c.script == nil {
		return errNilScript
	}
	return c.rawCmd().Send(conn)
}

func (c CmdScript) rawCmd() CmdRaw {
	if c.script == nil {
		return CmdRaw{}
	}
	return CmdRaw{cmd: "EVAL", args: c.script.args(c.script.src, c.args)}
}

// SendHash evaluates the script without waiting for the reply. The script is
// evaluated with the EVALSHA command. The application must ensure that the
// script is loaded by a previous call to Send, Cmd.Eval, or Load.
func (s *LuaScript) SendHash(q Conn, keysAndArgs ...any) error {
	return q.Send("EVALSHA", s.args(s.hash, keysAndArgs)...)
}

// Send evaluates the script without waiting for the reply.
func (s *LuaScript) Send(q Conn, keysAndArgs ...any) error {
	return q.Send("EVAL", s.args(s.src, keysAndArgs)...)
}

// Load loads the script without evaluating it.
func (s *LuaScript) Load(q Conn) error {
	_, err := q.exec(baseCtx(), "SCRIPT", "LOAD", s.src)
	return err
}
