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

type _ScriptAPI struct{}

// Script builds Redis scripts.
var Script _ScriptAPI

// LuaScript holds the source, hash and key count of a Redis Lua script.
type LuaScript struct {
	keyCount int
	src      string
	hash     string
}

var _ErrNilScript = errors.New("redix: nil script")

// Lua creates a script. If keyCount is negative, pass the key count before the
// keys and arguments when executing or sending the script.
func (_ScriptAPI) Lua(src string, keyCount int) *LuaScript {
	hash := sha1.Sum([]byte(src))
	return &LuaScript{keyCount: keyCount, src: src, hash: hex.EncodeToString(hash[:])}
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

// CmdEval holds a Lua script and its arguments.
type CmdEval struct {
	script *LuaScript
	args   []any
}

// Eval prepares a command for direct execution, a pipeline, or a transaction.
// It makes a shallow copy of keysAndArgs. Keep mutable values such as byte
// slices stable while the command is in use.
func (s *LuaScript) Eval(keysAndArgs ...any) CmdEval {
	return CmdEval{script: s, args: slices.Clone(keysAndArgs)}
}

// Exec tries EVALSHA first and falls back to EVAL on a NOSCRIPT reply.
func (c CmdEval) Exec(ex Executor) BaseRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx keeps the same connection for EVALSHA and its EVAL fallback.
func (c CmdEval) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if ex == nil {
		return newBaseRes(Value{}, _ErrNoConn)
	}
	script := c.script
	if script == nil {
		return newBaseRes(Value{}, _ErrNilScript)
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	conn, release, err := ex.connForExec(ctx)
	if err != nil {
		return newBaseRes(Value{}, err)
	}
	if release {
		defer conn.Close()
	}
	args := script.args(script.hash, c.args)
	cluster, clustered := conn.(*_ClusterConn)
	followRedirects := clustered && cluster.unbound()
	reply, err := conn.exec(ctx, rawCommand("EVALSHA", args...))
	if err != nil && isRedisErr(err, "NOSCRIPT") {
		if log := debugLogger(ctx); log != nil {
			log.DebugContext(ctx, "redix: script fallback", "reason", "NOSCRIPT")
		}
		args[0] = script.src
		q := rawCommand("EVAL", args...)
		if followRedirects {
			// An ASK target can lack the script. The binding still points at
			// the source, so the fallback must be able to follow ASK again.
			return newBaseRes(cluster.doQueryAtSlot(ctx, q.slot(), true, &q))
		}
		return newBaseRes(conn.exec(ctx, q))
	}
	return newBaseRes(reply, err)
}

// Send queues the script source for execution without reading its reply.
func (c CmdEval) Send(conn Conn) error {
	if c.script == nil {
		return _ErrNilScript
	}
	return c.rawCmd().Send(conn)
}

func (c CmdEval) rawCmd() _Command {
	if c.script == nil {
		return _Command{}
	}
	return rawCommand("EVAL", c.script.args(c.script.src, c.args)...)
}

// SendHash queues EVALSHA without reading the reply. The script must already
// be cached on the target server.
func (s *LuaScript) SendHash(conn Conn, keysAndArgs ...any) error {
	return rawCommand("EVALSHA", s.args(s.hash, keysAndArgs)...).Send(conn)
}

// Send evaluates the script without waiting for the reply.
func (s *LuaScript) Send(conn Conn, keysAndArgs ...any) error {
	return rawCommand("EVAL", s.args(s.src, keysAndArgs)...).Send(conn)
}

// Load loads the script without evaluating it.
func (s *LuaScript) Load(ex Executor) error {
	_, err := execCmd(baseCtx(), ex, "SCRIPT", "LOAD", s.src)
	return err
}
