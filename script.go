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
)

type _ScriptAPI struct{}

// Script builds Redis scripts.
var Script _ScriptAPI

// LuaScript holds the source, hash and key count of a Redis Lua script.
// Concurrent use is safe.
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

// CmdEval prepares EVAL or EVALSHA. The argument list is copied shallowly.
// Keep mutable values such as byte slices stable while the command is in use.
type CmdEval struct{ _AnyArgs }

// Eval prepares EVAL with the script source.
func (s *LuaScript) Eval(keysAndArgs ...any) CmdEval {
	if s == nil {
		return CmdEval{}
	}
	return CmdEval{newAnyArgs("EVAL", s.args(s.src, keysAndArgs))}
}

// EvalSHA prepares EVALSHA with the script hash. Redis returns NOSCRIPT if
// the script is missing from the target server's cache.
func (s *LuaScript) EvalSHA(keysAndArgs ...any) CmdEval {
	if s == nil {
		return CmdEval{}
	}
	return CmdEval{newAnyArgs("EVALSHA", s.args(s.hash, keysAndArgs))}
}

// Exec sends the prepared command and reads its reply.
func (c CmdEval) Exec(ex Executor) BaseRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes the command with cancellation.
func (c CmdEval) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if c.cmd == "" {
		return newBaseRes(Value{}, _ErrNilScript)
	}
	return c.rawCmd().exec(ctx, ex)
}

// Send queues the prepared command without reading its reply.
func (c CmdEval) Send(conn Conn) error {
	if c.cmd == "" {
		return _ErrNilScript
	}
	return c.rawCmd().Send(conn)
}

// CmdScriptLoad prepares SCRIPT LOAD.
type CmdScriptLoad struct{ _AnyCmd[OneRes] }

// Load prepares SCRIPT LOAD, which caches the source and returns its SHA1 hash.
func (s *LuaScript) Load() CmdScriptLoad {
	return CmdScriptLoad{newAnyCmd[OneRes]("SCRIPT", "LOAD", s.src)}
}
