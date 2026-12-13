//go:build redix_whitebox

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
	"crypto/rand"
	"fmt"
	"io"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func ExampleScript() {
	script := Script.Lua(`return redis.call('get', KEYS[1])`, 1)
	pool, err := DialPool("tcp", "127.0.0.1:6379")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer pool.Close()

	evalRes := script.Eval("foo").Exec(pool)
	value, present, err := evalRes.Get[string]()
	if err != nil {
		fmt.Println(err)
		return
	}
	if present {
		fmt.Println(value)
	}
}

func TestScript(t *testing.T) {
	raw, err := DialDefaultServer()
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	defer conn.Close()

	script := Script.Lua("--"+rand.Text()+"\nreturn {KEYS[1], KEYS[2], ARGV[1], ARGV[2]}", 2)
	args := []any{"key1", "key2", "arg1", "arg2"}
	want := []string{"key1", "key2", "arg1", "arg2"}

	call := script.Eval(args...)
	evalRes := call.Exec(conn)
	values, present, err := evalRes.MGet[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, want, values)
	check.Require.Equal(t, []bool{true, true, true, true}, present)

	load := script.Load().Exec(conn)
	hash, ok, err := load.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, script.Hash(), hash)
	check.Require.NoError(t, script.EvalSHA(args...).Send(conn))
	check.Require.NoError(t, call.Send(conn))
	check.Require.NoError(t, conn.Flush())
	for range 2 {
		values, present, err = conn.Receive().MGet[string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, want, values)
		check.Require.Equal(t, []bool{true, true, true, true}, present)
	}
}

func TestEval(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	raw, err := DialDefaultServerWithCtx(ctx)
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	defer conn.Close()

	script := Script.Lua("--"+rand.Text()+"\nreturn {KEYS[1], tonumber(ARGV[1])}", -1)
	key := "lua:test"
	scriptRes := Cmd.Raw("SCRIPT", "EXISTS", script.Hash()).Exec(conn)
	hasScript, present, err := scriptRes.MGet[bool]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []bool{false}, hasScript)
	check.Require.Equal(t, []bool{true}, present)

	byHash := script.EvalSHA(1, key, "43")
	missing := byHash.ExecWithCtx(ctx, conn)
	check.Require.True(t, isRedisErr(missing.Err(), "NOSCRIPT"), "%v", missing.Err())

	evalRes := script.Eval(1, key, "42").Exec(conn)
	tuple, fields, err := evalRes.GetT2[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [2]bool{true, true}, fields)
	check.Require.Equal(t, T2[string, int64]{V0: key, V1: 42}, tuple)

	scriptRes2 := Cmd.Raw("SCRIPT", "EXISTS", script.Hash()).Exec(conn)
	hasScript, _, err = scriptRes2.MGet[bool]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []bool{true}, hasScript)

	evalRes2 := byHash.Exec(conn)
	tuple, fields, err = evalRes2.GetT2[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [2]bool{true, true}, fields)
	check.Require.Equal(t, T2[string, int64]{V0: key, V1: 43}, tuple)

	cancel()
	check.Require.ErrorIs(t, byHash.Fallback().ExecWithCtx(ctx, conn).Err(), context.Canceled)
	evalRes3 := script.Eval(1, key, "44").ExecWithCtx(ctx, conn)
	_, _, err = evalRes3.GetT2[string, int64]()
	check.Require.ErrorIs(t, err, context.Canceled)
	check.Require.NoError(t, conn.Err())
}

func TestScriptFallbackErrors(t *testing.T) {
	var script *LuaScript
	check.Require.ErrorIs(t, script.EvalSHA().Fallback().Exec(&Pool{}).Err(), _ErrNilScript)
	call := Script.Lua("return 1", 0).EvalSHA().Fallback()
	check.Require.ErrorIs(t, call.Exec(nil).Err(), _ErrNoConn)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	raw := &_AskTestConn{do: func(cmd string) (Value, error) {
		check.Require.Equal(t, "EVALSHA", cmd)
		return Value{}, io.EOF
	}}
	conn := pooledTestConn(raw)
	defer conn.Close()
	check.Require.ErrorIs(t, call.Exec(conn).Err(), io.EOF)

	// A cancellation between the two commands must prevent the EVAL write.
	raw.do = func(cmd string) (Value, error) {
		check.Require.Equal(t, "EVALSHA", cmd)
		cancel()
		return Value{}, Error("NOSCRIPT")
	}
	check.Require.ErrorIs(t, call.ExecWithCtx(ctx, conn).Err(), context.Canceled)
}
