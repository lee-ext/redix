//go:build redix_whitebox

package redix

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func TestWithHookOrderAndInfo(t *testing.T) {
	var trace []string
	var seen []HookInfo
	var seenErrs []error

	h1 := func(next HookFunc) HookFunc {
		return func(ctx context.Context, info HookInfo) error {
			trace = append(trace, "h1:before:"+info.Cmd)
			err := next(ctx, info)
			trace = append(trace, "h1:after:"+info.Cmd)
			return err
		}
	}
	h2 := func(next HookFunc) HookFunc {
		return func(ctx context.Context, info HookInfo) error {
			trace = append(trace, "h2:before:"+info.Cmd)
			seen = append(seen, info)
			err := next(ctx, info)
			seenErrs = append(seenErrs, err)
			trace = append(trace, "h2:after:"+info.Cmd)
			return err
		}
	}

	pool := newDialPool("127.0.0.1:6379",
		WithProtocol(RESP2),
		WithHook(nil, h1),
		WithHook(h2, nil),
		dialTestConn("+OK\r\n$3\r\nval\r\n*2\r\n$1\r\n1\r\n$1\r\n2\r\n-ERR boom\r\n", io.Discard),
	)
	defer pool.Close()

	check.Require.NoError(t, Cmd.Set("user:1", "val").NX().PX(500).Exec(pool).Err())
	got, ok, err := Cmd.Get("user:1").Exec(pool).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "val", got)
	check.Require.NoError(t, Cmd.MGet("a", "b").Exec(pool).Err())
	check.Require.ErrorIs(t, Cmd.Raw("FAIL", "k1").Exec(pool).Err(), Error("ERR boom"))

	check.Require.Equal(t, []string{
		"h1:before:SET", "h2:before:SET", "h2:after:SET", "h1:after:SET",
		"h1:before:GET", "h2:before:GET", "h2:after:GET", "h1:after:GET",
		"h1:before:MGET", "h2:before:MGET", "h2:after:MGET", "h1:after:MGET",
		"h1:before:FAIL", "h2:before:FAIL", "h2:after:FAIL", "h1:after:FAIL",
	}, trace)
	check.Require.Equal(t, 4, len(seen))
	check.Require.Equal(t, "127.0.0.1:6379", seen[0].Addr)
	check.Require.Equal(t, "SET", seen[0].Cmd)
	check.Require.Equal(t, "user:1", seen[0].Key)
	check.Require.Equal(t, []any{"user:1", "val", "NX", "PX", int64(500)}, seen[0].Args)
	check.Require.Equal(t, "GET", seen[1].Cmd)
	check.Require.Equal(t, "user:1", seen[1].Key)
	check.Require.Equal(t, []any{"user:1"}, seen[1].Args)
	check.Require.Equal(t, "MGET", seen[2].Cmd)
	check.Require.Equal(t, "a", seen[2].Key)
	check.Require.Equal(t, []any{"a", "b"}, seen[2].Args)
	check.Require.Equal(t, "FAIL", seen[3].Cmd)
	check.Require.Equal(t, "k1", seen[3].Key)
	check.Require.Equal(t, []any{"k1"}, seen[3].Args)
	check.Require.NoError(t, seenErrs[0])
	check.Require.NoError(t, seenErrs[1])
	check.Require.NoError(t, seenErrs[2])
	check.Require.ErrorIs(t, seenErrs[3], Error("ERR boom"))
}

func TestWithHookCtxAndShortCircuit(t *testing.T) {
	type ctxKey struct{}
	var gotVal any
	pool := newDialPool("127.0.0.1:6379",
		WithHook(func(next HookFunc) HookFunc {
			return func(ctx context.Context, info HookInfo) error {
				if info.Cmd == "BLOCK" {
					return errors.New("blocked by hook")
				}
				return next(context.WithValue(ctx, ctxKey{}, "traced"), info)
			}
		}),
	)
	pool.dialFunc = func(context.Context) (_ConnWithCtx, error) {
		return _HookCtxConn{onDo: func(ctx context.Context) {
			gotVal = ctx.Value(ctxKey{})
		}}, nil
	}
	defer pool.Close()

	check.Require.NoError(t, Cmd.Ping().Exec(pool).Err())
	check.Require.Equal(t, "traced", gotVal)

	err := Cmd.Raw("BLOCK").Exec(pool).Err()
	check.Require.ErrorContains(t, err, "blocked by hook")
}

type _HookCtxConn struct {
	_ConnWithCtx
	onDo func(context.Context)
}

func (c _HookCtxConn) doCommand(ctx context.Context, _ _Command) (Value, error) {
	c.onDo(ctx)
	return testData("PONG"), nil
}
func (_HookCtxConn) Do(string, ...any) (Value, error) { return Value{}, nil }
func (_HookCtxConn) Err() error                       { return nil }
func (_HookCtxConn) Close() error                     { return nil }

func TestWithHookPipelineAndTx(t *testing.T) {
	var cmds []string
	var addrs []string
	hook := func(next HookFunc) HookFunc {
		return func(ctx context.Context, info HookInfo) error {
			cmds = append(cmds, info.Cmd)
			addrs = append(addrs, info.Addr)
			return next(ctx, info)
		}
	}

	pipePool := newDialPool("10.0.0.1:6379",
		WithProtocol(RESP2),
		WithHook(hook),
		dialTestConn("+PONG\r\n+OK\r\n", io.Discard),
	)
	defer pipePool.Close()
	results, err := Pipe.Batch(Cmd.Ping(), Cmd.Set("k", "v")).Exec(pipePool)
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, len(results))

	txPool := newDialPool("10.0.0.2:6379",
		WithProtocol(RESP2),
		WithHook(hook),
		dialTestConn("+OK\r\n+QUEUED\r\n*1\r\n+PONG\r\n", io.Discard),
	)
	defer txPool.Close()
	txRes := Tx.Batch(Cmd.Ping()).Exec(txPool)
	check.Require.NoError(t, txRes.Err())

	check.Require.Equal(t, []string{"PIPELINE", "TX"}, cmds)
	check.Require.Equal(t, []string{"10.0.0.1:6379", "10.0.0.2:6379"}, addrs)
}

func TestWithHookKeyExtraction(t *testing.T) {
	var seen []HookInfo
	pool := newDialPool("127.0.0.1:6379",
		WithHook(func(next HookFunc) HookFunc {
			return func(ctx context.Context, info HookInfo) error {
				seen = append(seen, info)
				return next(ctx, info)
			}
		}),
	)
	pool.dialFunc = func(context.Context) (_ConnWithCtx, error) {
		return _HookCtxConn{onDo: func(context.Context) {}}, nil
	}
	defer pool.Close()

	script := Script.Lua("return 1")
	fn := Script.Func("my_fn")
	cases := []struct {
		wantCmd string
		wantKey string
		run     func()
	}{
		{"XREAD", "orders", func() { Cmd.Raw("XREAD", "COUNT", 2, "STREAMS", "orders", "0").Exec(pool) }},
		{"XREADGROUP", "orders", func() { Cmd.Raw("XREADGROUP", "GROUP", "g", "c", "COUNT", 1, "STREAMS", "orders", ">").Exec(pool) }},
		{"XGROUP", "orders", func() { Cmd.XGroupCreate("orders", "g", "0").Exec(pool) }},
		{"XINFO", "orders", func() { Cmd.XInfoStream("orders").Exec(pool) }},
		{"EVAL", "orders", func() { script.Eval("orders").Args(1).Exec(pool) }},
		{"FCALL", "orders", func() { fn.Call("orders").Args(1).Exec(pool) }},
		{"LMPOP", "orders", func() { Cmd.LMPop("LEFT", "orders", "orders2").Exec(pool) }},
		{"MSETEX", "orders", func() { Cmd.MSetEx("orders", "v1", "orders2", "v2").Exec(pool) }},
		{"BITOP", "dest", func() { Cmd.BitOp("AND", "dest", "src1", "src2").Exec(pool) }},
		{"MGET", "orders", func() { Cmd.MGet("orders", "orders2").Exec(pool) }},
		{"RENAME", "old", func() { Cmd.Rename("old", "new").Exec(pool) }},
		{"PING", "", func() { Cmd.Ping().Exec(pool) }},
	}
	for _, tc := range cases {
		tc.run()
	}
	check.Require.Equal(t, len(cases), len(seen))
	for i, tc := range cases {
		check.Require.Equal(t, tc.wantCmd, seen[i].Cmd, "case %d", i)
		check.Require.Equal(t, tc.wantKey, seen[i].Key, "case %d (%s)", i, tc.wantCmd)
	}
}
