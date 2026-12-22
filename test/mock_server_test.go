package test

import (
	"context"
	"testing"
	"time"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
	"github.com/lee-ext/redix/test/fixture"
)

func TestMockServer(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return cmd
	})
	defer s.Close()

	c, err := redix.DialPool(s.Addr, redix.WithProtocol(redix.RESP2))
	check.Require.NoError(t, err, "DialPool")

	defer func() { check.Require.NoError(t, c.Close()) }()
	echoRes := redix.Cmd.Raw("ECHO", "a").Exec(c)
	v, present, err := echoRes.Get[string]()
	check.Require.True(t, present)
	check.Require.NoError(t, err, "ECHO")
	check.Assert.Equal(t, "ECHO", v, "Should return the command name")
}

func TestPoolExecutor(t *testing.T) {
	server := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "ECHO":
			return args[0]
		case "EVALSHA":
			return fixture.Error("NOSCRIPT unknown script")
		case "EVAL":
			return args[0]
		case "MULTI", "DISCARD":
			return "OK"
		}
		return fixture.Error("ERR unexpected command")
	})
	defer server.Close()
	borrows := 0
	pool, err := redix.DialPool(
		server.Addr,
		redix.WithProtocol(redix.RESP2),
		redix.WithMaxActive(1),
		redix.WithWait(false),
		redix.WithTestOnBorrow(func(context.Context, redix.Conn, time.Time) error {
			borrows++
			return nil
		}),
	)
	check.Require.NoError(t, err)
	defer func() { check.Require.NoError(t, pool.Close()) }()

	first := redix.Cmd.Raw("ECHO", "first").Exec(pool)
	check.Require.Equal(t, 1, pool.IdleCount())
	failed := redix.Cmd.Raw("FAIL").Exec(pool)
	check.Require.ErrorContains(t, failed.Err(), "unexpected command")
	check.Require.Equal(t, 1, pool.IdleCount())
	got, present, err := first.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "first", got)

	borrows = 0
	const src = "return 42"
	script := redix.Script.Lua(src)
	missing := script.EvalSHA().ExecWithCtx(t.Context(), pool)
	check.Require.ErrorContains(t, missing.Err(), "NOSCRIPT")
	check.Require.Equal(t, 1, borrows)
	result := script.Eval().ExecWithCtx(t.Context(), pool)
	got, _, err = result.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, src, got)
	check.Require.Equal(t, 2, borrows)
	check.Require.Equal(t, 1, pool.IdleCount())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	canceled := redix.Cmd.Raw("PING").ExecWithCtx(ctx, pool)
	check.Require.ErrorIs(t, canceled.Err(), context.Canceled)
	check.Require.Equal(t, 2, borrows)

	conn, err := pool.GetConn()
	check.Require.NoError(t, err)
	defer conn.CloseQuiet()
	multi := redix.Tx.Multi().Exec(conn)
	_, _, err = multi.Get[string]()
	check.Require.NoError(t, err)
	exhausted := redix.Cmd.Raw("PING").Exec(pool)
	check.Require.ErrorIs(t, exhausted.Err(), redix.ErrPoolExhausted)
	check.Require.Zero(t, pool.IdleCount())
}

func TestScriptFallback(t *testing.T) {
	const src = "return redis.call('INCRBY', KEYS[1], ARGV[1])"
	script := redix.Script.Lua(src)
	call := script.EvalSHA("counter").Args(2).Fallback()
	_, batchable := any(call).(redix.PipeCmd)
	_, sendable := any(call).(interface{ Send(redix.Conn) error })
	check.Require.False(t, batchable)
	check.Require.False(t, sendable)

	type step struct {
		request []string
		reply   any
	}
	steps := make(chan step, 2)
	server := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		select {
		case want := <-steps:
			check.Assert.Equal(t, want.request, append([]string{cmd}, args...))
			return want.reply
		default:
			t.Errorf("unexpected command %s %q", cmd, args)
			return fixture.Error("ERR unexpected command")
		}
	})
	defer server.Close()
	borrows := 0
	pool, err := redix.DialPool(
		server.Addr,
		redix.WithProtocol(redix.RESP2),
		redix.WithMaxActive(1),
		redix.WithWait(false),
		redix.WithTestOnBorrow(func(context.Context, redix.Conn, time.Time) error {
			borrows++
			return nil
		}),
	)
	check.Require.NoError(t, err)
	defer func() { check.Require.NoError(t, pool.Close()) }()

	sha := []string{"EVALSHA", script.Hash(), "1", "counter", "2"}
	eval := []string{"EVAL", src, "1", "counter", "2"}
	const missing = fixture.Error("NOSCRIPT unknown script")
	steps <- step{sha, missing}
	steps <- step{eval, int64(2)}
	result := call.ExecWithCtx(t.Context(), pool)
	n, _, err := result.Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(2), n)
	check.Require.Equal(t, 1, borrows)

	steps <- step{sha, int64(4)}
	result = call.Exec(pool)
	n, _, err = result.Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(4), n)
	check.Require.Equal(t, 2, borrows)

	for _, msg := range []string{"ERR script failed", "NOSCRIPTxxx unknown script"} {
		steps <- step{sha, fixture.Error(msg)}
		check.Require.ErrorIs(t, call.Exec(pool).Err(), redix.Error(msg))
	}
	steps <- step{sha, missing}
	steps <- step{eval, fixture.Error("NOSCRIPT script failed")}
	check.Require.ErrorIs(t, call.Exec(pool).Err(), redix.Error("NOSCRIPT script failed"))
}

func TestExecutorRequiresConn(t *testing.T) {
	for _, ex := range []redix.Executor{&redix.Pool{}, &redix.Cluster{}} {
		for _, cmd := range []redix.CmdRaw{
			redix.Cmd.Raw("multi"), redix.Cmd.Raw("WATCH", "k"),
			redix.Cmd.Raw("SELECT", 1), redix.Cmd.Raw("CLIENT", []byte("reply"), "off"),
		} {
			res := cmd.Exec(ex)
			check.Require.ErrorContains(t, res.Err(), "requires a borrowed connection")
		}
		sub := redix.Cmd.Raw("SUBSCRIBE", "events").Exec(ex)
		check.Require.ErrorContains(t, sub.Err(), "use PubSub")
	}
}

func TestTypedResults(t *testing.T) {
	server := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "GET":
			return "42"
		case "SET":
			return nil
		case "HGETALL":
			return []any{"a", "1", "b", "2"}
		default:
			return fixture.Error("ERR command failed")
		}
	})
	defer server.Close()
	pool, err := redix.DialPool(server.Addr, redix.WithProtocol(redix.RESP2))
	check.Require.NoError(t, err)
	defer func() { check.Require.NoError(t, pool.Close()) }()

	check.Require.NoError(t, redix.Cmd.Set("k", "v").NX().Exec(pool).Err())
	check.Require.ErrorIs(t, redix.Cmd.Del("k").Exec(pool).Err(), redix.Error("ERR command failed"))
	res := redix.Cmd.Get("k").Exec(pool)
	check.Require.NoError(t, res.Err())
	number, _, err := res.Get[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(42), number)
	text, _, err := res.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "42", text)
	_, _, err = res.Take[[]byte]()
	check.Require.NoError(t, err)
	_, _, err = res.Get[string]()
	check.Require.ErrorIs(t, err, redix.ErrResultRead)
	check.Require.NoError(t, res.Err())

	hash := redix.Cmd.HGetAll("h").Exec(pool)
	check.Require.NoError(t, hash.Err())
	fields, err := hash.GetMap[string, int64]()
	check.Require.NoError(t, err)
	fields["a"] = 9
	rows, _, err := hash.MGetT2[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, int64(1), rows[0].V1)
}
