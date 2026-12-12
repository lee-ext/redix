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

	c, err := redix.DialPool("tcp", s.Addr, redix.DialProtocol(redix.RESP2))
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
	pool, err := redix.DialPool("tcp", server.Addr, redix.DialProtocol(redix.RESP2))
	check.Require.NoError(t, err)
	defer func() { check.Require.NoError(t, pool.Close()) }()
	pool.MaxActive = 1

	first := redix.Cmd.Echo("first").Exec(pool)
	check.Require.Equal(t, 1, pool.IdleCount())
	failed := redix.Cmd.Raw("FAIL").Exec(pool)
	check.Require.ErrorContains(t, failed.Err(), "unexpected command")
	check.Require.Equal(t, 1, pool.IdleCount())
	got, present, err := first.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "first", got)

	borrows := 0
	pool.TestOnBorrow = func(redix.Conn, time.Time) error {
		borrows++
		return nil
	}
	const src = "return 42"
	script := redix.Cmd.Eval(redix.Script.Lua(src, 0)).ExecWithCtx(t.Context(), pool)
	got, _, err = script.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, src, got)
	check.Require.Equal(t, 1, borrows)
	check.Require.Equal(t, 1, pool.IdleCount())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	canceled := redix.Cmd.Raw("PING").ExecWithCtx(ctx, pool)
	check.Require.ErrorIs(t, canceled.Err(), context.Canceled)
	check.Require.Equal(t, 1, borrows)

	conn, err := pool.GetConn()
	check.Require.NoError(t, err)
	defer conn.Close()
	multi := redix.Cmd.Multi().Exec(conn)
	_, _, err = multi.Get[string]()
	check.Require.NoError(t, err)
	exhausted := redix.Cmd.Raw("PING").Exec(pool)
	check.Require.ErrorIs(t, exhausted.Err(), redix.ErrPoolExhausted)
	check.Require.Zero(t, pool.IdleCount())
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
