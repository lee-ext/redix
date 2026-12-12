//go:build redix_whitebox

package redix

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
)

type _CleanupTestConn struct {
	_ConnWithCtx
	do       func(cmd string) (any, error)
	closeErr error
}

func (c _CleanupTestConn) doCommand(_ context.Context, q _Command) (Value, error) {
	return c.Do(q.cmd, q.args...)
}

func (c _CleanupTestConn) Do(cmd string, _ ...any) (Value, error) {
	reply, err := c.do(cmd)
	return testData(reply), err
}
func (c _CleanupTestConn) Close() error { return c.closeErr }
func (_CleanupTestConn) Err() error     { return nil }

// Cluster refreshes can write to the logger from another goroutine.
type _LogBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *_LogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *_LogBuffer) take() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	logs := b.buf.String()
	b.buf.Reset()
	return logs
}

func captureLogs(t testing.TB, level slog.Leveler) *_LogBuffer {
	t.Helper()
	previous := _LogOverride.Load()
	t.Cleanup(func() { _LogOverride.Store(previous) })
	var out _LogBuffer
	SetLogger(slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: level})))
	return &out
}

func TestDefaultLogger(t *testing.T) {
	previous := _LogOverride.Swap(nil)
	t.Cleanup(func() { _LogOverride.Store(previous) })
	check.Require.True(t, currentLogger() == slog.Default())

	SetLogger(nil)
	check.Require.False(t, currentLogger().Enabled(t.Context(), slog.LevelError))
	check.Require.Nil(t, debugLogger(t.Context()))
}

func TestConnReportsCloseErrors(t *testing.T) {
	output := captureLogs(t, slog.LevelDebug)

	closeErr := errors.New("close failed")
	cmdErr := Error("ERR command failed")
	conn := pooledTestConn(_CleanupTestConn{
		do: func(cmd string) (any, error) {
			if cmd == "FAIL" {
				return nil, cmdErr
			}
			return "PONG", nil
		},
		closeErr: closeErr,
	})
	failRes := Cmd.Raw("FAIL").Exec(conn)
	check.Require.ErrorIs(t, failRes.Err(), cmdErr)
	check.Require.Equal(t, "", output.take())
	conn.Close()
	conn.Close()
	logs := output.take()
	check.Require.Equal(t, 1, strings.Count(logs, `"level":"ERROR"`))
	check.Require.Contains(t, logs, `"msg":"redix: connection cleanup failed"`)
	check.Require.Contains(t, logs, `"err":"close failed"`)
}

func TestPoolReportsDiscardError(t *testing.T) {
	output := captureLogs(t, slog.LevelError)

	closeErr := errors.New("discard failed")
	p := &Pool{
		dialFunc: func(context.Context) (_ConnWithCtx, error) {
			return _CleanupTestConn{
				do:       func(string) (any, error) { return "PONG", nil },
				closeErr: closeErr,
			}, nil
		},
	}
	reply, err := cmdOnBorrowed(getPoolConn(p), "PING")
	check.Require.NoError(t, err)
	check.Require.Equal(t, "PONG", reply)
	check.Require.Zero(t, p.ActiveCount())
	logs := output.take()
	check.Require.Equal(t, 1, strings.Count(logs, "\n"))
	check.Require.Contains(t, logs, `"err":"discard failed"`)
}

func TestLoggerSkipsReturnedIOError(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	pool := newDialPool("tcp", "", DialProtocol(RESP2), dialTestConn("", io.Discard))
	defer pool.Close()
	res := Cmd.Raw("GET", "key").Exec(pool)
	check.Require.ErrorIs(t, res.Err(), io.EOF)
	check.Require.Zero(t, pool.ActiveCount())
	check.Require.Equal(t, "", output.take())
}

func TestLoggerReportsDrainErrorOnce(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	pool := newDialPool("tcp", "", DialProtocol(RESP2), dialTestConn("", io.Discard))
	defer pool.Close()
	conn, err := pool.GetConn()
	check.Require.NoError(t, err)
	check.Require.NoError(t, conn.Send("GET", "key"))
	conn.Close() // The unread reply fails here, after Send succeeded.
	check.Require.Zero(t, pool.ActiveCount())
	check.Require.Equal(t, 1, strings.Count(output.take(), `"err":"EOF"`))
}

func TestDebugLevelAndCommandPrivacy(t *testing.T) {
	var level slog.LevelVar
	output := captureLogs(t, &level)
	exec := func() {
		pool, err := DialPool("tcp", "localhost:6379", DialProtocol(RESP2),
			DialUsername("secret-user"), DialPassword("secret-password"),
			dialTestConn("+OK\r\n-NOSCRIPT secret-error\r\n+secret-result\r\n", io.Discard))
		check.Require.NoError(t, err)
		defer pool.Close()
		script := Script.Lua("return 'secret-source'", 1)
		res := Cmd.Eval(script, "secret-key", "secret-arg").Exec(pool)
		check.Require.NoError(t, res.Err())
	}
	exec()
	check.Require.Equal(t, "", output.take())
	level.Set(slog.LevelDebug)
	exec()
	logs := output.take()
	check.Require.Equal(t, 2, strings.Count(logs, `"level":"DEBUG"`))
	check.Require.Contains(t, logs, `"addr":"localhost:6379"`)
	check.Require.Contains(t, logs, `"reason":"NOSCRIPT"`)
	check.Require.False(t, strings.Contains(logs, "secret"))
	level.Set(slog.LevelInfo)
	exec()
	check.Require.Equal(t, "", output.take())
}

func TestDebugPoolDiscard(t *testing.T) {
	for _, reason := range []string{"idle_timeout", "max_lifetime", "health_check", "max_idle"} {
		t.Run(reason, func(t *testing.T) {
			output := captureLogs(t, slog.LevelDebug)
			pool := &Pool{MaxIdle: 1, dialFunc: func(context.Context) (_ConnWithCtx, error) {
				return _ExecutorBenchConn{}, nil
			}}
			defer pool.Close()
			switch reason {
			case "idle_timeout":
				pool.IdleTimeout = time.Minute
			case "max_lifetime":
				pool.MaxConnLifetime = time.Minute
			case "health_check":
				pool.TestOnBorrow = func(Conn, time.Time) error { return errors.New("rejected") }
			case "max_idle":
				pool.MaxIdle = 0
			}
			getPoolConn(pool).Close()
			if pc := pool.idle.front; pc != nil {
				pc.t = time.Now().Add(-time.Hour)
				pc.created = pc.t
				getPoolConn(pool).Close()
			}
			check.Require.Contains(t, output.take(), `"reason":"`+reason+`"`)
		})
	}
}

func TestClusterBackgroundLogger(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	var cluster Cluster
	cluster.reportBackgroundError(ClusterRefresh, _ErrClusterClosed)
	check.Require.Equal(t, "", output.take())
	err := errors.New("refresh failed")
	cluster.reportBackgroundError(ClusterRefresh, err)
	check.Require.Contains(t, output.take(), `"msg":"redix: cluster refresh failed"`)
	called := false
	cluster.BgError = func(source BgErrorSrc, got error) {
		called = true
		check.Require.Equal(t, ClusterRefresh, source)
		check.Require.ErrorIs(t, got, err)
	}
	cluster.reportBackgroundError(ClusterRefresh, err)
	check.Require.True(t, called)
	check.Require.Equal(t, "", output.take())
}

func TestSetLoggerConcurrent(t *testing.T) {
	previous := _LogOverride.Load()
	t.Cleanup(func() { _LogOverride.Store(previous) })
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
	SetLogger(logger)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			SetLogger(nil)
			SetLogger(logger)
		}
	})
	wg.Go(func() {
		for range 100 {
			debugDiscard(t.Context(), "idle_timeout")
			reportErr(io.EOF)
		}
	})
	wg.Wait()
}

func TestDisabledDebugAllocs(t *testing.T) {
	output := captureLogs(t, slog.LevelInfo)
	ctx := t.Context()
	allocs := testing.AllocsPerRun(1000, func() { debugDiscard(ctx, "idle_timeout") })
	check.Require.Zero(t, allocs)
	check.Require.Equal(t, "", output.take())
}

func BenchmarkDisabledDebug(b *testing.B) {
	captureLogs(b, slog.LevelInfo)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		debugDiscard(ctx, "idle_timeout")
	}
}

func TestClusterDiscardsConnectionOnModeError(t *testing.T) {
	modeErr := Error("ERR mode failed")
	p := &Pool{
		MaxIdle: 1,
		dialFunc: func(context.Context) (_ConnWithCtx, error) {
			return _CleanupTestConn{do: func(string) (any, error) { return nil, modeErr }}, nil
		},
	}
	t.Cleanup(func() { check.Require.NoError(t, p.Close()) })
	cluster := &Cluster{CreatePool: func(string, ...DialOption) (*Pool, error) { return p, nil }}
	conn, err := cluster.getNodeConn(baseCtx(), "host:6379", true)
	check.Require.ErrorIs(t, err, modeErr)
	check.Require.Nil(t, conn)
	check.Require.Zero(t, p.ActiveCount())

	bound := &_ClusterConn{rc: getPoolConn(p).(*_ActiveConn), readOnly: true}
	check.Require.ErrorIs(t, bound.close(), modeErr)
	check.Require.Zero(t, p.ActiveCount())
}
