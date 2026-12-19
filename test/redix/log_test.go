//go:build redix_whitebox

package redix

import (
	"context"
	"errors"
	"io"
	"log"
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
	if c.do == nil {
		return Value{}, nil
	}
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
	logger := slog.Default()
	// slog.SetDefault also redirects the standard logger.
	writer, flags := log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})
	var out _LogBuffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: level})))
	return &out
}

func TestNilErrHandlerKeepsDebug(t *testing.T) {
	var out _LogBuffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c := &Cluster{log: _ClientLog{logger: logger, errHandlerSet: true, errHandler: nil}}
	c.log.reportErr(io.EOF)
	c.reportClusterRefreshErr(io.EOF)
	c.reportClusterRetryCloseErr(io.EOF)
	check.Require.Equal(t, "", out.take())
	c.log.debugDiscard(t.Context(), "", "idle_timeout")
	check.Require.Contains(t, out.take(), `"level":"DEBUG"`)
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
	conn.CloseQuiet()
	conn.CloseQuiet()
	logs := output.take()
	check.Require.Equal(t, 1, strings.Count(logs, `"level":"ERROR"`))
	check.Require.Contains(t, logs, `"msg":"redix: error"`)
	check.Require.Contains(t, logs, `"err":"close failed"`)

	conn2 := pooledTestConn(_CleanupTestConn{closeErr: closeErr})
	check.Require.ErrorIs(t, conn2.Close(), closeErr)
	check.Require.NoError(t, conn2.Close())
	check.Require.False(t, strings.Contains(output.take(), `"level":"ERROR"`))
}

func TestPoolReportsDiscardError(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	var reported []error

	closeErr := errors.New("discard failed")
	p := &Pool{
		log: _ClientLog{
			errHandlerSet: true,
			errHandler:    func(err error) { reported = append(reported, err) },
		},
		dialFunc: func(context.Context) (_ConnWithCtx, error) {
			return _CleanupTestConn{
				do:       func(string) (any, error) { return "PONG", nil },
				closeErr: closeErr,
			}, nil
		},
	}
	conn := getPoolConn(p)
	reply, _, err := Cmd.Raw("PING").Exec(conn).Get[string]()
	conn.CloseQuiet()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "PONG", reply)
	check.Require.Zero(t, p.ActiveCount())
	check.Require.Equal(t, 1, len(reported))
	check.Require.True(t, reported[0] == closeErr)
	check.Require.Equal(t, "", output.take())
}

func TestErrHandlerSkipsReturnedIOError(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	pool := newDialPool("",
		WithProtocol(RESP2),
		WithErrHandler(func(err error) { t.Errorf("unexpected error callback: %v", err) }),
		dialTestConn("", io.Discard),
	)
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	res := Cmd.Raw("GET", "key").Exec(pool)
	check.Require.ErrorIs(t, res.Err(), io.EOF)
	check.Require.Zero(t, pool.ActiveCount())
	check.Require.Equal(t, "", output.take())
}

func TestLoggerReportsDrainErrorOnce(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	pool := newDialPool("", WithProtocol(RESP2), dialTestConn("", io.Discard))
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	conn, err := pool.GetConn()
	check.Require.NoError(t, err)
	check.Require.NoError(t, conn.Send("GET", "key"))
	conn.CloseQuiet() // The unread reply fails here, after Send succeeded.
	check.Require.Zero(t, pool.ActiveCount())
	check.Require.Equal(t, 1, strings.Count(output.take(), `"err":"EOF"`))
}

func TestDebugLevelAndCommandPrivacy(t *testing.T) {
	var level slog.LevelVar
	output := captureLogs(t, &level)
	exec := func() {
		pool, err := DialPool("localhost:6379", WithProtocol(RESP2),
			WithAuth("secret-user", "secret-password"),
			dialTestConn("+OK\r\n-NOSCRIPT secret-error\r\n+secret-result\r\n", io.Discard))
		check.Require.NoError(t, err)
		defer func() { check.Require.NoError(t, pool.Close()) }()
		script := Script.Lua("return 'secret-source'")
		missing := script.EvalSHA("secret-key").Args("secret-arg").Exec(pool)
		check.Require.True(t, isRedisErr(missing.Err(), "NOSCRIPT"))
		res := script.Eval("secret-key").Args("secret-arg").Exec(pool)
		check.Require.NoError(t, res.Err())
	}
	exec()
	check.Require.Equal(t, "", output.take())
	level.Set(slog.LevelDebug)
	exec()
	logs := output.take()
	check.Require.Equal(t, 1, strings.Count(logs, `"level":"DEBUG"`))
	check.Require.Contains(t, logs, `"addr":"localhost:6379"`)
	check.Require.False(t, strings.Contains(logs, "secret"))
	level.Set(slog.LevelInfo)
	exec()
	check.Require.Equal(t, "", output.take())
}

func TestDebugPoolDiscard(t *testing.T) {
	for _, reason := range []string{"idle_timeout", "max_lifetime", "health_check", "max_idle"} {
		t.Run(reason, func(t *testing.T) {
			output := captureLogs(t, slog.LevelDebug)
			pool := &Pool{maxIdle: 1, dialFunc: func(context.Context) (_ConnWithCtx, error) {
				return _ExecutorBenchConn{}, nil
			}}
			t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
			switch reason {
			case "idle_timeout":
				pool.idleTimeout = time.Minute
			case "max_lifetime":
				pool.maxConnLifetime = time.Minute
			case "health_check":
				pool.testOnBorrow = func(context.Context, Conn, time.Time) error { return errors.New("rejected") }
			case "max_idle":
				pool.maxIdle = 0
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
	var out _LogBuffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelError}))
	c := &Cluster{log: _ClientLog{logger: logger}}
	c.reportClusterRefreshErr(_ErrClusterClosed)
	check.Require.Equal(t, "", out.take())
	for _, tc := range []struct {
		report func(error)
		msg    string
	}{
		{c.reportClusterRefreshErr, "redix: cluster refresh failed"},
		{c.reportClusterRetryCloseErr, "redix: cluster retry cleanup failed"},
	} {
		tc.report(io.EOF)
		logs := out.take()
		check.Require.Equal(t, 1, strings.Count(logs, `"level":"ERROR"`))
		check.Require.Contains(t, logs, `"msg":"redix: error"`)
		check.Require.Contains(t, logs, `"err":"`+tc.msg+`: EOF"`)
	}
}

func TestClusterErrHandler(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	var reported []error
	c := &Cluster{
		log: _ClientLog{
			errHandlerSet: true,
			errHandler:    func(err error) { reported = append(reported, err) },
		},
	}
	c.log.reportErr(nil)
	c.reportClusterRefreshErr(_ErrClusterClosed)
	c.reportClusterRefreshErr(io.EOF)
	c.reportClusterRetryCloseErr(io.ErrClosedPipe)
	check.Require.Equal(t, 2, len(reported))
	check.Require.ErrorIs(t, reported[0], io.EOF)
	check.Require.Equal(t, "redix: cluster refresh failed: EOF", reported[0].Error())
	check.Require.ErrorIs(t, reported[1], io.ErrClosedPipe)
	check.Require.Equal(t, "redix: cluster retry cleanup failed: "+io.ErrClosedPipe.Error(), reported[1].Error())
	check.Require.Equal(t, "", output.take())
}

func TestClientLoggerIsolation(t *testing.T) {
	global := captureLogs(t, slog.LevelDebug)
	var custom _LogBuffer
	logger := slog.New(slog.NewJSONHandler(&custom, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := newDialPool("localhost:6379", WithProtocol(RESP2), WithLogger(logger), dialTestConn("+OK\r\n", io.Discard))
	t.Cleanup(func() { check.Require.NoError(t, p.Close()) })
	p.log.debugDiscard(t.Context(), p.addr, "idle_timeout")
	logs := custom.take()
	check.Require.Contains(t, logs, `"addr":"localhost:6379"`)
	check.Require.Contains(t, logs, `"reason":"idle_timeout"`)
	check.Require.Equal(t, "", global.take())
}

func TestDisabledDebugAllocs(t *testing.T) {
	output := captureLogs(t, slog.LevelInfo)
	ctx := t.Context()
	var cl _ClientLog
	allocs := testing.AllocsPerRun(1000, func() { cl.debugDiscard(ctx, "localhost:6379", "idle_timeout") })
	check.Require.Zero(t, allocs)
	check.Require.Equal(t, "", output.take())
}

func BenchmarkDisabledDebug(b *testing.B) {
	captureLogs(b, slog.LevelInfo)
	ctx := b.Context()
	var cl _ClientLog
	b.ReportAllocs()
	for b.Loop() {
		cl.debugDiscard(ctx, "localhost:6379", "idle_timeout")
	}
}

func TestClusterDiscardsConnectionOnModeError(t *testing.T) {
	modeErr := Error("ERR mode failed")
	p := &Pool{
		maxIdle: 1,
		dialFunc: func(context.Context) (_ConnWithCtx, error) {
			return _CleanupTestConn{do: func(string) (any, error) { return nil, modeErr }}, nil
		},
	}
	t.Cleanup(func() { check.Require.NoError(t, p.Close()) })
	cluster := &Cluster{createPool: func(string, ...Option) (*Pool, error) { return p, nil }}
	conn, err := cluster.getNodeConn(baseCtx(), "host:6379", true)
	check.Require.ErrorIs(t, err, modeErr)
	check.Require.Nil(t, conn)
	check.Require.Zero(t, p.ActiveCount())

	bound := &_ClusterConn{conn: getPoolConn(p).(*_ActiveConn), readOnly: true}
	check.Require.ErrorIs(t, bound.close(), modeErr)
	check.Require.Zero(t, p.ActiveCount())
}
