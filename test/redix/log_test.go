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
	handler := _ErrHandler.Swap(nil)
	t.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(writer)
		log.SetFlags(flags)
		_ErrHandler.Store(handler)
	})
	var out _LogBuffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: level})))
	return &out
}

func TestNilErrHandlerKeepsDebug(t *testing.T) {
	output := captureLogs(t, slog.LevelDebug)
	SetErrHandler(nil)
	reportErr(io.EOF)
	var cluster Cluster
	cluster.reportBackgroundError(ClusterRefresh, io.EOF)
	cluster.reportBackgroundError(RetryCloseConn, io.EOF)
	check.Require.Equal(t, "", output.take())
	debugDiscard(t.Context(), "idle_timeout")
	check.Require.Contains(t, output.take(), `"level":"DEBUG"`)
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
	check.Require.Contains(t, logs, `"msg":"redix"`)
	check.Require.Contains(t, logs, `"err":"close failed"`)
}

func TestPoolReportsDiscardError(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	var reported []error
	SetErrHandler(func(err error) { reported = append(reported, err) })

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
	check.Require.Equal(t, 1, len(reported))
	check.Require.True(t, reported[0] == closeErr)
	check.Require.Equal(t, "", output.take())
}

func TestErrHandlerSkipsReturnedIOError(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	SetErrHandler(func(err error) { t.Errorf("unexpected error callback: %v", err) })
	pool := newDialPool("tcp", "", DialProtocol(RESP2), dialTestConn("", io.Discard))
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	res := Cmd.Raw("GET", "key").Exec(pool)
	check.Require.ErrorIs(t, res.Err(), io.EOF)
	check.Require.Zero(t, pool.ActiveCount())
	check.Require.Equal(t, "", output.take())
}

func TestLoggerReportsDrainErrorOnce(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	pool := newDialPool("tcp", "", DialProtocol(RESP2), dialTestConn("", io.Discard))
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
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
		defer func() { check.Require.NoError(t, pool.Close()) }()
		script := Script.Lua("return 'secret-source'", 1)
		missing := script.EvalSHA("secret-key", "secret-arg").Exec(pool)
		check.Require.True(t, isRedisErr(missing.Err(), "NOSCRIPT"))
		res := script.Eval("secret-key", "secret-arg").Exec(pool)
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
			pool := &Pool{MaxIdle: 1, dialFunc: func(context.Context) (_ConnWithCtx, error) {
				return _ExecutorBenchConn{}, nil
			}}
			t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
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
	for source, msg := range map[BgErrorSrc]string{
		ClusterRefresh: "redix: cluster refresh failed",
		RetryCloseConn: "redix: cluster retry cleanup failed",
	} {
		cluster.reportBackgroundError(source, io.EOF)
		logs := output.take()
		check.Require.Equal(t, 1, strings.Count(logs, `"level":"ERROR"`))
		check.Require.Contains(t, logs, `"msg":"redix"`)
		check.Require.Contains(t, logs, `"err":"`+msg+`: EOF"`)
	}
}

func TestClusterErrHandler(t *testing.T) {
	output := captureLogs(t, slog.LevelError)
	var cluster Cluster
	var reported []error
	SetErrHandler(func(err error) { reported = append(reported, err) })
	reportErr(nil)
	cluster.reportBackgroundError(ClusterRefresh, _ErrClusterClosed)
	cluster.reportBackgroundError(ClusterRefresh, io.EOF)
	cluster.reportBackgroundError(RetryCloseConn, io.ErrClosedPipe)
	check.Require.Equal(t, 2, len(reported))
	check.Require.ErrorIs(t, reported[0], io.EOF)
	check.Require.Equal(t, "redix: cluster refresh failed: EOF", reported[0].Error())
	check.Require.ErrorIs(t, reported[1], io.ErrClosedPipe)
	check.Require.Equal(t, "redix: cluster retry cleanup failed: "+io.ErrClosedPipe.Error(), reported[1].Error())

	calls := 0
	cluster.BgError = func(source BgErrorSrc, err error) {
		calls++
		check.Require.Equal(t, ClusterRefresh, source)
		check.Require.True(t, err == io.EOF)
	}
	cluster.reportBackgroundError(ClusterRefresh, io.EOF)
	check.Require.Equal(t, 1, calls)
	check.Require.Equal(t, 2, len(reported))
	check.Require.Equal(t, "", output.take())
}

func TestSetErrHandlerConcurrent(t *testing.T) {
	output := captureLogs(t, slog.LevelDebug)
	handler := func(error) {}
	SetErrHandler(handler)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			SetErrHandler(nil)
			SetErrHandler(handler)
		}
	})
	wg.Go(func() {
		for range 100 {
			debugDiscard(t.Context(), "idle_timeout")
			reportErr(io.EOF)
		}
	})
	wg.Wait()
	logs := output.take()
	check.Require.Equal(t, 100, strings.Count(logs, `"level":"DEBUG"`))
	check.Require.False(t, strings.Contains(logs, `"level":"ERROR"`))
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
