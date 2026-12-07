//go:build redix_whitebox

package redix

import (
	"bytes"
	"errors"
	"log/slog"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

type cleanupTestConn struct {
	connWithCtx
	do       func(cmd string) (any, error)
	closeErr error
}

func (c cleanupTestConn) Do(cmd string, _ ...any) (Value, error) {
	reply, err := c.do(cmd)
	return testData(reply), err
}
func (c cleanupTestConn) Close() error { return c.closeErr }
func (cleanupTestConn) Err() error     { return nil }

func TestDefaultErrLogUsesSlog(t *testing.T) {
	previous := errLog.Swap(nil)
	logger := slog.Default()
	t.Cleanup(func() {
		errLog.Store(previous)
		slog.SetDefault(logger)
	})

	var output bytes.Buffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	reportErr(errors.New("close failed"))

	check.Require.Contains(t, output.String(), `"level":"ERROR"`)
	check.Require.Contains(t, output.String(), `"msg":"redix: default error log"`)
	check.Require.Contains(t, output.String(), `"err":"close failed"`)
}

func TestQueryConnReportsCloseErrors(t *testing.T) {
	previous := errLog.Load()
	t.Cleanup(func() { errLog.Store(previous) })
	reported := make(chan error, 4)
	SetErrLog(func(err error) { reported <- err })

	closeErr := errors.New("close failed")
	cmdErr := Error("ERR command failed")
	conn := Conn{conn: cleanupTestConn{
		do: func(cmd string) (any, error) {
			if cmd == "FAIL" {
				return nil, cmdErr
			}
			return "PONG", nil
		},
		closeErr: closeErr,
	}}
	failRes := Cmd.Raw("FAIL").Exec(conn)
	check.Require.ErrorIs(t, failRes.Err(), cmdErr)
	conn.Close()
	check.Require.Equal(t, 1, len(reported))
	check.Require.ErrorIs(t, <-reported, closeErr)

	SetErrLog(nil)
	conn.Close()
	check.Require.Equal(t, 0, len(reported))
}

func TestPoolQueryReportsDiscardError(t *testing.T) {
	previous := errLog.Load()
	t.Cleanup(func() { errLog.Store(previous) })
	reported := make(chan error, 2)
	SetErrLog(func(err error) { reported <- err })

	closeErr := errors.New("discard failed")
	p := &Pool{
		dialFn: func() (connWithCtx, error) {
			return cleanupTestConn{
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
	check.Require.ErrorIs(t, <-reported, closeErr)
}

func TestClusterDiscardsConnectionOnModeError(t *testing.T) {
	modeErr := Error("ERR mode failed")
	p := &Pool{
		MaxIdle: 1,
		dialFn: func() (connWithCtx, error) {
			return cleanupTestConn{do: func(string) (any, error) { return nil, modeErr }}, nil
		},
	}
	t.Cleanup(func() { check.Require.NoError(t, p.Close()) })
	cluster := &Cluster{CreatePool: func(string, ...DialOption) (*Pool, error) { return p, nil }}
	conn, err := cluster.getNodeConn(baseCtx(), "host:6379", false, true)
	check.Require.ErrorIs(t, err, modeErr)
	check.Require.Nil(t, conn)
	check.Require.Zero(t, p.ActiveCount())

	bound := &clusterConn{rc: getPoolConn(p).conn, readOnly: true}
	check.Require.ErrorIs(t, bound.Close(), modeErr)
	check.Require.Zero(t, p.ActiveCount())
}
