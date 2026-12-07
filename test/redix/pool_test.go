//go:build redix_whitebox

// Copyright 2011 Gary Burd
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
	"errors"
	"io"
	"net"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	testGoRoutines = 10
)

type poolTestConn struct {
	d   *poolDialer
	err error
	connWithCtx
}

func (c *poolTestConn) Close() error {
	c.d.mu.Lock()
	c.d.open -= 1
	c.d.mu.Unlock()
	return c.connWithCtx.Close()
}

func (c *poolTestConn) Err() error { return c.err }

func (c *poolTestConn) Do(cmd string, args ...any) (Value, error) {
	return c.do(c.connWithCtx.Do, cmd, args...)
}

func (c *poolTestConn) DoCtx(ctx context.Context, cmd string, args ...any) (Value, error) {
	return c.do(
		func(cmd string, args ...any) (Value, error) {
			return c.connWithCtx.DoCtx(ctx, cmd, args...)
		},
		cmd, args...)
}

func (c *poolTestConn) do(
	fn func(cmd string, args ...any) (Value, error),
	cmd string, args ...any,
) (Value, error) {
	if cmd == "ERR" {
		c.err = args[0].(error)
		cmd = "PING"
	}
	if cmd != "" {
		c.d.commands = append(c.d.commands, cmd)
	}
	return fn(cmd, args...)
}

func (c *poolTestConn) Send(cmd string, args ...any) error {
	c.d.commands = append(c.d.commands, cmd)
	return c.connWithCtx.Send(cmd, args...)
}

type poolDialer struct {
	mu       sync.Mutex
	t        *testing.T
	dialed   int
	open     int
	commands []string
	dialErr  error
}

func (d *poolDialer) dial() (connWithCtx, error) {
	return d.dialCtx(baseCtx())
}

func (d *poolDialer) dialCtx(ctx context.Context) (connWithCtx, error) {
	d.mu.Lock()
	d.dialed += 1
	dialErr := d.dialErr
	d.mu.Unlock()
	if dialErr != nil {
		return nil, d.dialErr
	}
	c, err := DialDefaultServerCtx(ctx)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.open += 1
	d.mu.Unlock()
	return &poolTestConn{d: d, connWithCtx: c}, nil
}

func TestPoolPipeline(t *testing.T) {
	d := poolDialer{t: t}
	pool := &Pool{MaxIdle: 1, MaxActive: 1, dialFn: d.dial}
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	conn := getPoolConn(pool)
	t.Cleanup(conn.Close)

	require.NoError(t, conn.Send("ECHO", "42"))
	require.NoError(t, conn.Send("ECHO"))
	require.NoError(t, conn.Send("ECHO", "tail"))
	require.NoError(t, conn.Send("EVAL", "return nil", 0))
	require.NoError(t, conn.Flush())
	number, commandError, tail, missing := conn.Receive(), conn.Receive(), conn.Receive(), conn.Receive()
	d.check("after pipeline", pool, 1, 1, 1)

	value, present, err := number.Get[int64]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, int64(42), value)
	_, _, err = commandError.Get[string]()
	require.ErrorContains(t, err, "wrong number of arguments")
	last, present, err := tail.Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "tail", last)
	empty, present, err := missing.Get[string]()
	require.NoError(t, err)
	require.False(t, present)
	require.Empty(t, empty)
	_, err = missing.GetMapFlat[string, string]()
	require.ErrorIs(t, err, ErrResultRead)

	require.NoError(t, conn.Send("ECHO", "unread"))
	require.NoError(t, conn.Flush())
	conn.Close()
	d.check("after returning connection with unread reply", pool, 1, 1, 0)

	reply, err := cmdOnBorrowed(getPoolConn(pool), "ECHO", "next")
	require.NoError(t, err)
	next, err := stringReply(reply)
	require.NoError(t, err)
	require.Equal(t, "next", next)
	d.check("after reusing the connection", pool, 1, 1, 0)
}

func TestPoolGetConn(t *testing.T) {
	require.Error(t, (Conn{}).Err())

	d := poolDialer{t: t}
	pool := &Pool{MaxIdle: 1, MaxActive: 1, dialFn: d.dial}
	t.Cleanup(func() { require.NoError(t, pool.Close()) })

	conn := getPoolConn(pool)
	t.Cleanup(conn.Close)
	require.NoError(t, conn.Err())
	result := Cmd.Raw("ECHO", "borrowed").Exec(conn)
	require.Equal(t, []string{"ECHO"}, d.commands)
	require.NoError(t, result.Err())

	exhausted := getPoolConn(pool)
	require.ErrorIs(t, exhausted.Err(), ErrPoolExhausted)
	pingRes := Cmd.Raw("PING").Exec(exhausted)
	_, _, err := pingRes.Get[string]()
	require.ErrorIs(t, err, ErrPoolExhausted)
	require.ErrorIs(t, exhausted.Send("PING"), ErrPoolExhausted)
	require.ErrorIs(t, exhausted.Flush(), ErrPoolExhausted)
	_, _, err = exhausted.Receive().Get[string]()
	require.ErrorIs(t, err, ErrPoolExhausted)

	_, err = PubSub.Subscribe(exhausted, "events")
	require.ErrorIs(t, err, ErrPoolExhausted)
	_, err = Stream.Add(exhausted, "events", "*", "user_id", 42)
	require.ErrorIs(t, err, ErrPoolExhausted)

	conn.Close()
	require.Error(t, conn.Err())

	value, present, err := result.Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "borrowed", value)
	require.Equal(t, []string{"ECHO"}, d.commands)

	next, err := pool.GetConn()
	require.NoError(t, err)
	t.Cleanup(next.Close)
	require.NoError(t, next.Send("PING"))
	require.NoError(t, next.Flush())
	pong, present, err := next.Receive().Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "PONG", pong)
	next.Close()
	d.check("after returning both query connections", pool, 1, 1, 0)
}

func TestPoolRejectsUnusableDial(t *testing.T) {
	wantErr := errors.New("connection unusable")
	pool := &Pool{
		MaxActive: 1,
		Wait:      true,
		dialFn:    func() (connWithCtx, error) { return errorConn{wantErr}, nil },
	}
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	query, err := pool.GetConnWithCtx(ctx)
	require.ErrorIs(t, err, wantErr)
	require.ErrorIs(t, query.Err(), wantErr)
	require.Zero(t, pool.ActiveCount())

	pool.dialFn = func() (connWithCtx, error) { return newConn(&testConn{}, RESP2, 0, 0), nil }
	query, err = pool.GetConnWithCtx(ctx)
	require.NoError(t, err)
	query.Close()
}

func TestPoolContextualConnections(t *testing.T) {
	pool := &Pool{
		MaxIdle: 3,
		dialFn:  func() (connWithCtx, error) { return newConn(&testConn{}, RESP2, 0, 0), nil },
	}
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cmd, err := pool.GetConnWithCtx(ctx)
	require.NoError(t, err)
	t.Cleanup(cmd.Close)
	cancel()
	getRes := Cmd.Get("key").ExecWithCtx(ctx, cmd)
	_, _, err = getRes.Get[string]()
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, cmd.ReceiveWithCtx(ctx).Err(), context.Canceled)
	_, err = PubSub.SubscribeWithCtx(ctx, cmd, "events")
	require.ErrorIs(t, err, context.Canceled)
	_, err = Stream.ReadWithCtx(ctx, cmd, 1, 0, StreamCursor{Key: "events", ID: "0"}).Receive()
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, cmd.Err())

	cmd.Close()
	_, err = pool.GetConnWithCtx(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, pool.IdleCount())
}

func TestPoolCloseUnblocksBorrow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := &Pool{
			MaxActive: 1,
			Wait:      true,
			dialFn:    func() (connWithCtx, error) { return newConn(&testConn{}, RESP2, 0, 0), nil },
		}
		query := getPoolConn(pool)
		defer query.Close()
		require.NoError(t, query.Err())

		result := make(chan error, 1)
		go func() {
			_, err := pool.GetConnWithCtx(t.Context())
			result <- err
		}()
		synctest.Wait()
		require.NoError(t, pool.Close())
		require.ErrorIs(t, <-result, errPoolClosed)
	})
}

func (d *poolDialer) check(msg string, p *Pool, dialed, open, inuse int) {
	d.t.Helper()
	d.checkAll(msg, p, dialed, open, inuse, 0, 0)
}

func (d *poolDialer) checkAll(msg string, p *Pool, dialed, open, inuse int, waitCountMax int64, waitDurationMax time.Duration) {
	d.t.Helper()

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.dialed != dialed {
		d.t.Errorf("%s: dialed=%d, want %d", msg, d.dialed, dialed)
	}
	if d.open != open {
		d.t.Errorf("%s: open=%d, want %d", msg, d.open, open)
	}

	stats := p.Stats()

	if stats.ActiveCount != open {
		d.t.Errorf("%s: active=%d, want %d", msg, stats.ActiveCount, open)
	}
	if stats.IdleCount != open-inuse {
		d.t.Errorf("%s: idle=%d, want %d", msg, stats.IdleCount, open-inuse)
	}

	if stats.WaitCount > waitCountMax {
		d.t.Errorf("%s: unexpected wait=%d want at most %d", msg, stats.WaitCount, waitCountMax)
	}

	if waitCountMax == 0 {
		if stats.WaitDuration != 0 {
			d.t.Errorf("%s: unexpected waitDuration=%v want %v", msg, stats.WaitDuration, 0)
		}
		return
	}

	if stats.WaitDuration > waitDurationMax {
		d.t.Errorf("%s: unexpected waitDuration=%v want < %v", msg, stats.WaitDuration, waitDurationMax)
	}
}

func TestPoolReuse(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle: 2,
		dialFn:  d.dial,
	}

	for i := 0; i < 10; i++ {
		c1 := getPoolConn(p).conn
		_, err := c1.Do("PING")
		require.NoError(t, err)
		c2 := getPoolConn(p).conn
		_, err = c2.Do("PING")
		require.NoError(t, err)
		require.NoError(t, c1.Close())
		require.NoError(t, c2.Close())
	}

	d.check("before close", p, 2, 2, 0)
	p.Close()
	d.check("after close", p, 2, 0, 0)
}

func TestPoolMaxIdle(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle: 2,
		dialFn:  d.dial,
	}
	defer p.Close()

	for i := 0; i < 10; i++ {
		c1 := getPoolConn(p).conn
		_, err := c1.Do("PING")
		require.NoError(t, err)
		c2 := getPoolConn(p).conn
		_, err = c2.Do("PING")
		require.NoError(t, err)
		c3 := getPoolConn(p).conn
		_, err = c3.Do("PING")
		require.NoError(t, err)
		require.NoError(t, c1.Close())
		require.NoError(t, c2.Close())
		require.NoError(t, c3.Close())
	}
	d.check("before close", p, 12, 2, 0)
	p.Close()
	d.check("after close", p, 12, 0, 0)
}

func TestPoolError(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle: 2,
		dialFn:  d.dial,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	_, err := c.Do("ERR", io.EOF)
	require.NoError(t, err)
	if c.Err() == nil {
		t.Errorf("expected c.Err() != nil")
	}
	c.Close()

	c = getPoolConn(p).conn
	_, err = c.Do("ERR", io.EOF)
	require.NoError(t, err)
	c.Close()

	d.check(".", p, 2, 0, 0)
}

func TestPoolClose(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle: 2,
		dialFn:  d.dial,
	}
	defer p.Close()

	c1 := getPoolConn(p).conn
	_, err := c1.Do("PING")
	require.NoError(t, err)
	c2 := getPoolConn(p).conn
	_, err = c2.Do("PING")
	require.NoError(t, err)
	c3 := getPoolConn(p).conn
	_, err = c3.Do("PING")
	require.NoError(t, err)

	c1.Close()
	if _, err := c1.Do("PING"); err == nil {
		t.Errorf("expected error after connection closed")
	}

	c2.Close()
	c2.Close()

	p.Close()

	d.check("after pool close", p, 3, 1, 1)

	if _, err := c1.Do("PING"); err == nil {
		t.Errorf("expected error after connection and pool closed")
	}

	c3.Close()

	d.check("after conn close", p, 3, 0, 0)

	c1 = getPoolConn(p).conn
	if _, err := c1.Do("PING"); err == nil {
		t.Errorf("expected error after pool closed")
	}
}

func TestPoolClosedConn(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:     2,
		IdleTimeout: 300 * time.Second,
		dialFn:      d.dial,
	}
	defer p.Close()
	c := getPoolConn(p).conn
	if c.Err() != nil {
		t.Fatal("get failed")
	}
	c.Close()
	if err := c.Err(); err == nil {
		t.Fatal("Err on closed connection did not return error")
	}
	if _, err := c.Do("PING"); err == nil {
		t.Fatal("Do on closed connection did not return error")
	}
	if err := c.Send("PING"); err == nil {
		t.Fatal("Send on closed connection did not return error")
	}
	if err := c.Flush(); err == nil {
		t.Fatal("Flush on closed connection did not return error")
	}
	if _, err := c.Receive(); err == nil {
		t.Fatal("Receive on closed connection did not return error")
	}
}

func TestPoolIdleTimeout(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:     2,
		IdleTimeout: 300 * time.Second,
		dialFn:      d.dial,
	}
	defer p.Close()

	now := time.Now()
	SetNowFunc(func() time.Time { return now })
	defer SetNowFunc(time.Now)

	c := getPoolConn(p).conn
	_, err := c.Do("PING")
	require.NoError(t, err)
	c.Close()

	d.check("1", p, 1, 1, 0)

	now = now.Add(p.IdleTimeout + 1)

	c = getPoolConn(p).conn
	_, err = c.Do("PING")
	require.NoError(t, err)
	c.Close()

	d.check("2", p, 2, 1, 0)
}

func TestPoolMaxLifetime(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:         2,
		MaxConnLifetime: 300 * time.Second,
		dialFn:          d.dial,
	}
	defer p.Close()

	now := time.Now()
	SetNowFunc(func() time.Time { return now })
	defer SetNowFunc(time.Now)

	c := getPoolConn(p).conn
	_, err := c.Do("PING")
	require.NoError(t, err)
	c.Close()

	d.check("1", p, 1, 1, 0)

	now = now.Add(p.MaxConnLifetime + 1)

	c = getPoolConn(p).conn
	_, err = c.Do("PING")
	require.NoError(t, err)
	c.Close()

	d.check("2", p, 2, 1, 0)
}

func TestPoolConcurrenSendReceive(t *testing.T) {
	p := &Pool{
		dialFn: func() (connWithCtx, error) { return DialDefaultServer() },
	}
	defer p.Close()

	c := getPoolConn(p).conn
	done := make(chan error, 1)
	go func() {
		_, err := c.Receive()
		done <- err
	}()
	require.NoError(t, c.Send("PING"))
	c.Flush()
	err := <-done
	if err != nil {
		t.Fatalf("Receive() returned error %v", err)
	}
	_, err = c.Do("")
	if err != nil {
		t.Fatalf("Do() returned error %v", err)
	}
	c.Close()
}

func TestPoolBorrowCheck(t *testing.T) {
	rejected := errors.New("reject idle connection")
	for _, tc := range []struct {
		name      string
		withCtx   bool
		checkErr  error
		wantDials int
	}{
		{"accept", false, nil, 1},
		{"reject", false, rejected, 10},
		{"accept with context", true, nil, 1},
		{"reject with context", true, rejected, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			d := poolDialer{t: t}
			p := &Pool{MaxIdle: 2, dialCtxFn: d.dialCtx}
			defer p.Close()

			start := time.Now()
			lastUsed := start
			checks := 0
			check := func(ctx context.Context, c Conn, idleSince time.Time) error {
				checks++
				require.True(t, idleSince.After(lastUsed))
				require.False(t, idleSince.After(time.Now()))
				lastUsed = idleSince
				if tc.checkErr != nil {
					return tc.checkErr
				}
				pingRes := Cmd.Raw("PING").ExecWithCtx(ctx, c)
				err := pingRes.Err()
				require.NoError(t, err)
				return err
			}
			if tc.withCtx {
				p.TestOnBorrowCtx = func(borrowCtx context.Context, c Conn, idleSince time.Time) error {
					require.Equal(t, ctx, borrowCtx)
					return check(borrowCtx, c, idleSince)
				}
			} else {
				p.TestOnBorrow = func(c Conn, idleSince time.Time) error {
					return check(baseCtx(), c, idleSince)
				}
			}

			for range 10 {
				conn, err := p.GetConnWithCtx(ctx)
				require.NoError(t, err)
				pingRes := Cmd.Raw("PING").Exec(conn)
				pingErr := pingRes.Err()
				conn.Close()
				require.NoError(t, pingErr)
			}
			require.Equal(t, 9, checks)
			d.check("after repeated borrowing", p, tc.wantDials, 1, 0)
		})
	}

	t.Run("cancel during health check", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		d := poolDialer{t: t}
		p := &Pool{MaxIdle: 1, dialCtxFn: d.dialCtx}
		defer p.Close()

		conn, err := p.GetConnWithCtx(ctx)
		require.NoError(t, err)
		conn.Close()

		p.TestOnBorrowCtx = func(ctx context.Context, c Conn, _ time.Time) error {
			cancel()
			pingRes := Cmd.Raw("PING").ExecWithCtx(ctx, c)
			err := pingRes.Err()
			require.ErrorIs(t, err, context.Canceled)
			return err
		}
		_, err = p.GetConnWithCtx(ctx)
		require.ErrorIs(t, err, context.Canceled)
		d.check("after canceled borrow", p, 2, 0, 0)
	})
}

func TestPoolMaxActive(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFn:    d.dial,
	}
	defer p.Close()

	c1 := getPoolConn(p).conn
	_, err := c1.Do("PING")
	require.NoError(t, err)
	c2 := getPoolConn(p).conn
	_, err = c2.Do("PING")
	require.NoError(t, err)

	d.check("1", p, 2, 2, 2)

	c3 := getPoolConn(p).conn
	if _, err := c3.Do("PING"); err != ErrPoolExhausted {
		t.Errorf("expected pool exhausted")
	}

	c3.Close()
	d.check("2", p, 2, 2, 2)
	c2.Close()
	d.check("3", p, 2, 2, 1)

	c3 = getPoolConn(p).conn
	if _, err := c3.Do("PING"); err != nil {
		t.Errorf("expected good channel, err=%v", err)
	}
	c3.Close()

	d.check("4", p, 2, 2, 1)
}

func TestPoolWaitStats(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		Wait:      true,
		MaxIdle:   2,
		MaxActive: 2,
		dialFn:    d.dial,
	}
	defer p.Close()

	c1 := getPoolConn(p).conn
	_, err := c1.Do("PING")
	require.NoError(t, err)
	c2 := getPoolConn(p).conn
	_, err = c2.Do("PING")
	require.NoError(t, err)

	d.checkAll("1", p, 2, 2, 2, 0, 0)

	start := time.Now()
	go func() {
		time.Sleep(time.Millisecond * 100)
		c1.Close()
	}()

	c3 := getPoolConn(p).conn
	d.checkAll("2", p, 2, 2, 2, 1, time.Since(start))

	if _, err := c3.Do("PING"); err != nil {
		t.Errorf("expected good channel, err=%v", err)
	}
}

func TestPoolMonitorCleanup(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFn:    d.dial,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	require.NoError(t, c.Send("MONITOR"))
	c.Close()

	d.check("", p, 1, 0, 0)
}

func TestPoolPubSubCleanup(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFn:    d.dial,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	require.NoError(t, c.Send("SUBSCRIBE", "x"))
	c.Close()

	want := []string{"SUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "ECHO"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p).conn
	require.NoError(t, c.Send("PSUBSCRIBE", "x*"))
	c.Close()

	want = []string{"PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "ECHO"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil
}

func TestPoolTransactionCleanup(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFn:    d.dial,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	_, err := c.Do("WATCH", "key")
	require.NoError(t, err)
	_, err = c.Do("PING")
	require.NoError(t, err)
	c.Close()

	want := []string{"WATCH", "PING", "UNWATCH"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p).conn
	_, err = c.Do("WATCH", "key")
	require.NoError(t, err)
	_, err = c.Do("UNWATCH")
	require.NoError(t, err)
	_, err = c.Do("PING")
	require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "UNWATCH", "PING"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p).conn
	_, err = c.Do("WATCH", "key")
	require.NoError(t, err)
	_, err = c.Do("MULTI")
	require.NoError(t, err)
	_, err = c.Do("PING")
	require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "MULTI", "PING", "DISCARD"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p).conn
	_, err = c.Do("WATCH", "key")
	require.NoError(t, err)
	_, err = c.Do("MULTI")
	require.NoError(t, err)
	_, err = c.Do("DISCARD")
	require.NoError(t, err)
	_, err = c.Do("PING")
	require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "MULTI", "DISCARD", "PING"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p).conn
	_, err = c.Do("WATCH", "key")
	require.NoError(t, err)
	_, err = c.Do("MULTI")
	require.NoError(t, err)
	_, err = c.Do("EXEC")
	require.NoError(t, err)
	_, err = c.Do("PING")
	require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "MULTI", "EXEC", "PING"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil
}

func startGoroutines(p *Pool, cmd string, args ...any) chan error {
	errs := make(chan error, testGoRoutines)
	for i := 0; i < cap(errs); i++ {
		go func() {
			c := getPoolConn(p).conn
			_, err := c.Do(cmd, args...)
			c.Close()
			errs <- err
		}()
	}

	return errs
}

func TestWaitPool(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFn:    d.dial,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	start := time.Now()
	errs := startGoroutines(p, "PING")
	d.check("before close", p, 1, 1, 1)
	c.Close()
	timeout := time.After(2 * time.Second)
	for i := 0; i < cap(errs); i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-timeout:
			t.Fatalf("timeout waiting for blocked goroutine %d", i)
		}
	}
	d.checkAll("done", p, 1, 1, 0, testGoRoutines, time.Since(start)*testGoRoutines)
}

func TestWaitPoolClose(t *testing.T) {
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFn:    d.dial,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	if _, err := c.Do("PING"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	errs := startGoroutines(p, "PING")
	d.check("before close", p, 1, 1, 1)
	p.Close()
	timeout := time.After(2 * time.Second)
	for i := 0; i < cap(errs); i++ {
		select {
		case err := <-errs:
			switch err {
			case nil:
				t.Fatal("blocked goroutine did not get error")
			case ErrPoolExhausted:
				t.Fatal("blocked goroutine got pool exhausted error")
			}
		case <-timeout:
			t.Fatal("timeout waiting for blocked goroutine")
		}
	}
	c.Close()
	d.checkAll("done", p, 1, 0, 0, testGoRoutines, time.Since(start)*testGoRoutines)
}

func TestWaitPoolCommandError(t *testing.T) {
	testErr := errors.New("test")
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFn:    d.dial,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	start := time.Now()
	errs := startGoroutines(p, "ERR", testErr)
	d.check("before close", p, 1, 1, 1)
	c.Close()
	timeout := time.After(2 * time.Second)
	for i := 0; i < cap(errs); i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-timeout:
			t.Fatalf("timeout waiting for blocked goroutine %d", i)
		}
	}
	d.checkAll("done", p, cap(errs), 0, 0, testGoRoutines, time.Since(start)*testGoRoutines)
}

func TestWaitPoolDialError(t *testing.T) {
	testErr := errors.New("test")
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFn:    d.dial,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p).conn
	start := time.Now()
	errs := startGoroutines(p, "ERR", testErr)
	d.check("before close", p, 1, 1, 1)

	d.dialErr = errors.New("dial")
	c.Close()

	nilCount := 0
	errCount := 0
	timeout := time.After(2 * time.Second)
	for i := 0; i < cap(errs); i++ {
		select {
		case err := <-errs:
			switch err {
			case nil:
				nilCount++
			case d.dialErr:
				errCount++
			default:
				t.Fatalf("expected dial error or nil, got %v", err)
			}
		case <-timeout:
			t.Fatalf("timeout waiting for blocked goroutine %d", i)
		}
	}
	if nilCount != 1 {
		t.Errorf("expected one nil error, got %d", nilCount)
	}
	if errCount != cap(errs)-1 {
		t.Errorf("expected %d dial errors, got %d", cap(errs)-1, errCount)
	}
	d.checkAll("done", p, cap(errs), 0, 0, testGoRoutines, time.Since(start)*testGoRoutines)
}

// Borrowing requires us to iterate over the idle connections, unlock the pool,
// and perform a blocking operation to check the connection still works. If
// TestOnBorrow fails, we must reacquire the lock and continue iteration. This
// test ensures that iteration will work correctly if multiple threads are
// iterating simultaneously.
func TestLocking_TestOnBorrowFails_PoolDoesntCrash(t *testing.T) {
	const count = 100

	// First we'll Create a pool where the pilfering of idle connections fails.
	d := poolDialer{t: t}
	p := &Pool{
		MaxIdle:   count,
		MaxActive: count,
		dialFn:    d.dial,
		TestOnBorrow: func(Conn, time.Time) error {
			return errors.New("No way back into the real world.")
		},
	}
	defer p.Close()

	// Fill the pool with idle connections.
	conns := make([]connWithCtx, count)
	for i := range conns {
		conns[i] = getPoolConn(p).conn
	}
	for i := range conns {
		conns[i].Close()
	}

	// Spawn a bunch of goroutines to thrash the pool.
	var wg sync.WaitGroup
	wg.Add(count)
	for i := 0; i < count; i++ {
		go func() {
			c := getPoolConn(p).conn
			if c.Err() != nil {
				t.Errorf("pool get failed: %v", c.Err())
			}
			c.Close()
			wg.Done()
		}()
	}
	wg.Wait()
	if d.dialed != count*2 {
		t.Errorf("Expected %d dials, got %d", count*2, d.dialed)
	}
}

func BenchmarkPoolGet(b *testing.B) {

	p := Pool{dialFn: func() (connWithCtx, error) { return DialDefaultServer() }, MaxIdle: 2}
	c := getPoolConn(&p).conn
	if err := c.Err(); err != nil {
		b.Fatal(err)
	}
	c.Close()
	defer p.Close()

	for b.Loop() {
		c = getPoolConn(&p).conn
		c.Close()
	}
}

func BenchmarkPoolGetErr(b *testing.B) {

	p := Pool{dialFn: func() (connWithCtx, error) { return DialDefaultServer() }, MaxIdle: 2}
	c := getPoolConn(&p).conn
	if err := c.Err(); err != nil {
		b.Fatal(err)
	}
	c.Close()
	defer p.Close()

	for b.Loop() {
		c = getPoolConn(&p).conn
		if err := c.Err(); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

func BenchmarkPoolGetPing(b *testing.B) {

	p := Pool{dialFn: func() (connWithCtx, error) { return DialDefaultServer() }, MaxIdle: 2}
	c := getPoolConn(&p).conn
	if err := c.Err(); err != nil {
		b.Fatal(err)
	}
	c.Close()
	defer p.Close()

	for b.Loop() {
		c = getPoolConn(&p).conn
		if _, err := c.Do("PING"); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

func TestWaitPoolDialers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		withCtx bool
	}{
		{"dial", false},
		{"dial with context", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := poolDialer{t: t}
			p := &Pool{MaxIdle: 1, MaxActive: 1, Wait: true}
			if tc.withCtx {
				p.dialCtxFn = d.dialCtx
			} else {
				p.dialFn = d.dial
			}
			defer p.Close()

			expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancel()
			_, err := p.GetConnWithCtx(expired)
			require.ErrorIs(t, err, context.DeadlineExceeded)

			conn, err := p.GetConnWithCtx(t.Context())
			require.NoError(t, err)
			conn.Close()
			d.check("after borrowing", p, 1, 1, 0)
		})
	}
}

func TestPoolGetConn_DialCtx(t *testing.T) {
	var isPassed bool
	f := func(ctx context.Context, network, addr string) (net.Conn, error) {
		isPassed = true
		return &testConn{}, nil
	}

	p := &Pool{
		dialCtxFn: func(ctx context.Context) (connWithCtx, error) {
			return dialCtx(ctx, "", "", DialProtocol(RESP2), DialCtxFunc(f))
		},
	}
	defer p.Close()

	if _, err := p.GetConn(); err != nil {
		t.Fatalf("GetConn returned %v", err)
	}

	if !isPassed {
		t.Fatal("DialCtxFunc not passed")
	}
}

func TestPoolGetConn_DialCtx_CanceledCtx(t *testing.T) {
	addr, err := DefaultServerAddr()
	if err != nil {
		t.Fatalf("DefaultServerAddr returned %v", err)
	}

	p := &Pool{
		dialCtxFn: func(ctx context.Context) (connWithCtx, error) { return dialCtx(ctx, "tcp", addr) },
	}
	defer p.Close()

	ctx, cancel := context.WithCancel(baseCtx())
	cancel()

	if _, err := p.GetConnWithCtx(ctx); err == nil {
		t.Fatalf("GetConn returned nil, expect error")
	}
}

func TestWaitPoolGetCanceledContext(t *testing.T) {
	for _, tc := range []struct {
		name string
		idle bool
	}{
		{"pool full", false},
		{"idle connection", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := poolDialer{t: t}
			p := &Pool{MaxIdle: 1, MaxActive: 1, Wait: true, dialFn: d.dial}
			defer p.Close()

			conn, err := p.GetConnWithCtx(t.Context())
			require.NoError(t, err)
			t.Cleanup(conn.Close)
			if tc.idle {
				conn.Close()
			}

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err = p.GetConnWithCtx(ctx)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestWaitPoolGetAfterClose(t *testing.T) {
	p := &Pool{MaxIdle: 1, MaxActive: 1, Wait: true}
	require.NoError(t, p.Close())
	_, err := p.GetConnWithCtx(t.Context())
	require.ErrorIs(t, err, errPoolClosed)
}
