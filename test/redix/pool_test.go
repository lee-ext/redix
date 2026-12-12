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
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lee-ext/redix/test/check"
)

const (
	_TestGoRoutines = 10
)

type _PoolTestConn struct {
	d   *_PoolDialer
	err error
	_ConnWithCtx
}

func (c *_PoolTestConn) Close() error {
	c.d.mu.Lock()
	c.d.open -= 1
	c.d.mu.Unlock()
	return c._ConnWithCtx.Close()
}

func (c *_PoolTestConn) Err() error { return c.err }

func (c *_PoolTestConn) doCommand(ctx context.Context, q _Command) (Value, error) {
	if q.cmd == "ERR" {
		c.err = q.args[0].(error)
		q = rawCommand("PING")
	}
	if q.cmd != "" {
		c.d.commands = append(c.d.commands, q.cmd)
	}
	return c._ConnWithCtx.doCommand(ctx, q)
}

func (c *_PoolTestConn) sendWithCtx(ctx context.Context, q _Command) error {
	c.d.commands = append(c.d.commands, q.cmd)
	return c._ConnWithCtx.sendWithCtx(ctx, q)
}

func (c *_PoolTestConn) Do(cmd string, args ...any) (Value, error) {
	return c.doCommand(baseCtx(), rawCommand(cmd, args...))
}

func (c *_PoolTestConn) DoWithCtx(ctx context.Context, cmd string, args ...any) (Value, error) {
	return c.doCommand(ctx, rawCommand(cmd, args...))
}

func (c *_PoolTestConn) Send(cmd string, args ...any) error {
	c.d.commands = append(c.d.commands, cmd)
	return c._ConnWithCtx.Send(cmd, args...)
}

type _PoolDialer struct {
	mu       sync.Mutex
	t        *testing.T
	dialed   int
	open     int
	commands []string
	dialErr  error
}

func (d *_PoolDialer) dialWithCtx(ctx context.Context) (_ConnWithCtx, error) {
	d.mu.Lock()
	d.dialed += 1
	dialErr := d.dialErr
	d.mu.Unlock()
	if dialErr != nil {
		return nil, d.dialErr
	}
	c, err := DialDefaultServerWithCtx(ctx)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.open += 1
	d.mu.Unlock()
	return &_PoolTestConn{d: d, _ConnWithCtx: c}, nil
}

func TestPoolPipeline(t *testing.T) {
	d := _PoolDialer{t: t}
	pool := &Pool{MaxIdle: 1, MaxActive: 1, dialFunc: d.dialWithCtx}
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	conn := getPoolConn(pool)
	t.Cleanup(conn.Close)

	check.Require.NoError(t, conn.Send("ECHO", "42"))
	check.Require.NoError(t, conn.Send("ECHO"))
	check.Require.NoError(t, conn.Send("ECHO", "tail"))
	check.Require.NoError(t, conn.Send("EVAL", "return nil", 0))
	check.Require.NoError(t, conn.Flush())
	number, commandError, tail, missing := conn.Receive(), conn.Receive(), conn.Receive(), conn.Receive()
	d.check("after pipeline", pool, 1, 1, 1)

	value, present, err := number.Get[int64]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, int64(42), value)
	_, _, err = commandError.Get[string]()
	check.Require.ErrorContains(t, err, "wrong number of arguments")
	last, present, err := tail.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "tail", last)
	empty, present, err := missing.Get[string]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Equal(t, 0, len(empty))
	fields, err := missing.GetMapFlat[string, string]()
	check.Require.NoError(t, err)
	check.Require.Zero(t, len(fields))

	check.Require.NoError(t, conn.Send("ECHO", "unread"))
	check.Require.NoError(t, conn.Flush())
	conn.Close()
	d.check("after returning connection with unread reply", pool, 1, 1, 0)

	reply, err := cmdOnBorrowed(getPoolConn(pool), "ECHO", "next")
	check.Require.NoError(t, err)
	next, err := stringReply(reply)
	check.Require.NoError(t, err)
	check.Require.Equal(t, "next", next)
	d.check("after reusing the connection", pool, 1, 1, 0)
}

func TestPoolGetConn(t *testing.T) {
	res := Cmd.Raw("PING").Exec(nil)
	check.Require.ErrorIs(t, res.Err(), _ErrNoConn)

	d := _PoolDialer{t: t}
	pool := &Pool{MaxIdle: 1, MaxActive: 1, dialFunc: d.dialWithCtx}
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })

	conn := getPoolConn(pool)
	t.Cleanup(conn.Close)
	check.Require.NoError(t, conn.Err())
	result := Cmd.Raw("ECHO", "borrowed").Exec(conn)
	check.Require.Equal(t, []string{"ECHO"}, d.commands)
	check.Require.NoError(t, result.Err())

	exhausted := getPoolConn(pool)
	check.Require.ErrorIs(t, exhausted.Err(), ErrPoolExhausted)
	pingRes := Cmd.Raw("PING").Exec(exhausted)
	_, _, err := pingRes.Get[string]()
	check.Require.ErrorIs(t, err, ErrPoolExhausted)
	check.Require.ErrorIs(t, exhausted.Send("PING"), ErrPoolExhausted)
	check.Require.ErrorIs(t, exhausted.Flush(), ErrPoolExhausted)
	_, _, err = exhausted.Receive().Get[string]()
	check.Require.ErrorIs(t, err, ErrPoolExhausted)

	_, err = PubSub.Subscribe(exhausted, "events")
	check.Require.ErrorIs(t, err, ErrPoolExhausted)
	_, err = Stream.Add(exhausted, "events", "*", "user_id", 42)
	check.Require.ErrorIs(t, err, ErrPoolExhausted)

	conn.Close()
	check.Require.Error(t, conn.Err())

	value, present, err := result.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "borrowed", value)
	check.Require.Equal(t, []string{"ECHO"}, d.commands)

	next, err := pool.GetConn()
	check.Require.NoError(t, err)
	t.Cleanup(next.Close)
	// The previous handle must stay closed when its socket is borrowed again.
	check.Require.ErrorIs(t, conn.Err(), _ErrConnClosed)
	conn.Close()
	check.Require.Zero(t, pool.IdleCount())
	check.Require.NoError(t, next.Send("PING"))
	check.Require.NoError(t, next.Flush())
	pong, present, err := next.Receive().Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "PONG", pong)
	next.Close()
	d.check("after returning both query connections", pool, 1, 1, 0)
}

func TestPoolRejectsUnusableDial(t *testing.T) {
	wantErr := errors.New("connection unusable")
	pool := &Pool{
		MaxActive: 1,
		Wait:      true,
		dialFunc:  func(context.Context) (_ConnWithCtx, error) { return _ErrorConn{wantErr}, nil },
	}
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	query, err := pool.GetConnWithCtx(ctx)
	check.Require.ErrorIs(t, err, wantErr)
	check.Require.ErrorIs(t, query.Err(), wantErr)
	check.Require.Zero(t, pool.ActiveCount())

	pool.dialFunc = func(context.Context) (_ConnWithCtx, error) { return newConn(&_TestConn{}, RESP2, 0, 0), nil }
	query, err = pool.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	query.Close()
}

func TestPoolContextualConnections(t *testing.T) {
	pool := &Pool{
		MaxIdle:  3,
		dialFunc: func(context.Context) (_ConnWithCtx, error) { return newConn(&_TestConn{}, RESP2, 0, 0), nil },
	}
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cmd, err := pool.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	t.Cleanup(cmd.Close)
	cancel()
	getRes := Cmd.Get("key").ExecWithCtx(ctx, cmd)
	_, _, err = getRes.Get[string]()
	check.Require.ErrorIs(t, err, context.Canceled)
	check.Require.ErrorIs(t, cmd.ReceiveWithCtx(ctx).Err(), context.Canceled)
	_, err = PubSub.SubscribeWithCtx(ctx, cmd, "events")
	check.Require.ErrorIs(t, err, context.Canceled)
	_, err = Stream.ReadWithCtx(ctx, cmd, 1, 0, StreamCursor{Key: "events", ID: "0"}).Receive()
	check.Require.ErrorIs(t, err, context.Canceled)
	check.Require.NoError(t, cmd.Err())

	cmd.Close()
	_, err = pool.GetConnWithCtx(ctx)
	check.Require.ErrorIs(t, err, context.Canceled)
	check.Require.Equal(t, 1, pool.IdleCount())
}

func TestPoolCloseUnblocksBorrow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := &Pool{
			MaxActive: 1,
			Wait:      true,
			dialFunc:  func(context.Context) (_ConnWithCtx, error) { return newConn(&_TestConn{}, RESP2, 0, 0), nil },
		}
		query := getPoolConn(pool)
		defer query.Close()
		check.Require.NoError(t, query.Err())

		result := make(chan error, 1)
		go func() {
			_, err := pool.GetConnWithCtx(t.Context())
			result <- err
		}()
		synctest.Wait()
		check.Require.NoError(t, pool.Close())
		check.Require.ErrorIs(t, <-result, _ErrPoolClosed)
	})
}

func (d *_PoolDialer) check(msg string, p *Pool, dialed, open, inuse int) {
	d.t.Helper()
	d.checkAll(msg, p, dialed, open, inuse, 0, 0)
}

func (d *_PoolDialer) checkAll(msg string, p *Pool, dialed, open, inuse int, waitCountMax int64, waitDurationMax time.Duration) {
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
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:  2,
		dialFunc: d.dialWithCtx,
	}

	for i := 0; i < 10; i++ {
		c1 := getPoolConn(p)
		_, err := c1.exec(baseCtx(), rawCommand("PING"))
		check.Require.NoError(t, err)
		c2 := getPoolConn(p)
		_, err = c2.exec(baseCtx(), rawCommand("PING"))
		check.Require.NoError(t, err)
		check.Require.NoError(t, c1.(*_ActiveConn).close())
		check.Require.NoError(t, c2.(*_ActiveConn).close())
	}

	d.check("before close", p, 2, 2, 0)
	p.Close()
	d.check("after close", p, 2, 0, 0)
}

func TestPoolSelectDoesNotLeakDatabase(t *testing.T) {
	addr, err := DefaultServerAddr()
	check.Require.NoError(t, err)
	pool, err := DialPool("tcp", addr, DialDatabase(2))
	check.Require.NoError(t, err)
	defer pool.Close()

	for _, buffered := range []bool{false, true} {
		conn, err := pool.GetConn()
		check.Require.NoError(t, err)
		key := fmt.Sprintf("redix:test:pool-select:%t", buffered)
		if buffered {
			check.Require.NoError(t, conn.Send("SELECT", 1))
			check.Require.NoError(t, conn.Send("SET", key, "db1"))
		} else {
			selectRes := Cmd.Raw("SELECT", 1).Exec(conn)
			check.Require.NoError(t, selectRes.Err())
			setRes := Cmd.Raw("SET", key, "db1").Exec(conn)
			check.Require.NoError(t, setRes.Err())
		}
		conn.Close()
		check.Require.Zero(t, pool.IdleCount())

		next, err := pool.GetConn()
		check.Require.NoError(t, err)
		res := Cmd.Get(key).Exec(next)
		next.Close()
		_, present, err := res.Get[string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, false, present)
	}
	db, err := DialPool("tcp", addr, DialDatabase(1))
	check.Require.NoError(t, err)
	defer db.Close()
	res := Cmd.Get("redix:test:pool-select:true").Exec(db)
	got, present, err := res.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "db1", got)
}

func TestPoolDiscardsRenamedClient(t *testing.T) {
	addr, err := DefaultServerAddr()
	check.Require.NoError(t, err)
	pool, err := DialPool("tcp", addr, DialClientName("initial"))
	check.Require.NoError(t, err)
	defer pool.Close()

	conn, err := pool.GetConn()
	check.Require.NoError(t, err)
	changed := Cmd.Raw("CLIENT", []byte("setname"), "changed").Exec(conn)
	conn.Close()
	check.Require.NoError(t, changed.Err())
	check.Require.Zero(t, pool.ActiveCount())

	res := Cmd.Raw("CLIENT", "GETNAME").Exec(pool)
	name, _, err := res.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "initial", name)
}

func TestPoolDrainsPendingRepliesBeforeReset(t *testing.T) {
	const push = "|0\r\n>2\r\n+invalidate\r\n*1\r\n+key\r\n"
	body := strings.Repeat("x", 3*_RESPBlockSize)
	first := fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)
	for _, tc := range []struct {
		name     string
		protocol Protocol
		push     string
		reset    string
		wantErr  error
	}{
		{"RESP2", RESP2, "", "+OK\r\n", nil},
		{"RESP3 with attributed push", RESP3, push, "+OK\r\n", nil},
		{"reset error", RESP3, push, "-ERR reset failed\r\n", Error("ERR reset failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := first + tc.push + "-ERR previous command\r\n" + tc.reset + "+PONG\r\n"
			raw := newConn(&_TestConn{Reader: strings.NewReader(wire), Writer: io.Discard}, tc.protocol, 0, 0)
			defer raw.Close()
			check.Require.NoError(t, raw.Send("GET", "key"))
			check.Require.NoError(t, raw.Send("GET", "other"))
			active := _ActiveConn{state: _ConnWatchState}
			err := active.reset(raw)
			check.Require.ErrorIs(t, err, tc.wantErr)
			reply, err := raw.Do("PING")
			check.Require.NoError(t, err)
			check.Require.Equal(t, _PongData, reply)
		})
	}
}

func TestPoolMaxIdle(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:  2,
		dialFunc: d.dialWithCtx,
	}
	defer p.Close()

	for i := 0; i < 10; i++ {
		c1 := getPoolConn(p)
		_, err := c1.exec(baseCtx(), rawCommand("PING"))
		check.Require.NoError(t, err)
		c2 := getPoolConn(p)
		_, err = c2.exec(baseCtx(), rawCommand("PING"))
		check.Require.NoError(t, err)
		c3 := getPoolConn(p)
		_, err = c3.exec(baseCtx(), rawCommand("PING"))
		check.Require.NoError(t, err)
		check.Require.NoError(t, c1.(*_ActiveConn).close())
		check.Require.NoError(t, c2.(*_ActiveConn).close())
		check.Require.NoError(t, c3.(*_ActiveConn).close())
	}
	d.check("before close", p, 12, 2, 0)
	p.Close()
	d.check("after close", p, 12, 0, 0)
}

func TestPoolError(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:  2,
		dialFunc: d.dialWithCtx,
	}
	defer p.Close()

	c := getPoolConn(p)
	_, err := c.exec(baseCtx(), rawCommand("ERR", io.EOF))
	check.Require.NoError(t, err)
	if c.Err() == nil {
		t.Errorf("expected c.Err() != nil")
	}
	c.Close()

	c = getPoolConn(p)
	_, err = c.exec(baseCtx(), rawCommand("ERR", io.EOF))
	check.Require.NoError(t, err)
	c.Close()

	d.check(".", p, 2, 0, 0)
}

func TestPoolClose(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:  2,
		dialFunc: d.dialWithCtx,
	}
	defer p.Close()

	c1 := getPoolConn(p)
	_, err := c1.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c2 := getPoolConn(p)
	_, err = c2.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c3 := getPoolConn(p)
	_, err = c3.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)

	c1.Close()
	if _, err := c1.exec(baseCtx(), rawCommand("PING")); err == nil {
		t.Errorf("expected error after connection closed")
	}

	c2.Close()
	c2.Close()

	p.Close()

	d.check("after pool close", p, 3, 1, 1)

	if _, err := c1.exec(baseCtx(), rawCommand("PING")); err == nil {
		t.Errorf("expected error after connection and pool closed")
	}

	c3.Close()

	d.check("after conn close", p, 3, 0, 0)

	c1 = getPoolConn(p)
	if _, err := c1.exec(baseCtx(), rawCommand("PING")); err == nil {
		t.Errorf("expected error after pool closed")
	}
}

func TestPoolClosedConn(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:     2,
		IdleTimeout: 300 * time.Second,
		dialFunc:    d.dialWithCtx,
	}
	defer p.Close()
	c := getPoolConn(p)
	if c.Err() != nil {
		t.Fatal("get failed")
	}
	c.Close()
	if err := c.Err(); err == nil {
		t.Fatal("Err on closed connection did not return error")
	}
	if _, err := c.exec(baseCtx(), rawCommand("PING")); err == nil {
		t.Fatal("Do on closed connection did not return error")
	}
	if err := c.Send("PING"); err == nil {
		t.Fatal("Send on closed connection did not return error")
	}
	if err := c.Flush(); err == nil {
		t.Fatal("Flush on closed connection did not return error")
	}
	if _, err := c.receiveWithCtx(baseCtx()); err == nil {
		t.Fatal("Receive on closed connection did not return error")
	}
}

func TestPoolIdleTimeout(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:     2,
		IdleTimeout: 300 * time.Second,
		dialFunc:    d.dialWithCtx,
	}
	defer p.Close()

	now := time.Now()
	SetNowFunc(func() time.Time { return now })
	defer SetNowFunc(time.Now)

	c := getPoolConn(p)
	_, err := c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	d.check("1", p, 1, 1, 0)

	now = now.Add(p.IdleTimeout + 1)

	c = getPoolConn(p)
	_, err = c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	d.check("2", p, 2, 1, 0)
}

func TestPoolMaxLifetime(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:         2,
		MaxConnLifetime: 300 * time.Second,
		dialFunc:        d.dialWithCtx,
	}
	defer p.Close()

	now := time.Now()
	SetNowFunc(func() time.Time { return now })
	defer SetNowFunc(time.Now)

	c := getPoolConn(p)
	_, err := c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	d.check("1", p, 1, 1, 0)

	now = now.Add(p.MaxConnLifetime + 1)

	c = getPoolConn(p)
	_, err = c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	d.check("2", p, 2, 1, 0)
}

func TestPoolConcurrentSendReceive(t *testing.T) {
	p := &Pool{
		dialFunc: func(ctx context.Context) (_ConnWithCtx, error) { return DialDefaultServerWithCtx(ctx) },
	}
	defer p.Close()

	c := getPoolConn(p)
	done := make(chan error, 1)
	go func() {
		_, err := c.receiveWithCtx(baseCtx())
		done <- err
	}()
	check.Require.NoError(t, c.Send("PING"))
	c.Flush()
	err := <-done
	if err != nil {
		t.Fatalf("Receive() returned error %v", err)
	}
	_, err = c.exec(baseCtx(), rawCommand(""))
	if err != nil {
		t.Fatalf("exec() returned error %v", err)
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
			d := _PoolDialer{t: t}
			p := &Pool{MaxIdle: 2, dialFunc: d.dialWithCtx}
			defer p.Close()

			start := time.Now()
			lastUsed := start
			checks := 0
			checkBorrow := func(ctx context.Context, c Conn, idleSince time.Time) error {
				checks++
				check.Require.True(t, idleSince.After(lastUsed))
				check.Require.False(t, idleSince.After(time.Now()))
				lastUsed = idleSince
				if tc.checkErr != nil {
					return tc.checkErr
				}
				pingRes := Cmd.Raw("PING").ExecWithCtx(ctx, c)
				err := pingRes.Err()
				check.Require.NoError(t, err)
				return err
			}
			if tc.withCtx {
				p.TestOnBorrowWithCtx = func(borrowCtx context.Context, c Conn, idleSince time.Time) error {
					check.Require.Equal(t, ctx, borrowCtx)
					return checkBorrow(borrowCtx, c, idleSince)
				}
			} else {
				p.TestOnBorrow = func(c Conn, idleSince time.Time) error {
					return checkBorrow(baseCtx(), c, idleSince)
				}
			}

			for range 10 {
				conn, err := p.GetConnWithCtx(ctx)
				check.Require.NoError(t, err)
				pingRes := Cmd.Raw("PING").Exec(conn)
				pingErr := pingRes.Err()
				conn.Close()
				check.Require.NoError(t, pingErr)
			}
			check.Require.Equal(t, 9, checks)
			d.check("after repeated borrowing", p, tc.wantDials, 1, 0)
		})
	}

	t.Run("cancel during health check", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		d := _PoolDialer{t: t}
		p := &Pool{MaxIdle: 1, dialFunc: d.dialWithCtx}
		defer p.Close()

		conn, err := p.GetConnWithCtx(ctx)
		check.Require.NoError(t, err)
		conn.Close()

		p.TestOnBorrowWithCtx = func(ctx context.Context, c Conn, _ time.Time) error {
			cancel()
			pingRes := Cmd.Raw("PING").ExecWithCtx(ctx, c)
			err := pingRes.Err()
			check.Require.ErrorIs(t, err, context.Canceled)
			return err
		}
		_, err = p.GetConnWithCtx(ctx)
		check.Require.ErrorIs(t, err, context.Canceled)
		d.check("after canceled borrow", p, 2, 0, 0)
	})
}

func TestPoolMaxActive(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFunc:  d.dialWithCtx,
	}
	defer p.Close()

	c1 := getPoolConn(p)
	_, err := c1.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c2 := getPoolConn(p)
	_, err = c2.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)

	d.check("1", p, 2, 2, 2)

	c3 := getPoolConn(p)
	if _, err := c3.exec(baseCtx(), rawCommand("PING")); err != ErrPoolExhausted {
		t.Errorf("expected pool exhausted")
	}

	c3.Close()
	d.check("2", p, 2, 2, 2)
	c2.Close()
	d.check("3", p, 2, 2, 1)

	c3 = getPoolConn(p)
	if _, err := c3.exec(baseCtx(), rawCommand("PING")); err != nil {
		t.Errorf("expected good channel, err=%v", err)
	}
	c3.Close()

	d.check("4", p, 2, 2, 1)
}

func TestPoolWaitStats(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		Wait:      true,
		MaxIdle:   2,
		MaxActive: 2,
		dialFunc:  d.dialWithCtx,
	}
	defer p.Close()

	c1 := getPoolConn(p)
	_, err := c1.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c2 := getPoolConn(p)
	_, err = c2.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)

	d.checkAll("1", p, 2, 2, 2, 0, 0)

	start := time.Now()
	go func() {
		time.Sleep(time.Millisecond * 100)
		c1.Close()
	}()

	c3 := getPoolConn(p)
	d.checkAll("2", p, 2, 2, 2, 1, time.Since(start))

	if _, err := c3.exec(baseCtx(), rawCommand("PING")); err != nil {
		t.Errorf("expected good channel, err=%v", err)
	}
}

func TestPoolMonitorCleanup(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFunc:  d.dialWithCtx,
	}
	defer p.Close()

	c := getPoolConn(p)
	check.Require.NoError(t, c.Send("MONITOR"))
	c.Close()

	d.check("", p, 1, 0, 0)
}

func TestPoolPubSubCleanup(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFunc:  d.dialWithCtx,
	}
	defer p.Close()

	c := getPoolConn(p)
	check.Require.NoError(t, c.sendWithCtx(baseCtx(), rawCommand("SUBSCRIBE", "x")))
	c.Close()

	want := []string{"SUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "ECHO"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p)
	check.Require.NoError(t, c.sendWithCtx(baseCtx(), rawCommand("PSUBSCRIBE", "x*")))
	c.Close()

	want = []string{"PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "ECHO"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil
}

func TestPoolTransactionCleanup(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   2,
		MaxActive: 2,
		dialFunc:  d.dialWithCtx,
	}
	defer p.Close()

	c := getPoolConn(p)
	_, err := c.exec(baseCtx(), rawCommand("WATCH", "key"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	want := []string{"WATCH", "PING", "UNWATCH"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p)
	_, err = c.exec(baseCtx(), rawCommand("WATCH", "key"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("UNWATCH"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "UNWATCH", "PING"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p)
	_, err = c.exec(baseCtx(), rawCommand("WATCH", "key"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("MULTI"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "MULTI", "PING", "DISCARD"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p)
	_, err = c.exec(baseCtx(), rawCommand("WATCH", "key"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("MULTI"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("DISCARD"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "MULTI", "DISCARD", "PING"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil

	c = getPoolConn(p)
	_, err = c.exec(baseCtx(), rawCommand("WATCH", "key"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("MULTI"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("EXEC"))
	check.Require.NoError(t, err)
	_, err = c.exec(baseCtx(), rawCommand("PING"))
	check.Require.NoError(t, err)
	c.Close()

	want = []string{"WATCH", "MULTI", "EXEC", "PING"}
	if !reflect.DeepEqual(d.commands, want) {
		t.Errorf("got commands %v, want %v", d.commands, want)
	}
	d.commands = nil
}

func TestRejectedTransactionCleanup(t *testing.T) {
	addr, err := DefaultServerAddr()
	check.Require.NoError(t, err)
	for _, tc := range []struct {
		start CmdRaw
		end   string
	}{
		{Cmd.Raw("WATCH", "key"), "UNWATCH"},
		{Cmd.Raw("MULTI"), "DISCARD"},
		{Cmd.Raw("MULTI"), "EXEC"},
	} {
		for _, mode := range []string{"direct", "pipeline", "unread", "drain", "next command"} {
			t.Run(tc.end+"/"+mode, func(t *testing.T) {
				p, err := DialPool("tcp", addr, DialPoolLimit(1, false), DialReadTimeout(time.Second))
				check.Require.NoError(t, err)
				defer p.Close()
				conn, err := p.GetConn()
				check.Require.NoError(t, err)
				defer conn.Close()
				// Invalid arity makes Redis reject the command before it can clear state.
				end := Cmd.Raw(tc.end, "unexpected")
				switch mode {
				case "direct":
					begin := tc.start.Exec(conn)
					check.Require.NoError(t, begin.Err())
					res := end.Exec(conn)
					check.Require.Error(t, res.Err())
				case "pipeline", "unread":
					recv, err := Pipe.Batch(tc.start, end).Send(conn)
					check.Require.NoError(t, err)
					if mode == "pipeline" {
						check.Require.NoError(t, recv.Receive().Err())
						check.Require.Error(t, recv.Receive().Err())
					}
				case "drain", "next command":
					check.Require.NoError(t, tc.start.Send(conn))
					check.Require.NoError(t, end.Send(conn))
					if mode == "drain" {
						res := Cmd.Raw("").Exec(conn)
						check.Require.NoError(t, res.Err())
					} else {
						check.Require.Error(t, Cmd.Ping().Exec(conn).Err())
					}
				}
				conn.Close()
				check.Require.Zero(t, p.ActiveCount())
				pong := Cmd.Ping().Exec(p)
				text, _, err := pong.Get[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, "PONG", text)
			})
		}
	}
}

func TestBufferedCleanupTracksOnlyCommandReplies(t *testing.T) {
	const wire = "%1\r\n+proto\r\n:3\r\n" +
		"+OK\r\n>2\r\n+invalidate\r\n*0\r\n-ERR unrelated\r\n+OK\r\n+OK\r\n+OK\r\n+PONG\r\n"
	p, err := DialPool("tcp", "", dialTestConn(wire, io.Discard))
	check.Require.NoError(t, err)
	defer p.Close()
	conn, err := p.GetConn()
	check.Require.NoError(t, err)
	recv, err := Pipe.Batch(Cmd.Watch("k"), Cmd.Raw("INVALID"), Cmd.Unwatch(), Cmd.Multi(), Cmd.Discard()).Send(conn)
	check.Require.NoError(t, err)
	check.Require.NoError(t, recv.Receive().Err())
	check.Require.ErrorIs(t, recv.Receive().Err(), Error("ERR unrelated"))
	check.Require.NoError(t, recv.Receive().Err())
	conn.Close() // The second cleanup is still pending.
	check.Require.Equal(t, 1, p.IdleCount())
	check.Require.NoError(t, Cmd.Ping().Exec(p).Err())
}

func TestDialPoolLimit(t *testing.T) {
	_, err := DialPool("tcp", "", DialPoolLimit(-1, true))
	check.Require.ErrorContains(t, err, "negative pool limit")
	opts := []DialOption{DialPoolLimit(1, false), DialProtocol(RESP2), dialTestConn("", io.Discard)}
	p, err := DialPool("tcp", "", opts...)
	check.Require.NoError(t, err)
	defer p.Close()
	conn, err := p.GetConn()
	check.Require.NoError(t, err)
	defer conn.Close()
	check.Require.ErrorIs(t, Cmd.Ping().Exec(p).Err(), ErrPoolExhausted)

	cluster := &Cluster{DialOptions: opts}
	defer cluster.Close()
	cluster.mapping[Slot("key")] = []string{"a"}
	cluster.masters = map[string]bool{"a": true, "b": true}
	bound := getConn(cluster)
	defer bound.Close()
	check.Require.NoError(t, bound.Bind("key"))
	check.Require.ErrorIs(t, Cmd.Get("key").Exec(cluster).Err(), ErrPoolExhausted)
	check.Require.Equal(t, 1, len(cluster.Stats()))
}

func TestDialPoolLimitWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := DialPool("tcp", "", DialPoolLimit(2, true), DialProtocol(RESP2), dialTestConn("", io.Discard))
		check.Require.NoError(t, err)
		defer p.Close()
		// Startup verification must leave the pool configurable until first use.
		p.MaxActive = 1
		conn, err := p.GetConn()
		check.Require.NoError(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err = p.GetConnWithCtx(ctx)
		check.Require.ErrorIs(t, err, context.DeadlineExceeded)
		conn.Close()
		next, err := p.GetConn()
		check.Require.NoError(t, err)
		next.Close()
	})
}

func startGoroutines(p *Pool, cmd string, args ...any) chan error {
	errs := make(chan error, _TestGoRoutines)
	for i := 0; i < cap(errs); i++ {
		go func() {
			c := getPoolConn(p)
			_, err := c.exec(baseCtx(), rawCommand(cmd, args...))
			c.Close()
			errs <- err
		}()
	}

	return errs
}

func TestPoolWait(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFunc:  d.dialWithCtx,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p)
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
	d.checkAll("done", p, 1, 1, 0, _TestGoRoutines, time.Since(start)*_TestGoRoutines)
}

func TestPoolWaitClose(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFunc:  d.dialWithCtx,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p)
	if _, err := c.exec(baseCtx(), rawCommand("PING")); err != nil {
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
	d.checkAll("done", p, 1, 0, 0, _TestGoRoutines, time.Since(start)*_TestGoRoutines)
}

func TestPoolWaitCommandError(t *testing.T) {
	testErr := errors.New("test")
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFunc:  d.dialWithCtx,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p)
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
	d.checkAll("done", p, cap(errs), 0, 0, _TestGoRoutines, time.Since(start)*_TestGoRoutines)
}

func TestPoolWaitDialError(t *testing.T) {
	testErr := errors.New("test")
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   1,
		MaxActive: 1,
		dialFunc:  d.dialWithCtx,
		Wait:      true,
	}
	defer p.Close()

	c := getPoolConn(p)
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
	d.checkAll("done", p, cap(errs), 0, 0, _TestGoRoutines, time.Since(start)*_TestGoRoutines)
}

// Borrowing requires us to iterate over the idle connections, unlock the pool,
// and perform a blocking operation to check the connection still works. If
// TestOnBorrow fails, we must reacquire the lock and continue iteration. This
// test ensures that iteration will work correctly if multiple threads are
// iterating simultaneously.
func TestPoolConcurrentBorrowCheckFailures(t *testing.T) {
	const count = 100

	// First we'll Create a pool where the pilfering of idle connections fails.
	d := _PoolDialer{t: t}
	p := &Pool{
		MaxIdle:   count,
		MaxActive: count,
		dialFunc:  d.dialWithCtx,
		TestOnBorrow: func(Conn, time.Time) error {
			return errors.New("No way back into the real world.")
		},
	}
	defer p.Close()

	// Fill the pool with idle connections.
	conns := make([]Conn, count)
	for i := range conns {
		conns[i] = getPoolConn(p)
	}
	for i := range conns {
		conns[i].Close()
	}

	// Spawn a bunch of goroutines to thrash the pool.
	var wg sync.WaitGroup
	wg.Add(count)
	for i := 0; i < count; i++ {
		go func() {
			c := getPoolConn(p)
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

	p := Pool{dialFunc: func(ctx context.Context) (_ConnWithCtx, error) { return DialDefaultServerWithCtx(ctx) }, MaxIdle: 2}
	c := getPoolConn(&p)
	if err := c.Err(); err != nil {
		b.Fatal(err)
	}
	c.Close()
	defer p.Close()

	for b.Loop() {
		c = getPoolConn(&p)
		c.Close()
	}
}

func BenchmarkPoolGetErr(b *testing.B) {

	p := Pool{dialFunc: func(ctx context.Context) (_ConnWithCtx, error) { return DialDefaultServerWithCtx(ctx) }, MaxIdle: 2}
	c := getPoolConn(&p)
	if err := c.Err(); err != nil {
		b.Fatal(err)
	}
	c.Close()
	defer p.Close()

	for b.Loop() {
		c = getPoolConn(&p)
		if err := c.Err(); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

func BenchmarkPoolGetPing(b *testing.B) {

	p := Pool{dialFunc: func(ctx context.Context) (_ConnWithCtx, error) { return DialDefaultServerWithCtx(ctx) }, MaxIdle: 2}
	c := getPoolConn(&p)
	if err := c.Err(); err != nil {
		b.Fatal(err)
	}
	c.Close()
	defer p.Close()

	for b.Loop() {
		c = getPoolConn(&p)
		if _, err := c.exec(baseCtx(), rawCommand("PING")); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

func TestPoolWaitExpiredContext(t *testing.T) {
	d := _PoolDialer{t: t}
	p := &Pool{MaxIdle: 1, MaxActive: 1, Wait: true, dialFunc: d.dialWithCtx}
	defer p.Close()

	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	_, err := p.GetConnWithCtx(expired)
	check.Require.ErrorIs(t, err, context.DeadlineExceeded)

	conn, err := p.GetConnWithCtx(t.Context())
	check.Require.NoError(t, err)
	conn.Close()
	d.check("after borrowing", p, 1, 1, 0)
}

func TestPoolGetConnUsesDialFuncWithCtx(t *testing.T) {
	var isPassed bool
	f := func(ctx context.Context, network, addr string) (net.Conn, error) {
		isPassed = true
		return &_TestConn{}, nil
	}

	p := &Pool{
		dialFunc: func(ctx context.Context) (_ConnWithCtx, error) {
			return dialWithCtx(ctx, "", "", DialProtocol(RESP2), DialFuncWithCtx(f))
		},
	}
	defer p.Close()

	if _, err := p.GetConn(); err != nil {
		t.Fatalf("GetConn returned %v", err)
	}

	if !isPassed {
		t.Fatal("DialFuncWithCtx not passed")
	}
}

func TestPoolGetConnWithCanceledContext(t *testing.T) {
	addr, err := DefaultServerAddr()
	if err != nil {
		t.Fatalf("DefaultServerAddr returned %v", err)
	}

	p := &Pool{
		dialFunc: func(ctx context.Context) (_ConnWithCtx, error) { return dialWithCtx(ctx, "tcp", addr) },
	}
	defer p.Close()

	ctx, cancel := context.WithCancel(baseCtx())
	cancel()

	if _, err := p.GetConnWithCtx(ctx); err == nil {
		t.Fatalf("GetConnWithCtx returned nil, expect error")
	}
}

func TestPoolWaitGetCanceledContext(t *testing.T) {
	for _, tc := range []struct {
		name string
		idle bool
	}{
		{"pool full", false},
		{"idle connection", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := _PoolDialer{t: t}
			p := &Pool{MaxIdle: 1, MaxActive: 1, Wait: true, dialFunc: d.dialWithCtx}
			defer p.Close()

			conn, err := p.GetConnWithCtx(t.Context())
			check.Require.NoError(t, err)
			t.Cleanup(conn.Close)
			if tc.idle {
				conn.Close()
			}

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err = p.GetConnWithCtx(ctx)
			check.Require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestPoolWaitGetAfterClose(t *testing.T) {
	p := &Pool{MaxIdle: 1, MaxActive: 1, Wait: true}
	check.Require.NoError(t, p.Close())
	_, err := p.GetConnWithCtx(t.Context())
	check.Require.ErrorIs(t, err, _ErrPoolClosed)
}
