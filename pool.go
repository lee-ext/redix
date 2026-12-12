// Copyright 2012, 2014 Gary Burd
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
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
)

var _NowFunc = time.Now // for testing

// ErrPoolExhausted reports that a non-waiting pool has reached MaxActive.
var ErrPoolExhausted = errors.New("redix: connection pool exhausted")

var (
	_ErrConnClosed = errors.New("redix: connection closed")
	_ErrPoolClosed = errors.New("redix: get on closed pool")
)

// Pool executes commands and lends connections for stateful operations.
// Configure the pool before sharing it across goroutines.
// Concurrent use is safe.
type Pool struct {
	// dialCtxFn creates a connection in the configured initial state.
	dialCtxFn func(ctx context.Context) (connWithCtx, error)

	// TestOnBorrow is an optional application supplied function for checking
	// the health of an idle connection before the connection is used again by
	// the application. Argument lastUsed is the time when the connection was returned
	// to the pool. If the function returns an error, then the connection is
	// closed. Do not retain or close c.
	TestOnBorrow func(c Conn, lastUsed time.Time) error

	// TestOnBorrowCtx is an optional application supplied function
	// for checking the health of an idle connection with the given context
	// before the connection is used again by the application.
	// Argument lastUsed is the time when the connection was returned
	// to the pool. If the function returns an error, then the connection is
	// closed. Do not retain or close c.
	TestOnBorrowCtx func(ctx context.Context, c Conn, lastUsed time.Time) error

	// Maximum number of idle connections in the pool.
	MaxIdle int

	// Maximum number of connections allocated by the pool at a given time.
	// When zero, there is no limit on the number of connections in the pool.
	MaxActive int

	// Close connections after remaining idle for this duration. If the value
	// is zero, then idle connections are not closed. Applications should set
	// the timeout to a value less than the server's timeout.
	IdleTimeout time.Duration

	// If Wait is true and the pool is at the MaxActive limit, borrowing waits
	// until a connection is available.
	Wait bool

	// Close connections older than this duration. If the value is zero, then
	// the pool does not close connections based on age.
	MaxConnLifetime time.Duration

	mu           sync.Mutex    // mu protects the following fields
	closed       bool          // set to true when the pool is closed.
	active       int           // the number of open connections in the pool
	initOnce     sync.Once     // the init ch once func
	ch           chan struct{} // limits open connections when p.Wait is true
	idle         idleList      // idle connections
	waitCount    int64         // total number of connections waited for.
	waitDuration time.Duration // total time waited for new connections.
}

// DialPool opens a pool and verifies that it can connect to the server.
// MaxIdle defaults to four times GOMAXPROCS, capped at 32. Connections are
// opened on demand and expire after one minute of inactivity.
func DialPool(network, address string, options ...DialOption) (*Pool, error) {
	pool := newDialPool(network, address, options...)
	conn, err := pool.acquire(baseCtx())
	if err == nil {
		err = conn.close()
	}
	if err != nil {
		_ = pool.Close()
		return nil, err
	}
	return pool, nil
}

func newDialPool(network, address string, options ...DialOption) *Pool {
	options = slices.Clone(options)
	return &Pool{
		MaxIdle:     min(4*runtime.GOMAXPROCS(0), 32),
		IdleTimeout: time.Minute,
		dialCtxFn: func(ctx context.Context) (connWithCtx, error) {
			return dialCtx(ctx, network, address, options...)
		},
	}
}

// GetConn borrows a connection. Close it after use to return it to the pool.
func (p *Pool) GetConn() (Conn, error) {
	return p.GetConnWithCtx(baseCtx())
}

// GetConnWithCtx borrows a connection using ctx to wait or dial. Close it after use.
func (p *Pool) GetConnWithCtx(ctx context.Context) (Conn, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		// Keep failed handles usable for Err and Close without storing an
		// extra error interface on every successful borrow.
		return &activeConn{pc: &poolConn{c: errorConn{err}}}, err
	}
	// A caller may keep a closed Conn. Give it a separate handle so an old
	// reference can never reach the next borrower of this socket.
	handle := *conn
	*conn = activeConn{}
	return &handle, nil
}

func (p *Pool) connForExec(ctx context.Context) (Conn, bool, error) {
	if p == nil {
		return nil, false, _ErrNoConn
	}
	conn, err := p.acquire(ctx)
	return conn, true, err
}

func (p *Pool) acquire(ctx context.Context) (*activeConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := p.borrow(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func (p *Pool) borrow(ctx context.Context) (*activeConn, error) {
	// Wait until there is a vacant connection in the pool.
	waited, err := p.waitVacantConn(ctx)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()

	if waited > 0 {
		p.waitCount++
		p.waitDuration += waited
	}

	// Prune stale connections at the back of the idle list.
	if p.IdleTimeout > 0 {
		n := p.idle.count
		for i := 0; i < n && p.idle.back != nil && p.idle.back.t.Add(p.IdleTimeout).Before(_NowFunc()); i++ {
			pc := p.idle.back
			p.idle.popBack()
			p.mu.Unlock()
			reportErr(pc.c.Close())
			debugDiscard(ctx, "idle_timeout")
			p.mu.Lock()
			p.active--
		}
	}

	// Get idle connection from the front of idle list.
	for p.idle.front != nil {
		pc := p.idle.front
		p.idle.popFront()
		p.mu.Unlock()
		ac := &pc.handle
		*ac = activeConn{pc: pc}
		switch {
		case p.MaxConnLifetime != 0 && _NowFunc().Sub(pc.created) >= p.MaxConnLifetime:
			debugDiscard(ctx, "max_lifetime")
		case p.TestOnBorrow != nil && p.TestOnBorrow(ac, pc.t) != nil,
			p.TestOnBorrowCtx != nil && p.TestOnBorrowCtx(ctx, ac, pc.t) != nil,
			pc.c.Err() != nil:
			debugDiscard(ctx, "health_check")
		default:
			ac.p = p
			return ac, nil
		}
		reportErr(pc.c.Close())
		p.mu.Lock()
		p.active--
	}

	// Check for pool closed before dialing a new connection.
	if p.closed {
		p.mu.Unlock()
		return nil, _ErrPoolClosed
	}

	// Handle limit for p.Wait == false.
	if !p.Wait && p.MaxActive > 0 && p.active >= p.MaxActive {
		p.mu.Unlock()
		return nil, ErrPoolExhausted
	}

	p.active++
	p.mu.Unlock()
	var c connWithCtx
	if p.dialCtxFn == nil {
		err = errors.New("redix: pool has no dial function")
	} else {
		c, err = p.dialCtxFn(ctx)
	}
	if err != nil {
		p.mu.Lock()
		p.active--
		if p.ch != nil && !p.closed {
			p.ch <- struct{}{}
		}
		p.mu.Unlock()
		return nil, err
	}
	pc := &poolConn{c: c, created: _NowFunc()}
	if err := c.Err(); err != nil {
		reportErr(p.put(pc, true))
		return nil, err
	}
	pc.handle = activeConn{p: p, pc: pc}
	return &pc.handle, nil
}

// PoolStats contains pool statistics.
type PoolStats struct {
	// ActiveCount is the number of connections in the pool. The count includes
	// idle connections and connections in use.
	ActiveCount int
	// IdleCount is the number of idle connections in the pool.
	IdleCount int

	// WaitCount is the total number of connections waited for.
	// This value is currently not guaranteed to be 100% accurate.
	WaitCount int64

	// WaitDuration is the total time blocked waiting for a new connection.
	// This value is currently not guaranteed to be 100% accurate.
	WaitDuration time.Duration
}

// Stats returns pool's statistics.
// Example usage with metric libraries can be found in the package documentation.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	stats := PoolStats{
		ActiveCount:  p.active,
		IdleCount:    p.idle.count,
		WaitCount:    p.waitCount,
		WaitDuration: p.waitDuration,
	}
	p.mu.Unlock()

	return stats
}

// ActiveCount returns the number of connections in the pool. The count
// includes idle connections and connections in use.
func (p *Pool) ActiveCount() int {
	p.mu.Lock()
	active := p.active
	p.mu.Unlock()
	return active
}

// IdleCount returns the number of idle connections in the pool.
func (p *Pool) IdleCount() int {
	p.mu.Lock()
	idle := p.idle.count
	p.mu.Unlock()
	return idle
}

// Close releases the pool's resources and reports any socket close errors.
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.active -= p.idle.count
	pc := p.idle.front
	p.idle.count = 0
	p.idle.front, p.idle.back = nil, nil
	if p.ch != nil {
		close(p.ch)
	}
	p.mu.Unlock()
	for ; pc != nil; pc = pc.next {
		reportErr(pc.c.Close())
	}
	return nil
}

func (p *Pool) lazyInit() {
	p.initOnce.Do(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.ch = make(chan struct{}, p.MaxActive)
		if p.closed {
			close(p.ch)
		} else {
			for i := 0; i < p.MaxActive; i++ {
				p.ch <- struct{}{}
			}
		}
	})
}

// waitVacantConn waits for a vacant connection in pool if waiting
// is enabled and pool size is limited, otherwise returns instantly.
// If ctx expires before that, an error is returned.
//
// If there were no vacant connection in the pool right away it returns the time spent waiting
// for that connection to appear in the pool.
func (p *Pool) waitVacantConn(ctx context.Context) (waited time.Duration, err error) {
	if !p.Wait || p.MaxActive <= 0 {
		// No wait or no connection limit.
		return 0, nil
	}

	p.lazyInit()

	// wait indicates if we believe it will block so its not 100% accurate
	// however for stats it should be good enough.
	wait := len(p.ch) == 0
	var start time.Time
	if wait {
		start = time.Now()
	}

	select {
	case _, ok := <-p.ch:
		if !ok {
			return 0, _ErrPoolClosed
		}
		// Additionally check that context hasn't expired while we were waiting,
		// because `select` picks a random `case` if several of them are "ready".
		if err := ctx.Err(); err != nil {
			p.mu.Lock()
			if !p.closed {
				p.ch <- struct{}{}
			}
			p.mu.Unlock()
			return 0, err
		}
	case <-ctx.Done():
		return 0, ctx.Err()
	}

	if wait {
		return time.Since(start), nil
	}
	return 0, nil
}

func (p *Pool) put(pc *poolConn, forceClose bool) error {
	var err error
	var overLimit bool
	p.mu.Lock()
	if !p.closed && !forceClose {
		pc.t = _NowFunc()
		p.idle.pushFront(pc)
		if p.idle.count > p.MaxIdle {
			overLimit = true
			pc = p.idle.back
			p.idle.popBack()
		} else {
			pc = nil
		}
	}

	if pc != nil {
		p.mu.Unlock()
		err = pc.c.Close()
		p.mu.Lock()
		p.active--
	}

	if p.ch != nil && !p.closed {
		p.ch <- struct{}{}
	}
	p.mu.Unlock()
	if overLimit {
		debugDiscard(baseCtx(), "max_idle")
	}
	return err
}

const (
	_ConnWatchState = 1 << iota
	_ConnMultiState
	_ConnSubscribeState
	_ConnShardSubscribeState
	_ConnDiscardState
)

type cmdInfo struct {
	// Set or Clear these states on connection.
	Set, Clear int
}

// lookupCmdInfo describes session state for both Executor validation and
// pool cleanup. Discard sessions whose original settings cannot be restored.
func lookupCmdInfo(cmd string, args ...any) cmdInfo {
	switch strings.ToUpper(cmd) {
	case "WATCH":
		return cmdInfo{Set: _ConnWatchState}
	case "UNWATCH":
		return cmdInfo{Clear: _ConnWatchState}
	case "MULTI":
		return cmdInfo{Set: _ConnMultiState}
	case "EXEC", "DISCARD":
		return cmdInfo{Clear: _ConnWatchState | _ConnMultiState}
	case "PSUBSCRIBE", "SUBSCRIBE":
		return cmdInfo{Set: _ConnSubscribeState}
	case "SSUBSCRIBE":
		return cmdInfo{Set: _ConnShardSubscribeState}
	case "MONITOR", "SELECT", "AUTH", "HELLO", "QUIT", "RESET", "READONLY", "READWRITE", "ASKING":
		return cmdInfo{Set: _ConnDiscardState}
	case "CLIENT":
		if len(args) > 0 && changesClientState(args[0]) {
			return cmdInfo{Set: _ConnDiscardState}
		}
	}
	return cmdInfo{}
}

func changesClientState(arg any) bool {
	var sub string
	switch arg := arg.(type) {
	case string:
		sub = arg
	case []byte:
		sub = string(arg)
	default:
		// A custom Argument is only evaluated when encoding the command.
		return true
	}
	switch strings.ToUpper(sub) {
	case "CACHING", "REPLY", "SETNAME", "SETINFO", "TRACKING", "NO-EVICT", "NO-TOUCH":
		return true
	}
	return false
}

type activeConn struct {
	p     *Pool
	pc    *poolConn
	state int
}

func (ac *activeConn) connForExec(context.Context) (Conn, bool, error) {
	return ac, false, nil
}

func (*activeConn) Bind(...string) error                         { return _ErrNotClusterConn }
func (*activeConn) BindWithCtx(context.Context, ...string) error { return _ErrNotClusterConn }
func (*activeConn) ReadOnly() error                              { return _ErrNotClusterConn }

// abort prevents a partially buffered batch from being flushed on Close.
func (ac *activeConn) abort(err error) {
	if pc := ac.pc; pc != nil {
		if raw, ok := pc.c.(*conn); ok {
			_ = raw.fatal(err)
		} else {
			reportErr(pc.c.Close())
		}
	}
}

func (ac *activeConn) discard() error {
	pc := ac.pc
	if pc == nil {
		return nil
	}
	ac.pc = nil
	return ac.p.put(pc, true)
}

var _ResetSentinel = sync.OnceValue(func() []byte {
	token := make([]byte, 64)
	_, _ = rand.Read(token)
	return token
})

func (ac *activeConn) Close() { reportErr(ac.close()) }

func (ac *activeConn) close() error {
	pc := ac.pc
	if pc == nil || ac.p == nil {
		return nil
	}
	ac.pc = nil

	// The operation that broke the connection already reported its error.
	if pc.c.Err() != nil {
		return ac.p.put(pc, true)
	}
	err := ac.reset(pc.c)
	closeErr := ac.p.put(pc, err != nil || ac.state != 0)
	if err == nil {
		return closeErr
	}
	if closeErr == nil || errors.Is(err, closeErr) {
		return err
	}
	return errors.Join(err, closeErr)
}

func (ac *activeConn) reset(underlying connWithCtx) error {
	var resetCmd string
	if ac.state&_ConnMultiState != 0 {
		resetCmd = "DISCARD"
		ac.state &^= (_ConnMultiState | _ConnWatchState)
	} else if ac.state&_ConnWatchState != 0 {
		resetCmd = "UNWATCH"
		ac.state &^= _ConnWatchState
	}
	if resetCmd != "" {
		if err := underlying.Send(resetCmd); err != nil {
			return err
		}
	}
	if ac.state&_ConnSubscribeState != 0 {
		for _, cmd := range []string{"UNSUBSCRIBE", "PUNSUBSCRIBE"} {
			if err := underlying.Send(cmd); err != nil {
				return err
			}
		}
	}
	if ac.state&_ConnShardSubscribeState != 0 {
		if err := underlying.Send("SUNSUBSCRIBE"); err != nil {
			return err
		}
	}
	const subscriptionStates = _ConnSubscribeState | _ConnShardSubscribeState
	if ac.state&subscriptionStates != 0 {
		// To detect the end of the message stream, ask the server to echo
		// a sentinel value and read until we see that value.
		sentinel := _ResetSentinel()
		if err := underlying.Send("ECHO", sentinel); err != nil {
			return err
		}
		if err := underlying.Flush(); err != nil {
			return err
		}
		for {
			p, err := underlying.Receive()
			if err != nil {
				return err
			}
			if value, err := p.toBytesView(); err == nil && bytes.Equal(value, sentinel) {
				ac.state &^= subscriptionStates
				break
			}
		}
	}
	// The reset command follows any pending replies left by the borrower.
	if raw, ok := underlying.(*conn); ok {
		return raw.drainReplies(resetCmd != "")
	}
	reply, err := underlying.Do("")
	if err != nil {
		return err
	}
	if resetCmd != "" {
		replies, err := reply.asArray()
		if err != nil {
			return err
		}
		if last, ok := replies.Get(replies.Len() - 1); ok {
			return last.serverError()
		}
	}
	return nil
}

func (ac *activeConn) Err() error {
	if ac.pc == nil {
		return _ErrConnClosed
	}
	return ac.pc.c.Err()
}

func (ac *activeConn) exec(ctx context.Context, cmd string, args ...any) (Value, error) {
	reply, err := ac.do(ctx, cmd, args...)
	if err == nil || isServerError(err) {
		ac.track(cmd, args)
	}
	return reply, err
}

// do also serves internal commands whose state is managed by the cluster.
func (ac *activeConn) do(ctx context.Context, cmd string, args ...any) (Value, error) {
	if ac.pc == nil {
		return Value{}, ac.Err()
	}
	if ctx == nil || ctx == baseCtx() {
		return ac.pc.c.Do(cmd, args...)
	}
	if err := ctx.Err(); err != nil {
		return Value{}, err
	}
	return ac.pc.c.DoCtx(ctx, cmd, args...)
}

func (ac *activeConn) Send(cmd string, args ...any) error {
	if err := checkCmd(cmd); err != nil {
		return err
	}
	return ac.sendWithCtx(baseCtx(), cmd, args...)
}

func (ac *activeConn) sendWithCtx(ctx context.Context, cmd string, args ...any) error {
	pc := ac.pc
	if pc == nil {
		return ac.Err()
	}
	if err := sendConn(pc.c, ctx, cmd, args...); err != nil {
		return err
	}
	ac.track(cmd, args)
	return nil
}

func (ac *activeConn) track(cmd string, args []any) {
	ci := lookupCmdInfo(cmd, args...)
	ac.state = (ac.state | ci.Set) &^ ci.Clear
}

func (ac *activeConn) Flush() error {
	return ac.flushWithCtx(baseCtx())
}

func (ac *activeConn) flushWithCtx(ctx context.Context) error {
	pc := ac.pc
	if pc == nil {
		return ac.Err()
	}
	return flushConn(pc.c, ctx)
}

func (ac *activeConn) Receive() *BaseRes {
	return ac.ReceiveWithCtx(baseCtx())
}

func (ac *activeConn) ReceiveWithCtx(ctx context.Context) *BaseRes {
	return receivedRes(ac.receiveWithCtx(ctx))
}

func (ac *activeConn) receiveWithCtx(ctx context.Context) (Value, error) {
	if ac.pc == nil {
		return Value{}, ac.Err()
	}
	return receiveConn(ac.pc.c, ctx)
}

type errorConn struct{ err error }

func (ec errorConn) Do(string, ...any) (Value, error) { return Value{}, ec.err }
func (ec errorConn) DoCtx(context.Context, string, ...any) (Value, error) {
	return Value{}, ec.err
}
func (ec errorConn) Send(string, ...any) error                 { return ec.err }
func (ec errorConn) Err() error                                { return ec.err }
func (ec errorConn) Close() error                              { return nil }
func (ec errorConn) Flush() error                              { return ec.err }
func (ec errorConn) Receive() (Value, error)                   { return Value{}, ec.err }
func (ec errorConn) ReceiveCtx(context.Context) (Value, error) { return Value{}, ec.err }

type idleList struct {
	count       int
	front, back *poolConn
}

type poolConn struct {
	c          connWithCtx
	handle     activeConn // Exclusive to the current internal borrower until Close.
	t          time.Time
	created    time.Time
	next, prev *poolConn
}

func (l *idleList) pushFront(pc *poolConn) {
	pc.next = l.front
	pc.prev = nil
	if l.count == 0 {
		l.back = pc
	} else {
		l.front.prev = pc
	}
	l.front = pc
	l.count++
}

func (l *idleList) popFront() {
	pc := l.front
	l.count--
	if l.count == 0 {
		l.front, l.back = nil, nil
	} else {
		pc.next.prev = nil
		l.front = pc.next
	}
	pc.next, pc.prev = nil, nil
}

func (l *idleList) popBack() {
	pc := l.back
	l.count--
	if l.count == 0 {
		l.front, l.back = nil, nil
	} else {
		pc.prev.next = nil
		l.back = pc.prev
	}
	pc.next, pc.prev = nil, nil
}
