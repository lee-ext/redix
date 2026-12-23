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
	"fmt"
	"runtime"
	"sync"
	"time"
)

var _NowFunc = time.Now // for testing

// ErrPoolExhausted reports that a non-waiting pool has reached MaxActive.
var ErrPoolExhausted = errors.New("redix: connection pool exhausted")

var (
	_ErrConnClosed = fmt.Errorf("redix: connection closed: %w", ErrClosed)
	_ErrPoolClosed = fmt.Errorf("redix: get on closed pool: %w", ErrClosed)
)

// Pool executes commands and lends connections for stateful operations.
// Concurrent use is safe.
type Pool struct {
	// dialFunc creates a connection in the configured initial state.
	dialFunc func(ctx context.Context) (_ConnWithCtx, error)

	testOnBorrow    func(ctx context.Context, c Conn, lastUsed time.Time) error
	maxIdle         int
	maxActive       int
	idleTimeout     time.Duration
	wait            bool
	poolWaitTime    time.Duration
	maxRetries      int
	maxConnLifetime time.Duration
	addr            string
	hook            Hook
	log             _ClientLog

	mu           sync.Mutex    // mu protects the following fields
	closed       bool          // set to true when the pool is closed.
	active       int           // the number of open connections in the pool
	initOnce     sync.Once     // the init ch once func
	ch           chan struct{} // limits open connections when p.wait is true
	idle         _IdleList     // idle connections
	waitCount    int64         // total number of connections waited for.
	waitDuration time.Duration // total time waited for new connections.
}

// DialPool opens a pool and verifies that it can connect to the server.
// Defaults: MaxIdle = min(4*GOMAXPROCS, 32), MaxActive = min(16*GOMAXPROCS, 128),
// IdleTimeout = 1m, ConnectTimeout = 5s, ReadTimeout = 3s, WriteTimeout = 3s.
func DialPool(address string, options ...Option) (*Pool, error) {
	return DialPoolWithCtx(baseCtx(), address, options...)
}

// DialPoolWithCtx is like DialPool with a context for the initial connection check.
func DialPoolWithCtx(ctx context.Context, address string, options ...Option) (*Pool, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	pool := newDialPool(address, options...)
	conn, err := pool.acquire(ctx)
	if err == nil {
		err = conn.close()
	}
	if err != nil {
		_ = pool.Close()
		return nil, err
	}
	return pool, nil
}

func newDialPool(address string, options ...Option) *Pool {
	o := buildOptions(options)
	maxIdle := min(4*runtime.GOMAXPROCS(0), 32)
	if o.maxIdleSet {
		maxIdle = o.maxIdle
	}
	maxActive := min(16*runtime.GOMAXPROCS(0), 128)
	if o.maxActiveSet {
		maxActive = o.maxActive
	}
	idleTimeout := time.Minute
	if o.idleTimeoutSet {
		idleTimeout = o.idleTimeout
	}
	wait := true
	if o.waitSet {
		wait = o.wait
	}
	poolWaitTime := o.poolWaitTime
	if poolWaitTime == 0 && wait {
		poolWaitTime = o.dialer.Timeout
	}
	maxRetries := 1
	if o.maxRetriesSet {
		maxRetries = o.maxRetries
	}
	return &Pool{
		maxActive:       maxActive,
		wait:            wait,
		poolWaitTime:    poolWaitTime,
		maxRetries:      maxRetries,
		maxIdle:         maxIdle,
		idleTimeout:     idleTimeout,
		maxConnLifetime: o.maxConnLifetime,
		testOnBorrow:    o.testOnBorrow,
		addr:            address,
		hook:            chainHooks(o.hooks),
		log:             o.log,
		dialFunc: func(ctx context.Context) (_ConnWithCtx, error) {
			return o.dial(ctx, address)
		},
	}
}

// GetConn borrows a connection. Close it after use to return it to the pool.
func (p *Pool) GetConn() (Conn, error) {
	return p.GetConnWithCtx(baseCtx())
}

// GetConnWithCtx borrows a connection using ctx to wait or dial. Close it after use.
func (p *Pool) GetConnWithCtx(ctx context.Context) (Conn, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	conn, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	// A caller may keep a closed Conn. Give it a separate handle so an old
	// reference can never reach the next borrower of this socket.
	handle := *conn
	*conn = _ActiveConn{}
	return &handle, nil
}

func (p *Pool) connForExec(ctx context.Context) (Conn, bool, error) {
	if p == nil {
		return nil, false, ErrNoConn
	}
	conn, err := p.acquire(ctx)
	return conn, true, err
}

func (p *Pool) acquire(ctx context.Context) (*_ActiveConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := p.borrow(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		conn.CloseQuiet()
		return nil, err
	}
	return conn, nil
}

func (p *Pool) borrow(ctx context.Context) (*_ActiveConn, error) {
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
	if p.idleTimeout > 0 {
		n := p.idle.count
		for i := 0; i < n && p.idle.back != nil && p.idle.back.t.Add(p.idleTimeout).Before(_NowFunc()); i++ {
			pc := p.idle.back
			p.idle.popBack()
			p.mu.Unlock()
			p.log.reportErr(pc.c.Close())
			p.log.debugDiscard(ctx, p.addr, "idle_timeout")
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
		*ac = _ActiveConn{pc: pc}
		switch {
		case p.maxConnLifetime != 0 && _NowFunc().Sub(pc.created) >= p.maxConnLifetime:
			p.log.debugDiscard(ctx, p.addr, "max_lifetime")
		case pc.c.Err() != nil || connStale(pc.c):
			p.log.debugDiscard(ctx, p.addr, "stale_conn")
		case p.testOnBorrow != nil && p.testOnBorrow(ctx, ac, pc.t) != nil,
			pc.c.Err() != nil:
			p.log.debugDiscard(ctx, p.addr, "health_check")
		default:
			ac.p = p
			ac.reused = true
			return ac, nil
		}
		p.log.reportErr(pc.c.Close())
		p.mu.Lock()
		p.active--
	}

	// Check for pool closed before dialing a new connection.
	if p.closed {
		p.mu.Unlock()
		return nil, _ErrPoolClosed
	}

	// Handle limit for p.wait == false.
	if !p.wait && p.maxActive > 0 && p.active >= p.maxActive {
		p.mu.Unlock()
		return nil, ErrPoolExhausted
	}

	p.active++
	p.mu.Unlock()
	var c _ConnWithCtx
	if p.dialFunc == nil {
		err = errors.New("redix: pool has no dial function")
	} else {
		c, err = p.dialFunc(ctx)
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
	pc := &_PoolConn{c: c, created: _NowFunc()}
	if err := c.Err(); err != nil {
		p.log.reportErr(p.put(pc, true))
		return nil, err
	}
	pc.handle = _ActiveConn{p: p, pc: pc}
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

// Close releases the pool's idle connections, forwarding any socket close errors
// to WithErrHandler (or the client's logger). Calling Close more than once is a no-op.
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
		p.log.reportErr(pc.c.Close())
	}
	return nil
}

func (p *Pool) lazyInit() {
	p.initOnce.Do(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.ch = make(chan struct{}, p.maxActive)
		if p.closed {
			close(p.ch)
		} else {
			for range p.maxActive {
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
	if !p.wait || p.maxActive <= 0 {
		// No wait or no connection limit.
		return 0, nil
	}

	p.lazyInit()

	// Fast path: acquire without allocating a timer when a slot is available.
	select {
	case _, ok := <-p.ch:
		if !ok {
			return 0, _ErrPoolClosed
		}
		if err := ctx.Err(); err != nil {
			p.mu.Lock()
			if !p.closed {
				p.ch <- struct{}{}
			}
			p.mu.Unlock()
			return 0, err
		}
		return 0, nil
	default:
	}

	start := time.Now()
	var waitCh <-chan time.Time
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && p.poolWaitTime > 0 {
		timer := time.NewTimer(p.poolWaitTime)
		defer timer.Stop()
		waitCh = timer.C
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
	case <-waitCh:
		return 0, ErrPoolExhausted
	case <-ctx.Done():
		return 0, ctx.Err()
	}

	return time.Since(start), nil
}

func (p *Pool) put(pc *_PoolConn, forceClose bool) error {
	var err error
	var overLimit bool
	p.mu.Lock()
	if !p.closed && !forceClose {
		pc.t = _NowFunc()
		p.idle.pushFront(pc)
		if p.idle.count > p.maxIdle {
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
		p.log.debugDiscard(baseCtx(), p.addr, "max_idle")
	}
	return err
}

type _ActiveConn struct {
	p      *Pool
	pc     *_PoolConn
	state  uint8
	reused bool
}

func (ac *_ActiveConn) connForExec(context.Context) (Conn, bool, error) {
	return ac, false, nil
}

func (*_ActiveConn) Bind(...string) error                         { return _ErrNotClusterConn }
func (*_ActiveConn) BindWithCtx(context.Context, ...string) error { return _ErrNotClusterConn }
func (*_ActiveConn) ReadOnly() error                              { return _ErrNotClusterConn }

// abort prevents a partially buffered batch from being flushed on Close.
func (ac *_ActiveConn) abort(err error) {
	if pc := ac.pc; pc != nil {
		if raw, ok := pc.c.(*_Conn); ok {
			_ = raw.fatal(err)
		} else if ac.p != nil {
			ac.p.log.reportErr(pc.c.Close())
		} else {
			(_ClientLog{}).reportErr(pc.c.Close())
		}
	}
}

func (ac *_ActiveConn) discard() error {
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

func (ac *_ActiveConn) Close() error { return ac.close() }
func (ac *_ActiveConn) CloseQuiet() {
	p := ac.p
	if err := ac.close(); err != nil {
		if p != nil {
			p.log.reportErr(err)
		} else {
			(_ClientLog{}).reportErr(err)
		}
	}
}

func (ac *_ActiveConn) close() error {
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
	if raw, ok := pc.c.(*_Conn); ok && raw.failedClear {
		ac.state |= _ConnDiscardState
	}
	closeErr := ac.p.put(pc, err != nil || ac.state != 0)
	if err == nil {
		return closeErr
	}
	if closeErr == nil || errors.Is(err, closeErr) {
		return err
	}
	return errors.Join(err, closeErr)
}

func (ac *_ActiveConn) reset(underlying _ConnWithCtx) error {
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
	if raw, ok := underlying.(*_Conn); ok {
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

func (ac *_ActiveConn) Err() error {
	if ac.pc == nil {
		return _ErrConnClosed
	}
	return ac.pc.c.Err()
}

// checkPending protects operations that must interpret only their own replies.
// A normal Exec also drains earlier replies and can return an earlier error.
func (ac *_ActiveConn) checkPending() error {
	if ac == nil {
		return ErrNoConn
	}
	if err := ac.Err(); err != nil {
		return err
	}
	if raw, ok := ac.pc.c.(*_Conn); ok {
		raw.mu.Lock()
		busy := raw.pending.count != 0 || raw.failedClear
		raw.mu.Unlock()
		if busy {
			return errors.New("redix: connection has pending replies or failed transaction cleanup")
		}
	}
	return nil
}

func (ac *_ActiveConn) exec(ctx context.Context, q _Command) (Value, error) {
	if ac.pc == nil {
		return Value{}, ac.Err()
	}
	if ctx != nil && ctx != baseCtx() {
		if err := ctx.Err(); err != nil {
			return Value{}, err
		}
	}
	var reply Value
	var err error
	if ac.p != nil && ac.p.hook != nil {
		reply, err = ac.execWithHook(ctx, q)
	} else {
		reply, err = ac.pc.c.doCommand(ctx, q)
	}
	if q.info.Set|q.info.Clear != 0 && (err == nil || isServerError(err)) {
		if err != nil && q.info.Clear != 0 {
			// A rejected cleanup may leave WATCH or MULTI active on the server.
			ac.state |= _ConnDiscardState
		}
		ac.track(q.info)
	}
	return reply, err
}

// do serves internal commands whose state is managed by the cluster.
func (ac *_ActiveConn) do(ctx context.Context, cmd string, args ...any) (Value, error) {
	return ac.exec(ctx, _Command{cmd: cmd, args: args})
}

func (ac *_ActiveConn) Send(cmd string, args ...any) error {
	return rawCommand(cmd, args...).Send(ac)
}

func (ac *_ActiveConn) sendWithCtx(ctx context.Context, q _Command) error {
	if ac.pc == nil {
		return ac.Err()
	}
	if err := ac.pc.c.sendWithCtx(ctx, q); err != nil {
		return err
	}
	q.resolveClient()
	ac.track(q.info)
	return nil
}

func (ac *_ActiveConn) track(ci _CmdInfo) {
	ac.state = (ac.state | ci.Set) &^ ci.Clear
}

func (ac *_ActiveConn) Flush() error {
	return ac.flushWithCtx(baseCtx())
}

func (ac *_ActiveConn) flushWithCtx(ctx context.Context) error {
	pc := ac.pc
	if pc == nil {
		return ac.Err()
	}
	return flushConn(ctx, pc.c)
}

func (ac *_ActiveConn) Receive() BaseRes {
	return ac.ReceiveWithCtx(baseCtx())
}

func (ac *_ActiveConn) ReceiveWithCtx(ctx context.Context) BaseRes {
	if ctx == nil {
		ctx = baseCtx()
	}
	reply, err := ac.receiveWithCtx(ctx)
	return newConnBaseRes(ac, reply, err)
}

func (ac *_ActiveConn) receiveWithCtx(ctx context.Context) (Value, error) {
	if ac.pc == nil {
		return Value{}, ac.Err()
	}
	return receiveConn(ctx, ac.pc.c)
}

func connStale(c _ConnWithCtx) bool {
	raw, ok := c.(*_Conn)
	if !ok {
		return false
	}
	return checkConnAlive(raw.conn) != nil
}

type _IdleList struct {
	count       int
	front, back *_PoolConn
}

type _PoolConn struct {
	c          _ConnWithCtx
	handle     _ActiveConn // Exclusive to the current internal borrower until Close.
	readOnly   bool        // True when READONLY mode is active on this socket.
	t          time.Time
	created    time.Time
	next, prev *_PoolConn
}

func (l *_IdleList) pushFront(pc *_PoolConn) {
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

func (l *_IdleList) popFront() {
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

func (l *_IdleList) popBack() {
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
