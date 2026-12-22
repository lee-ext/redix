// Copyright 2012 Gary Burd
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
	"bufio"
	"context"
	"errors"
	"math"
	"net"
	"strconv"
	"sync"
	"time"
)

// Executor runs a command on a Pool, Cluster, or borrowed Conn.
// A Pool or Cluster borrows and returns a connection for each execution,
// including a whole Tx.Batch. Use a Conn for manual transactions and commands
// that change session state.
type Executor interface {
	// release is true when the execution owns the connection.
	connForExec(ctx context.Context) (conn Conn, release bool, err error)
}

// Conn is a borrowed connection. Close it after use.
// Keep one owner for commands, transactions and pipelines. A Pub/Sub
// reader may run alongside one writer. Close only after both have stopped.
type Conn interface {
	Executor
	// Close drains pending replies, returns the connection to its pool,
	// and reports any cleanup error.
	Close() error
	// CloseQuiet is like Close, forwarding any cleanup error to WithErrHandler
	// (or the client's logger by default). Convenient for defer conn.CloseQuiet().
	CloseQuiet()
	// Err reports why the connection is unusable.
	Err() error
	// Send buffers a command. Flush sends all buffered commands.
	Send(cmd string, args ...any) error
	Flush() error
	// Receive reads the next reply for typed decoding.
	Receive() BaseRes
	ReceiveWithCtx(ctx context.Context) BaseRes

	// Bind selects a cluster node for a pipeline or transaction.
	Bind(keys ...string) error
	BindWithCtx(ctx context.Context, keys ...string) error
	// ReadOnly enables replica routing before binding a cluster connection.
	ReadOnly() error

	exec(ctx context.Context, cmd _Command) (Value, error)
	_ConnWriterWithCtx
	receiveWithCtx(ctx context.Context) (Value, error)
	abort(err error)
}

var (
	_ErrPubSubCmd      = errors.New("redix: use PubSub for subscription commands")
	_ErrNotClusterConn = errors.New("redix: not a cluster connection")
)

// _Conn is the low-level implementation of connection
type _Conn struct {
	protocol Protocol
	log      _ClientLog

	// Shared
	mu      sync.Mutex
	pending _PendingReplies
	err     error
	conn    net.Conn

	// Read
	failedClear     bool // A buffered transaction cleanup failed. Never reuse this socket.
	readDeadlineSet bool
	readTimeout     time.Duration
	br              *bufio.Reader

	// Write
	writeDeadlineSet bool
	writeTimeout     time.Duration
	bw               *bufio.Writer

	// Scratch space for formatting argument length.
	// '*' or '$', length, "\r\n"
	lenScratch [32]byte

	// Scratch space for formatting integers and floats.
	numScratch [40]byte

	// Reusable scratch buffer for Argument encoding (capped at _MaxArgScratchCap).
	argScratch []byte
}

const _MaxArgScratchCap = 64 * 1024

func newConnWithBuffers(netConn net.Conn, protocol Protocol, readTimeout, writeTimeout time.Duration, readBufSize, writeBufSize int) *_Conn {
	var br *bufio.Reader
	if readBufSize > 0 {
		br = bufio.NewReaderSize(netConn, readBufSize)
	} else {
		br = bufio.NewReader(netConn)
	}
	var bw *bufio.Writer
	if writeBufSize > 0 {
		bw = bufio.NewWriterSize(netConn, writeBufSize)
	} else {
		bw = bufio.NewWriter(netConn)
	}
	return &_Conn{
		protocol:     protocol,
		conn:         netConn,
		bw:           bw,
		br:           br,
		readTimeout:  readTimeout,
		writeTimeout: writeTimeout,
	}
}

func (c *_Conn) Close() error {
	c.mu.Lock()
	// A fatal I/O error has already been returned to the caller.
	var err error
	if c.err == nil {
		c.err = errors.New("redix: closed")
		err = c.conn.Close()
	}
	c.mu.Unlock()
	return err
}

func (c *_Conn) fatal(err error) error {
	var closeErr error
	c.mu.Lock()
	if c.err == nil {
		c.err = err
		// Close connection to force errors on subsequent calls and to unblock
		// other reader or writer.
		closeErr = c.conn.Close()
	}
	c.mu.Unlock()
	c.log.reportErr(closeErr)
	return err
}

func (c *_Conn) Err() error {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	return err
}

func (c *_Conn) writeLen(prefix byte, n int) error {
	c.lenScratch[len(c.lenScratch)-1] = '\n'
	c.lenScratch[len(c.lenScratch)-2] = '\r'
	i := len(c.lenScratch) - 3
	for {
		c.lenScratch[i] = byte('0' + n%10)
		i -= 1
		n = n / 10
		if n == 0 {
			break
		}
	}
	c.lenScratch[i] = prefix
	_, err := c.bw.Write(c.lenScratch[i:])
	return err
}

func (c *_Conn) writeString(s string) error {
	if err := c.writeLen('$', len(s)); err != nil {
		return err
	}
	if _, err := c.bw.WriteString(s); err != nil {
		return err
	}
	_, err := c.bw.WriteString("\r\n")
	return err
}

func (c *_Conn) writeBytes(p []byte) error {
	if err := c.writeLen('$', len(p)); err != nil {
		return err
	}
	if _, err := c.bw.Write(p); err != nil {
		return err
	}
	_, err := c.bw.WriteString("\r\n")
	return err
}

func (c *_Conn) writeInt64(n int64) error {
	return c.writeBytes(strconv.AppendInt(c.numScratch[:0], n, 10))
}

func (c *_Conn) writeUint64(n uint64) error {
	return c.writeBytes(strconv.AppendUint(c.numScratch[:0], n, 10))
}

func (c *_Conn) writeFloat64(n float64) error {
	return c.writeBytes(strconv.AppendFloat(c.numScratch[:0], n, 'g', -1, 64))
}

func (c *_Conn) writeCmd(q *_Command) error {
	var options [3]string
	words := q.stringArgs(&options)
	if err := c.writeLen('*', 1+q.argCount(words)); err != nil {
		return err
	}
	if err := c.writeString(q.cmd); err != nil {
		return err
	}
	if q.flags&_CmdKey != 0 {
		if err := c.writeString(q.key); err != nil {
			return err
		}
	}
	if q.flags&_CmdSet != 0 {
		if err := c.writeArg(q.value); err != nil {
			return err
		}
	}
	if q.flags&_CmdKeyCount != 0 {
		if err := c.writeInt64(int64(len(words))); err != nil {
			return err
		}
	}
	if q.flags&_CmdWordsFirst != 0 {
		if err := c.writeStrings(words); err != nil {
			return err
		}
	}
	for _, arg := range q.args {
		if err := c.writeArg(arg); err != nil {
			return err
		}
	}
	if q.flags&_CmdWordsFirst == 0 && len(words) > 0 {
		if err := c.writeStrings(words); err != nil {
			return err
		}
	}
	if q.flags&_ExpiryWithValue != 0 {
		return c.writeInt64(q.expiry)
	}
	return nil
}

func (c *_Conn) writeStrings(words []string) error {
	for _, word := range words {
		if err := c.writeString(word); err != nil {
			return err
		}
	}
	return nil
}

func (c *_Conn) writeArg(arg any) error {
	switch arg := arg.(type) {
	case string:
		return c.writeString(arg)
	case []byte:
		return c.writeBytes(arg)
	case int:
		return c.writeInt64(int64(arg))
	case int8:
		return c.writeInt64(int64(arg))
	case int16:
		return c.writeInt64(int64(arg))
	case int32:
		return c.writeInt64(int64(arg))
	case int64:
		return c.writeInt64(arg)
	case uint:
		return c.writeUint64(uint64(arg))
	case uint8:
		return c.writeUint64(uint64(arg))
	case uint16:
		return c.writeUint64(uint64(arg))
	case uint32:
		return c.writeUint64(uint64(arg))
	case uint64:
		return c.writeUint64(arg)
	case float32:
		return c.writeBytes(strconv.AppendFloat(c.numScratch[:0], float64(arg), 'g', -1, 32))
	case float64:
		return c.writeFloat64(arg)
	case bool:
		s := "0"
		if arg {
			s = "1"
		}
		return c.writeString(s)
	case nil:
		return c.writeString("")
	case Argument:
		encoded, err := arg.AppendRedisArg(c.argScratch[:0])
		if err != nil {
			return err
		}
		if cap(encoded) <= _MaxArgScratchCap {
			c.argScratch = encoded[:0]
		}
		return c.writeBytes(encoded)
	}
	return unsupportedArgErr(arg)
}

func (c *_Conn) Send(cmd string, args ...any) error {
	return c.send(_Command{cmd: cmd, args: args})
}

// Only buffered EXEC, DISCARD and UNWATCH need individual confirmation.
// Positions count command replies, excluding unsolicited pushes.
type _PendingReplies struct {
	count  int
	read   int
	clears []int
}

func (c *_Conn) confirm(p *_PendingReplies, reply Value) {
	if len(p.clears) == 0 {
		return
	}
	p.read++
	if p.clears[0] != p.read {
		return
	}
	p.clears = p.clears[1:]
	if kind := reply.Kind(); kind == KindSimpleErr || kind == KindBulkErr {
		c.failedClear = true
	}
}

func (c *_Conn) send(q _Command) error {
	return c.sendWithWriteTimeout(c.writeTimeout, q)
}

func (c *_Conn) sendWithWriteTimeout(writeTimeout time.Duration, q _Command) error {
	if err := q.prepare(); err != nil {
		return err
	}
	c.mu.Lock()
	c.pending.count++
	if q.info.Clear != 0 {
		c.pending.clears = append(c.pending.clears, c.pending.read+c.pending.count)
	}
	c.mu.Unlock()
	if err := c.setWriteTimeout(writeTimeout); err != nil {
		return err
	}
	if err := c.writeCmd(&q); err != nil {
		return c.fatal(err)
	}
	return nil
}

func (c *_Conn) Flush() error {
	return c.flushWithWriteTimeout(c.writeTimeout)
}

func (c *_Conn) flushWithWriteTimeout(writeTimeout time.Duration) error {
	if err := c.setWriteTimeout(writeTimeout); err != nil {
		return err
	}
	if err := c.bw.Flush(); err != nil {
		return c.fatal(err)
	}
	return nil
}

func (c *_Conn) sendWithCtx(ctx context.Context, q _Command) error {
	writeTimeout, err := timeoutFor(ctx, c.writeTimeout)
	if err != nil {
		return c.fatal(err)
	}
	if ctx.Done() == nil {
		return c.sendWithWriteTimeout(writeTimeout, q)
	}
	return c.withCancel(ctx, func() error { return c.sendWithWriteTimeout(writeTimeout, q) })
}

func (c *_Conn) flushWithCtx(ctx context.Context) error {
	writeTimeout, err := timeoutFor(ctx, c.writeTimeout)
	if err != nil {
		return c.fatal(err)
	}
	if ctx.Done() == nil {
		return c.flushWithWriteTimeout(writeTimeout)
	}
	return c.withCancel(ctx, func() error { return c.flushWithWriteTimeout(writeTimeout) })
}

// withCancel interrupts socket I/O while keeping the operation in the
// caller's goroutine so it finishes using caller-owned data before returning.
func (c *_Conn) withCancel(ctx context.Context, run func() error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Wait for a racing cancellation to finish closing the socket before it
	// can return to the pool. Keep the WaitGroup per call so it is never shared
	// across testing/synctest bubbles.
	var stopped sync.WaitGroup
	stopped.Add(1)
	stop := context.AfterFunc(ctx, func() {
		defer stopped.Done()
		_ = c.fatal(ctx.Err())
	})
	defer func() {
		if stop() {
			stopped.Done()
			return
		}
		stopped.Wait()
		err = ctx.Err()
	}()
	return run()
}

func (c *_Conn) Receive() (Value, error) {
	return c.receiveWithReadTimeout(c.readTimeout)
}

func timeoutFor(ctx context.Context, base time.Duration) (time.Duration, error) {
	if ctx == nil {
		return base, nil
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return base, nil
	}
	timeout := time.Until(deadline)
	if base != 0 && timeout >= base {
		return base, nil
	}
	if timeout <= 0 {
		return 0, context.DeadlineExceeded
	}
	return timeout, nil
}

func (c *_Conn) ReceiveWithCtx(ctx context.Context) (Value, error) {
	timeout, err := timeoutFor(ctx, c.readTimeout)
	if err != nil {
		return Value{}, c.fatal(err)
	}
	if ctx.Done() == nil {
		return c.receiveWithReadTimeout(timeout)
	}
	var reply Value
	err = c.withCancel(ctx, func() error {
		var err error
		reply, err = c.receiveWithReadTimeout(timeout)
		return err
	})
	if err != nil {
		return Value{}, err
	}
	return reply, nil
}

func (c *_Conn) setReadTimeout(timeout time.Duration) error {
	if timeout == 0 && !c.readDeadlineSet {
		return nil
	}
	var deadline time.Time
	if timeout != 0 {
		deadline = time.Now().Add(timeout)
	}
	if err := c.conn.SetReadDeadline(deadline); err != nil {
		return c.fatal(err)
	}
	c.readDeadlineSet = timeout != 0
	return nil
}

func (c *_Conn) setWriteTimeout(timeout time.Duration) error {
	if timeout == 0 && !c.writeDeadlineSet {
		return nil
	}
	var deadline time.Time
	if timeout != 0 {
		deadline = time.Now().Add(timeout)
	}
	if err := c.conn.SetWriteDeadline(deadline); err != nil {
		return c.fatal(err)
	}
	c.writeDeadlineSet = timeout != 0
	return nil
}

func (c *_Conn) receiveWithReadTimeout(timeout time.Duration) (reply Value, err error) {
	if err := c.setReadTimeout(timeout); err != nil {
		return Value{}, err
	}
	if reply, err = c.readValue(); err != nil {
		return Value{}, c.fatal(err)
	}
	// When using pub/sub, the number of receives can be greater than the
	// number of sends. To enable normal use of the connection after
	// unsubscribing from all channels, we do not decrement pending to a
	// negative value.
	//
	// The pending field is decremented after the reply is read to handle the
	// case where Receive is called before Send.
	c.mu.Lock()
	if c.pending.count > 0 && (c.protocol != RESP3 || reply.isCmdReply()) {
		c.confirm(&c.pending, reply)
		c.pending.count--
		if c.pending.count == 0 {
			c.pending = _PendingReplies{}
		}
	}
	c.mu.Unlock()
	if err := reply.serverError(); err != nil {
		return Value{}, err
	}
	return
}

func (c *_Conn) effectiveReadTimeout(q *_Command) time.Duration {
	base := c.readTimeout
	if base <= 0 {
		return 0
	}
	block, ok := q.blockingTimeout()
	if !ok {
		return base
	}
	if block <= 0 {
		return 0
	}
	if block > math.MaxInt64-base {
		return math.MaxInt64
	}
	return base + block
}

func (c *_Conn) Do(cmd string, args ...any) (Value, error) {
	q := _Command{cmd: cmd, args: args}
	return c.do(c.effectiveReadTimeout(&q), c.writeTimeout, q)
}

func (c *_Conn) DoWithCtx(ctx context.Context, cmd string, args ...any) (Value, error) {
	return c.doCommand(ctx, _Command{cmd: cmd, args: args})
}

func (c *_Conn) doCommand(ctx context.Context, q _Command) (Value, error) {
	baseRead := c.effectiveReadTimeout(&q)
	if ctx == nil || ctx == baseCtx() {
		return c.do(baseRead, c.writeTimeout, q)
	}
	readTimeout, err := timeoutFor(ctx, baseRead)
	if err != nil {
		return Value{}, c.fatal(err)
	}
	writeTimeout, err := timeoutFor(ctx, c.writeTimeout)
	if err != nil {
		return Value{}, c.fatal(err)
	}
	if ctx.Done() == nil {
		return c.do(readTimeout, writeTimeout, q)
	}
	var reply Value
	err = c.withCancel(ctx, func() error {
		var err error
		reply, err = c.do(readTimeout, writeTimeout, q)
		return err
	})
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		return Value{}, err
	}
	return reply, err
}

func (c *_Conn) takePending() _PendingReplies {
	c.mu.Lock()
	pending := c.pending
	c.pending = _PendingReplies{}
	c.mu.Unlock()
	return pending
}

func (c *_Conn) do(readTimeout, writeTimeout time.Duration, q _Command) (Value, error) {
	if q.cmd != "" {
		if err := q.prepare(); err != nil {
			return Value{}, err
		}
	}
	pending := c.takePending()
	if q.cmd == "" && pending.count == 0 {
		return _NullValue, nil
	}

	if err := c.setWriteTimeout(writeTimeout); err != nil {
		return Value{}, err
	}

	if q.cmd != "" {
		if err := c.writeCmd(&q); err != nil {
			return Value{}, c.fatal(err)
		}
	}

	if err := c.bw.Flush(); err != nil {
		return Value{}, c.fatal(err)
	}

	if err := c.setReadTimeout(readTimeout); err != nil {
		return Value{}, err
	}

	if q.cmd == "" {
		var frame _RESPFrame
		defer frame.release()
		var scratch [24]byte
		scratch[0] = '*'
		header := strconv.AppendInt(scratch[:1], int64(pending.count), 10)
		frame.append(append(header, _RESPCRLF...))
		for range pending.count {
			if c.protocol == RESP3 || len(pending.clears) != 0 {
				reply, err := c.readCmdReply()
				if err != nil {
					return Value{}, c.fatal(err)
				}
				c.confirm(&pending, reply)
				reply.appendTo(&frame)
			} else if err := readRESPFrame(c.br, &frame, false, 0); err != nil {
				return Value{}, c.fatal(err)
			}
		}
		return Value{raw: frame.copyBytes(0, frame.size)}, nil
	}

	var err error
	var reply Value
	for i := 0; i <= pending.count; i++ {
		var e error
		if q.stream != nil && i == pending.count {
			reply, e = c.streamReply(q.stream, err != nil)
		} else {
			reply, e = c.readCmdReply()
		}
		if e != nil {
			return Value{}, c.fatal(e)
		}
		if i < pending.count {
			c.confirm(&pending, reply)
		}
		if e := reply.serverError(); e != nil && err == nil {
			err = e
		}
	}
	return reply, err
}

// drainReplies runs on a connection being returned to its pool. Earlier Redis
// errors are discarded. If checkLast is set, the last reply belongs to a reset
// command and its server error must be reported to the pool.
func (c *_Conn) drainReplies(checkLast bool) error {
	pending := c.takePending()
	if pending.count == 0 {
		return nil
	}
	if err := c.Flush(); err != nil {
		return err
	}
	if err := c.setReadTimeout(c.readTimeout); err != nil {
		return err
	}
	if checkLast {
		pending.count--
	}

	var frame _RESPFrame
	defer frame.release()
	for range pending.count {
		if len(pending.clears) != 0 {
			reply, err := c.readCmdReply()
			if err != nil {
				return c.fatal(err)
			}
			c.confirm(&pending, reply)
			continue
		}
		if err := c.discardCmdReply(&frame); err != nil {
			return c.fatal(err)
		}
		frame.size = 0
	}
	if checkLast {
		reply, err := c.readCmdReply()
		if err != nil {
			return c.fatal(err)
		}
		return reply.serverError()
	}
	return nil
}

func (c *_Conn) discardCmdReply(frame *_RESPFrame) error {
	resp3 := c.protocol == RESP3
	if resp3 {
		prefix, err := c.br.Peek(1)
		if err != nil {
			return err
		}
		switch ValueKind(prefix[0]) {
		case KindPush, KindAttributes:
			// Attributes can decorate pushes. Use the ordinary reply reader
			// to identify and skip out-of-band frames in either case.
			_, err := c.readCmdReply()
			return err
		}
	}
	return readRESPFrame(c.br, frame, resp3, 0)
}

func (c *_Conn) readValue() (Value, error) {
	if c.protocol != RESP3 {
		return readRESP2(c.br)
	}
	reply, err := readRESP3(c.br)
	if err != nil {
		return Value{}, err
	}
	return reply.withoutAttributes()
}

func (c *_Conn) readCmdReply() (Value, error) {
	if c.protocol != RESP3 {
		return readRESP2(c.br)
	}
	for {
		reply, err := c.readValue()
		if err != nil || reply.isCmdReply() {
			return reply, err
		}
	}
}
