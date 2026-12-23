package redix

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
)

var _ Conn = (*_ClusterConn)(nil)

// _ClusterConn pins commands to one cluster node.
type _ClusterConn struct {
	cluster *Cluster

	// mu protects the connection state shared by the reader and writer.
	mu        sync.Mutex
	readOnly  bool
	boundAddr string
	err       error
	conn      *_ActiveConn
}

type _RedirError struct {
	Type    string
	NewSlot int
	Addr    string
	raw     string
}

func (e *_RedirError) Error() string {
	return e.raw
}

func isRedisErr(err error, typ string) bool {
	re, ok := errors.AsType[Error](err)
	if !ok {
		return false
	}
	for part := range strings.FieldsSeq(re.Error()) {
		return part == typ
	}
	return false
}

func isTryAgain(err error) bool {
	return isRedisErr(err, "TRYAGAIN")
}

func isClusterFailoverErr(err error) bool {
	return isRedisErr(err, "CLUSTERDOWN") || isRedisErr(err, "LOADING") || isRedisErr(err, "READONLY")
}

// IsCrossSlot reports whether err contains a Redis CROSSSLOT error.
func IsCrossSlot(err error) bool {
	return isRedisErr(err, "CROSSSLOT")
}

func parseRedir(err error) *_RedirError {
	re, ok := errors.AsType[Error](err)
	if !ok {
		return nil
	}
	var p0, p1, p2 string
	n := 0
	for part := range strings.FieldsSeq(re.Error()) {
		switch n {
		case 0:
			p0 = part
			if p0 != "MOVED" && p0 != "ASK" {
				return nil
			}
		case 1:
			p1 = part
		case 2:
			p2 = part
		default:
			return nil
		}
		n++
	}
	if n != 3 {
		return nil
	}
	slot, err := strconv.Atoi(p1)
	if err != nil || slot < 0 || slot >= HashSlots {
		return nil
	}
	return &_RedirError{
		Type:    p0,
		NewSlot: slot,
		Addr:    p2,
		raw:     re.Error(),
	}
}

// bind selects a node for an unbound connection. A slot of -1 picks any node.
// The bool reports whether this call established the binding.
func (c *_ClusterConn) bind(ctx context.Context, slot int) (*_ActiveConn, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil || c.conn != nil {
		return c.conn, false, c.err
	}
	conn, addr, err := c.cluster.getConn(ctx, slot, c.readOnly)
	if err != nil {
		return nil, false, err
	}
	c.conn, c.boundAddr = conn, addr
	return conn, true, nil
}

func (c *_ClusterConn) unbound() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn == nil && c.err == nil
}

func (q *_Command) firstKey() (string, bool) {
	var first string
	var ok bool
	q.visitKeys(func(key string) bool {
		first, ok = key, true
		return false
	})
	return first, ok
}

func (q *_Command) slot() int {
	if key, ok := q.firstKey(); ok {
		return Slot(key)
	}
	return -1
}

func (q *_Command) mergeSlot(slot int) (int, bool) {
	ok := true
	q.visitKeys(func(key string) bool {
		s := Slot(key)
		if slot >= 0 && slot != s {
			ok = false
			return false
		}
		slot = s
		return true
	})
	return slot, ok
}

// visitKeys visits every routable key carried by q in wire order until fn
// returns false. Cluster routing, pipeline/tx cross-slot validation, and
// HookInfo.Key all share this single key-extraction source of truth.
func (q *_Command) visitKeys(fn func(string) bool) {
	switch q.info.route {
	case _RouteNoKey:
		return
	case _RouteFirst:
		if q.flags&_CmdKey != 0 {
			fn(q.key)
			return
		}
		if len(q.words) > 0 {
			fn(q.words[0])
			return
		}
		if q.flags&_CmdKeyCount != 0 || len(q.args) == 0 {
			return
		}
		visitAnyKey(q.args[0], fn)
	case _RouteAllKeys:
		if q.flags&_CmdKey != 0 && !fn(q.key) {
			return
		}
		for _, w := range q.words {
			if !fn(w) {
				return
			}
		}
		for _, a := range q.args {
			if !visitAnyKey(a, fn) {
				return
			}
		}
	case _RouteTwoKeys:
		if q.flags&_CmdKey != 0 {
			if !fn(q.key) {
				return
			}
			if len(q.words) > 0 {
				fn(q.words[0])
			} else if len(q.args) > 0 {
				visitAnyKey(q.args[0], fn)
			}
			return
		}
		if len(q.words) > 0 {
			for i := 0; i < 2 && i < len(q.words); i++ {
				if !fn(q.words[i]) {
					return
				}
			}
			return
		}
		for i := 0; i < 2 && i < len(q.args); i++ {
			if !visitAnyKey(q.args[i], fn) {
				return
			}
		}
	case _RouteKeyPairs:
		for i := 0; i < len(q.args); i += 2 {
			if !visitAnyKey(q.args[i], fn) {
				return
			}
		}
	case _RouteCountedPairs:
		if len(q.args) < 3 {
			return
		}
		n, ok := parseKeyCount(q.args[0])
		if !ok {
			return
		}
		for i := 0; i < n && 1+2*i < len(q.args); i++ {
			if !visitAnyKey(q.args[1+2*i], fn) {
				return
			}
		}
	case _RouteKeyTriples:
		for i := 0; i < len(q.args); i += 3 {
			if !visitAnyKey(q.args[i], fn) {
				return
			}
		}
	case _RouteTailOne:
		if q.flags&_CmdWordsFirst != 0 {
			for _, w := range q.words {
				if !fn(w) {
					return
				}
			}
			return
		}
		for i := 0; i < len(q.args)-1; i++ {
			if !visitAnyKey(q.args[i], fn) {
				return
			}
		}
	case _RouteScript:
		if len(q.args) < 3 {
			return
		}
		n, ok := parseKeyCount(q.args[1])
		if !ok {
			return
		}
		for i := 0; i < n && 2+i < len(q.args); i++ {
			if !visitAnyKey(q.args[2+i], fn) {
				return
			}
		}
	case _RouteCounted:
		if q.flags&_CmdKeyCount != 0 {
			for _, w := range q.words {
				if !fn(w) {
					return
				}
			}
			return
		}
		if len(q.args) < 2 {
			return
		}
		n, ok := parseKeyCount(q.args[0])
		if !ok {
			return
		}
		for i := 0; i < n && 1+i < len(q.args); i++ {
			if !visitAnyKey(q.args[1+i], fn) {
				return
			}
		}
	case _RouteTimeoutCounted:
		if len(q.args) < 3 {
			return
		}
		n, ok := parseKeyCount(q.args[1])
		if !ok {
			return
		}
		for i := 0; i < n && 2+i < len(q.args); i++ {
			if !visitAnyKey(q.args[2+i], fn) {
				return
			}
		}
	case _RouteStoreCounted:
		if len(q.args) < 3 {
			return
		}
		if !visitAnyKey(q.args[0], fn) {
			return
		}
		n, ok := parseKeyCount(q.args[1])
		if !ok {
			return
		}
		for i := 0; i < n && 2+i < len(q.args); i++ {
			if !visitAnyKey(q.args[2+i], fn) {
				return
			}
		}
	case _RouteBitOp:
		if len(q.words) >= 3 {
			for _, w := range q.words[1:] {
				if !fn(w) {
					return
				}
			}
			return
		}
		if len(q.args) >= 3 {
			for _, a := range q.args[1:] {
				if !visitAnyKey(a, fn) {
					return
				}
			}
		}
	case _RouteXGroup:
		if len(q.args) < 2 {
			return
		}
		if sub, ok := argAsString(q.args[0]); ok {
			switch strings.ToUpper(sub) {
			case "CREATE", "CREATECONSUMER", "DELCONSUMER", "DESTROY", "SETID":
				visitAnyKey(q.args[1], fn)
			}
		}
	case _RouteXInfo:
		if len(q.args) < 2 {
			return
		}
		if sub, ok := argAsString(q.args[0]); ok {
			switch strings.ToUpper(sub) {
			case "STREAM", "GROUPS", "CONSUMERS":
				visitAnyKey(q.args[1], fn)
			}
		}
	case _RouteXRead:
		keys := streamKeys(q.args)
		if len(keys) > 0 {
			for _, a := range keys {
				if !visitAnyKey(a, fn) {
					return
				}
			}
		} else if len(q.words) >= 2 && len(q.words)%2 == 0 {
			for _, w := range q.words[:len(q.words)/2] {
				if !fn(w) {
					return
				}
			}
		}
	}
}

func argAsString(arg any) (string, bool) {
	switch s := arg.(type) {
	case string:
		return s, true
	case []byte:
		return string(s), true
	default:
		return "", false
	}
}

func visitAnyKey(arg any, fn func(string) bool) bool {
	if s, ok := argAsString(arg); ok {
		return fn(s)
	}
	return true
}

// Skip options by arity. A group or consumer can itself be named STREAMS.
func streamKeys(args []any) []any {
	for len(args) > 0 {
		option, _ := argAsString(args[0])
		switch strings.ToUpper(option) {
		case "STREAMS":
			if len(args) < 3 || len(args)%2 == 0 {
				return nil
			}
			return args[1 : 1+len(args)/2]
		case "GROUP":
			if len(args) < 3 {
				return nil
			}
			args = args[3:]
		case "BLOCK", "COUNT", "CLAIM":
			if len(args) < 2 {
				return nil
			}
			args = args[2:]
		case "NOACK":
			args = args[1:]
		default:
			return nil
		}
	}
	return nil
}

func parseKeyCount(count any) (int, bool) {
	switch value := count.(type) {
	case int:
		return value, value > 0
	case int64:
		return int(value), value > 0
	case []byte:
		count = string(value)
	}
	n, err := strconv.ParseInt(fmt.Sprint(count), 10, 64)
	return int(n), err == nil && n > 0
}

func (c *_ClusterConn) Bind(keys ...string) error {
	return c.BindWithCtx(baseCtx(), keys...)
}

// BindWithCtx requires an unbound connection and keys from a single slot.
func (c *_ClusterConn) BindWithCtx(ctx context.Context, keys ...string) error {
	if ctx == nil {
		ctx = baseCtx()
	}
	slot := -1
	for _, k := range keys {
		ks := Slot(k)
		if slot != -1 && ks != slot {
			return errors.New("redix: cluster keys do not belong to the same slot")
		}
		slot = ks
	}

	_, ok, err := c.bind(ctx, slot)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("redix: cluster connection already bound to a node")
	}
	return nil
}

// ReadOnly enables replica routing before the connection binds.
func (c *_ClusterConn) ReadOnly() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return c.err
	}
	if c.conn != nil {
		return errors.New("redix: cluster connection already bound to a node")
	}
	c.readOnly = true
	return nil
}

func (c *_ClusterConn) connForExec(context.Context) (Conn, bool, error) {
	return c, false, nil
}

func (c *_ClusterConn) doWithCtx(ctx context.Context, slot int, q *_Command) (Value, error) {
	rc, err := c.bindCmd(ctx, slot, q)
	if rc == nil || err != nil {
		return _NullValue, err
	}
	reply, err := rc.exec(ctx, *q)
	if q.stream == nil || !q.stream.present {
		c.observeMove(err)
	}
	return reply, err
}

func (c *_ClusterConn) bindCmd(ctx context.Context, slot int, q *_Command) (*_ActiveConn, error) {
	// An empty command drains pending replies on an existing binding.
	if q.cmd == "" && len(q.args) == 0 {
		c.mu.Lock()
		rc, err := c.conn, c.err
		c.mu.Unlock()
		return rc, err
	}

	rc, _, err := c.bind(ctx, slot)
	return rc, err
}

func (c *_ClusterConn) Send(cmd string, args ...any) error {
	return rawCommand(cmd, args...).Send(c)
}

func (c *_ClusterConn) sendWithCtx(ctx context.Context, q _Command) error {
	rc, _, err := c.bind(ctx, q.slot())
	if err != nil {
		return err
	}
	return rc.sendWithCtx(ctx, q)
}

func (c *_ClusterConn) Receive() BaseRes {
	return c.ReceiveWithCtx(baseCtx())
}

func (c *_ClusterConn) ReceiveWithCtx(ctx context.Context) BaseRes {
	if ctx == nil {
		ctx = baseCtx()
	}
	reply, err := c.receiveWithCtx(ctx)
	return newConnBaseRes(c, reply, err)
}

func (c *_ClusterConn) receiveWithCtx(ctx context.Context) (Value, error) {
	if err := ctx.Err(); err != nil {
		return Value{}, err
	}
	rc, _, err := c.bind(ctx, -1)
	if err != nil {
		return Value{}, err
	}
	reply, err := rc.receiveWithCtx(ctx)
	c.observeMove(err)
	return reply, err
}

// isNodeFailure reports transport or connection failures that may indicate a
// node crashed or failed over, warranting a background topology refresh.
func isNodeFailure(err error) bool {
	if err == nil || isServerError(err) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrPoolExhausted) || errors.Is(err, _ErrClusterClosed) {
		return false
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	return errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, ErrNoClusterConn)
}

func (c *_ClusterConn) observeMove(err error) {
	if err == nil {
		return
	}
	if redirect := parseRedir(err); redirect != nil && redirect.Type == "MOVED" {
		c.mu.Lock()
		redirect.Addr = redirectAddress(redirect.Addr, c.boundAddr)
		c.mu.Unlock()
		c.cluster.requestRefresh(redirect)
		return
	}
	if isNodeFailure(err) {
		c.cluster.requestRefresh(nil)
	}
}

func redirectAddress(addr, source string) string {
	host, port, err := net.SplitHostPort(addr)
	if err == nil && host == "" {
		if sourceHost, _, err := net.SplitHostPort(source); err == nil {
			return net.JoinHostPort(sourceHost, port)
		}
	}
	return addr
}

func (c *_ClusterConn) Flush() error {
	return c.flushWithCtx(baseCtx())
}

func (c *_ClusterConn) flushWithCtx(ctx context.Context) error {
	c.mu.Lock()
	rc, err := c.conn, c.err
	c.mu.Unlock()
	if err != nil || rc == nil {
		return err
	}
	return rc.flushWithCtx(ctx)
}

func (c *_ClusterConn) Err() error {
	c.mu.Lock()
	err := c.err
	if err == nil && c.conn != nil {
		err = c.conn.Err()
	}
	c.mu.Unlock()
	return err
}

func (c *_ClusterConn) abort(err error) {
	c.mu.Lock()
	rc := c.conn
	c.mu.Unlock()
	if rc != nil {
		rc.abort(err)
	}
}

func (c *_ClusterConn) Close() error { return c.close() }
func (c *_ClusterConn) CloseQuiet() {
	if c.cluster != nil {
		c.cluster.log.reportErr(c.close())
		return
	}
	(_ClientLog{}).reportErr(c.close())
}

func (c *_ClusterConn) close() error {
	c.mu.Lock()
	var err error
	if c.err == nil {
		c.err = _ErrClusterClosed
		err = c.closeLocked()
	}
	c.mu.Unlock()
	return err
}

func (c *_ClusterConn) closeLocked() error {
	rc := c.conn
	c.conn = nil
	if rc == nil {
		return nil
	}
	return rc.close()
}
