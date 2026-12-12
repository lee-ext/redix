package redix

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
)

var _ Conn = (*clusterConn)(nil)

// clusterConn pins commands to one cluster node.
type clusterConn struct {
	cluster *Cluster

	// mu protects the connection state shared by the reader and writer.
	mu        sync.Mutex
	readOnly  bool
	boundAddr string
	err       error
	rc        *activeConn
}

type redirError struct {
	Type    string
	NewSlot int
	Addr    string
	raw     string
}

func (e *redirError) Error() string {
	return e.raw
}

func isRedisErr(err error, typ string) bool {
	var re Error
	if !errors.As(err, &re) {
		return false
	}
	parts := strings.Fields(re.Error())
	return len(parts) > 0 && parts[0] == typ
}

func isTryAgain(err error) bool {
	return isRedisErr(err, "TRYAGAIN")
}

// IsCrossSlot reports whether err contains a Redis CROSSSLOT error.
func IsCrossSlot(err error) bool {
	return isRedisErr(err, "CROSSSLOT")
}

func parseRedir(err error) *redirError {
	var re Error
	if !errors.As(err, &re) {
		return nil
	}
	parts := strings.Fields(re.Error())
	if len(parts) != 3 || (parts[0] != "MOVED" && parts[0] != "ASK") {
		return nil
	}
	slot, err := strconv.Atoi(parts[1])
	if err != nil || slot < 0 || slot >= HashSlots {
		return nil
	}
	return &redirError{
		Type:    parts[0],
		NewSlot: slot,
		Addr:    parts[2],
		raw:     re.Error(),
	}
}

// bind selects a node for an unbound connection. A slot of -1 picks any node.
// The bool reports whether this call established the binding.
func (c *clusterConn) bind(ctx context.Context, slot int) (*activeConn, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil || c.rc != nil {
		return c.rc, false, c.err
	}
	conn, addr, err := c.cluster.getConn(ctx, slot, c.readOnly)
	if err != nil {
		return nil, false, err
	}
	c.rc, c.boundAddr = conn, addr
	return conn, true, nil
}

func (c *clusterConn) unbound() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rc == nil && c.err == nil
}

func cmdSlot(cmd string, args []any) int {
	switch strings.ToUpper(cmd) {
	case "FT.CREATE", "FT.SEARCH", "FT.INFO":
		return -1 // The first argument names an index rather than a key.
	case "TS.MGET", "TS.MRANGE", "TS.MREVRANGE", "TS.QUERYINDEX", "TS.QUERYLABELS":
		return -1 // These commands select series by labels.
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		if len(args) < 3 || !hasKeyCount(args[1]) {
			return -1
		}
		args = args[2:]
	case "LMPOP", "MSETEX", "TS.NRANGE", "TS.NREVRANGE":
		if len(args) < 3 || !hasKeyCount(args[0]) {
			return -1
		}
		args = args[1:]
	case "BITOP":
		if len(args) < 3 {
			return -1
		}
		args = args[1:]
	case "XGROUP":
		if len(args) < 2 {
			break
		}
		switch subCmd, _ := args[0].(string); strings.ToUpper(subCmd) {
		case "CREATE", "CREATECONSUMER", "DELCONSUMER", "DESTROY", "SETID":
			args = args[1:]
		}
	case "XINFO":
		if len(args) < 2 {
			return -1
		}
		switch subCmd, _ := args[0].(string); strings.ToUpper(subCmd) {
		case "STREAM", "GROUPS", "CONSUMERS":
			args = args[1:]
		}
	}
	if len(args) == 0 {
		return -1
	}
	switch key := args[0].(type) {
	case string:
		return Slot(key)
	case []byte:
		return Slot(string(key))
	default:
		return -1
	}
}

func hasKeyCount(count any) bool {
	switch value := count.(type) {
	case int:
		return value > 0
	case int64:
		return value > 0
	case []byte:
		count = string(value)
	}
	n, err := strconv.ParseInt(fmt.Sprint(count), 10, 64)
	return err == nil && n > 0
}

func (c *clusterConn) Bind(keys ...string) error {
	return c.BindWithCtx(baseCtx(), keys...)
}

// BindWithCtx requires an unbound connection and keys from a single slot.
func (c *clusterConn) BindWithCtx(ctx context.Context, keys ...string) error {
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
func (c *clusterConn) ReadOnly() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return c.err
	}
	if c.rc != nil {
		return errors.New("redix: cluster connection already bound to a node")
	}
	c.readOnly = true
	return nil
}

func (c *clusterConn) connForExec(context.Context) (Conn, bool, error) {
	return c, false, nil
}

func (c *clusterConn) doCtx(ctx context.Context, slot int, cmd string, args ...any) (Value, error) {
	rc, err := c.bindCmd(ctx, slot, cmd, args)
	if rc == nil || err != nil {
		return _NullData, err
	}
	reply, err := rc.exec(ctx, cmd, args...)
	c.observeMove(err)
	return reply, err
}

func (c *clusterConn) bindCmd(ctx context.Context, slot int, cmd string, args []any) (*activeConn, error) {
	// An empty command drains pending replies on an existing binding.
	if cmd == "" && len(args) == 0 {
		c.mu.Lock()
		rc, err := c.rc, c.err
		c.mu.Unlock()
		return rc, err
	}

	rc, _, err := c.bind(ctx, slot)
	return rc, err
}

func (c *clusterConn) Send(cmd string, args ...any) error {
	if err := checkCmd(cmd); err != nil {
		return err
	}
	return c.sendWithCtx(baseCtx(), cmd, args...)
}

func (c *clusterConn) sendWithCtx(ctx context.Context, cmd string, args ...any) error {
	rc, _, err := c.bind(ctx, cmdSlot(cmd, args))
	if err != nil {
		return err
	}
	return rc.sendWithCtx(ctx, cmd, args...)
}

func (c *clusterConn) Receive() *BaseRes {
	return c.ReceiveWithCtx(baseCtx())
}

func (c *clusterConn) ReceiveWithCtx(ctx context.Context) *BaseRes {
	return receivedRes(c.receiveWithCtx(ctx))
}

func (c *clusterConn) receiveWithCtx(ctx context.Context) (Value, error) {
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

func (c *clusterConn) observeMove(err error) {
	if err == nil {
		return
	}
	if redirect := parseRedir(err); redirect != nil && redirect.Type == "MOVED" {
		c.mu.Lock()
		redirect.Addr = redirectAddress(redirect.Addr, c.boundAddr)
		c.mu.Unlock()
		c.cluster.needsRefresh(redirect)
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

func (c *clusterConn) Flush() error {
	return c.flushWithCtx(baseCtx())
}

func (c *clusterConn) flushWithCtx(ctx context.Context) error {
	c.mu.Lock()
	err := c.err
	if err == nil && c.rc != nil {
		err = c.rc.flushWithCtx(ctx)
	}
	c.mu.Unlock()
	return err
}

func (c *clusterConn) Err() error {
	c.mu.Lock()
	err := c.err
	if err == nil && c.rc != nil {
		err = c.rc.Err()
	}
	c.mu.Unlock()
	return err
}

func (c *clusterConn) abort(err error) {
	c.mu.Lock()
	rc := c.rc
	c.mu.Unlock()
	if rc != nil {
		rc.abort(err)
	}
}

func (c *clusterConn) Close() { reportErr(c.close()) }

func (c *clusterConn) close() error {
	c.mu.Lock()
	var err error
	if c.err == nil {
		c.err = _ErrClusterClosed
		err = c.closeLocked()
	}
	c.mu.Unlock()
	return err
}

func (c *clusterConn) closeLocked() error {
	rc := c.rc
	c.rc = nil
	if rc == nil {
		return nil
	}
	if c.readOnly && rc.Err() == nil {
		if _, err := rc.do(baseCtx(), "READWRITE"); err != nil {
			return errors.Join(err, rc.discard())
		}
	}
	return rc.close()
}
