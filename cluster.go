package redix

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
)

// HashSlots is the number of slots supported by redis cluster.
const HashSlots = 16384

// Cluster routes commands through a pool per Redis node.
// Concurrent use is safe.
type Cluster struct {
	startupNodes    []string
	opts            []Option
	createPool      func(address string, options ...Option) (*Pool, error)
	poolWaitTime    time.Duration
	refreshInterval time.Duration
	layoutRefresh   func(old, new [HashSlots][]string)

	mu          sync.RWMutex        // protects following fields
	err         error               // closed cluster error
	pools       map[string]*Pool    // created pools per node address
	masters     map[string]bool     // set of known active master nodes addresses, kept up-to-date
	replicas    map[string]bool     // set of known active replica nodes addresses, kept up-to-date
	mapping     [HashSlots][]string // hash slot number to master and replica(s) addresses, master is always at [0]
	refreshing  bool                // indicates if there's a refresh in progress
	stopRefresh chan struct{}       // closed by Close to stop periodic refresh goroutine
}

// DialCluster discovers the cluster using the supplied startup nodes and
// creates connection pools on demand. Close the returned client after use.
func DialCluster(startupNodes []string, options ...Option) (*Cluster, error) {
	return DialClusterWithCtx(baseCtx(), startupNodes, options...)
}

// DialClusterWithCtx is like DialCluster with a context for initial discovery.
func DialClusterWithCtx(ctx context.Context, startupNodes []string, options ...Option) (*Cluster, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	o := buildOptions(options)
	if o.refreshInterval < 0 {
		return nil, errors.New("redix: negative refresh interval")
	}
	cluster := &Cluster{
		startupNodes:    slices.Clone(startupNodes),
		opts:            slices.Clone(options),
		createPool:      o.createPool,
		poolWaitTime:    o.poolWaitTime,
		refreshInterval: o.refreshInterval,
		layoutRefresh:   o.layoutRefresh,
	}
	if err := cluster.RefreshWithCtx(ctx); err != nil {
		_ = cluster.Close()
		return nil, err
	}
	if cluster.refreshInterval > 0 {
		cluster.startPeriodicRefresh()
	}
	return cluster, nil
}

func (c *Cluster) startPeriodicRefresh() {
	stop := make(chan struct{})
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	c.stopRefresh = stop
	interval := c.refreshInterval
	c.mu.Unlock()

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				c.requestRefresh(nil)
			}
		}
	}()
}

func reportClusterRefreshErr(err error) {
	if err == nil || errors.Is(err, _ErrClusterClosed) {
		return
	}
	reportErr(fmt.Errorf("redix: cluster refresh failed: %w", err))
}

func reportClusterRetryCloseErr(err error) {
	if err == nil {
		return
	}
	reportErr(fmt.Errorf("redix: cluster retry cleanup failed: %w", err))
}

func (c *Cluster) getConnForAddr(ctx context.Context, addr string) (*_ActiveConn, error) {
	c.mu.RLock()
	p, err := c.pools[addr], c.err
	c.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	if p != nil {
		return c.getFromPool(ctx, p)
	}

	var pool *Pool
	if c.createPool == nil {
		pool = newDialPool(addr, c.opts...)
	} else {
		pool, err = c.createPool(addr, c.opts...)
		if err != nil {
			return nil, err
		}
		if pool == nil {
			return nil, errors.New("redix: cluster CreatePool returned nil")
		}
	}

	c.mu.Lock()
	if err := c.err; err != nil {
		c.mu.Unlock()
		_ = pool.Close()
		return nil, err
	}
	if p = c.pools[addr]; p == nil {
		if c.pools == nil {
			c.pools = make(map[string]*Pool)
		}
		c.pools[addr] = pool
		p = pool
	}
	c.mu.Unlock()
	if p != pool {
		_ = pool.Close()
	}
	return c.getFromPool(ctx, p)
}

func (c *Cluster) getFromPool(ctx context.Context, p *Pool) (*_ActiveConn, error) {
	if c.poolWaitTime <= 0 {
		return p.acquire(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, c.poolWaitTime)
	defer cancel()
	return p.acquire(ctx)
}

var (
	_ErrNoNodeForSlot = errors.New("redix: cluster no node for slot")
	_ErrClusterClosed = errors.New("redix: cluster closed")
	_ErrNoClusterConn = errors.New("redix: cluster failed to get a connection")
)

func (c *Cluster) getConnForSlot(ctx context.Context, slot int, readOnly bool) (*_ActiveConn, string, error) {
	c.mu.RLock()
	addrs := c.mapping[slot]
	c.mu.RUnlock()
	if len(addrs) == 0 {
		return nil, "", _ErrNoNodeForSlot
	}

	// mapping slices are never altered, they are replaced when refreshing
	// or on a MOVED response, so it's non-racy to read them outside the lock.
	addr := addrs[0]
	if readOnly && len(addrs) > 1 {
		// get the address of a replica
		if len(addrs) == 2 {
			addr = addrs[1]
		} else {
			addr = addrs[1+rand.IntN(len(addrs)-1)] // Index 0 is the master.
		}
	} else {
		readOnly = false
	}
	conn, err := c.getNodeConn(ctx, addr, readOnly)
	return conn, addr, err
}

func (c *Cluster) getNodeConn(ctx context.Context, addr string, readOnly bool) (*_ActiveConn, error) {
	conn, err := c.getConnForAddr(ctx, addr)
	if err != nil || !readOnly {
		return conn, err
	}
	if _, err := conn.do(ctx, "READONLY"); err != nil {
		reportErr(conn.discard())
		return nil, err
	}
	return conn, nil
}

func (c *Cluster) getRandomConn(ctx context.Context, readOnly bool) (*_ActiveConn, string, error) {
	addrs := c.getNodeAddrs(readOnly)

	// getNodeAddrs returns a private snapshot. Shuffle it in place.
	rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	var failures []error
	for _, addr := range addrs {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		conn, err := c.getNodeConn(ctx, addr, readOnly)
		if err == nil {
			return conn, addr, nil
		}
		failures = append(failures, err)
	}
	return nil, "", errors.Join(append([]error{_ErrNoClusterConn}, failures...)...)
}

func (c *Cluster) getConn(ctx context.Context, preferredSlot int, readOnly bool) (conn *_ActiveConn, addr string, err error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if preferredSlot >= 0 {
		conn, addr, err = c.getConnForSlot(ctx, preferredSlot, readOnly)
		if err == ErrPoolExhausted || err == context.DeadlineExceeded {
			// A different node cannot relieve backpressure on the slot owner.
			// Keep the fallback for wrapped network timeouts from the dialer.
			return nil, "", err
		}
		if err == _ErrNoNodeForSlot || isNodeFailure(err) {
			c.requestRefresh(nil)
		}
	}
	if preferredSlot < 0 || err != nil {
		slotErr := err
		conn, addr, err = c.getRandomConn(ctx, readOnly)
		if err != nil && slotErr != nil && slotErr != _ErrNoNodeForSlot {
			err = errors.Join(slotErr, err)
		}
	}
	return conn, addr, err
}

func (c *Cluster) getNodeAddrs(preferReplicas bool) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.masters == nil {
		return slices.Clone(c.startupNodes)
	}
	from := c.masters
	if preferReplicas && len(c.replicas) > 0 {
		from = c.replicas
	}
	addrs := make([]string, 0, len(from))
	for addr := range from {
		addrs = append(addrs, addr)
	}
	return addrs
}

// GetConn borrows a connection that selects its node on first use.
// Close it after use to release the node connection.
func (c *Cluster) GetConn() (Conn, error) {
	return c.GetConnWithCtx(baseCtx())
}

// GetConnWithCtx checks ctx when borrowing. The connection selects its node
// on first use. Close it after use to release the node connection.
func (c *Cluster) GetConnWithCtx(ctx context.Context) (Conn, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	c.mu.RLock()
	err := c.err
	c.mu.RUnlock()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	return &_ClusterConn{cluster: c}, nil
}

func (c *Cluster) connForExec(ctx context.Context) (Conn, bool, error) {
	if c == nil {
		return nil, false, _ErrNoConn
	}
	conn, err := c.GetConnWithCtx(ctx)
	return conn, true, err
}

// Close releases the resources used by the cluster. It closes all the pools
// that were created, if any.
func (c *Cluster) Close() error {
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	c.err = _ErrClusterClosed
	pools := c.pools
	stop := c.stopRefresh
	c.stopRefresh = nil
	c.mu.Unlock()
	if stop != nil {
		close(stop)
	}

	// Once closed, pools stays available for Stats and is no longer modified.
	for _, pool := range pools {
		_ = pool.Close()
	}
	return nil
}

// Stats returns the current statistics for all pools. Keys are node's
// addresses.
func (c *Cluster) Stats() map[string]PoolStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	stats := make(map[string]PoolStats, len(c.pools))
	for address, pool := range c.pools {
		stats[address] = pool.Stats()
	}
	return stats
}

// Slot returns the hash slot for the key.
func Slot(key string) int {
	if _, rest, ok := strings.Cut(key, "{"); ok {
		if tag, _, ok := strings.Cut(rest, "}"); ok && tag != "" {
			key = tag
		}
	}
	return int(crc16XMODEM(key) % HashSlots)
}

// Redis uses CRC-16/XMODEM with polynomial 0x1021 and a zero initial value.
var _SlotCRCTable = func() [256]uint16 {
	const polynomial uint16 = 0x1021
	var table [256]uint16
	for i := range table {
		remainder := uint16(i) << 8
		for range 8 {
			if remainder&0x8000 != 0 {
				remainder = (remainder << 1) ^ polynomial
			} else {
				remainder <<= 1
			}
		}
		table[i] = remainder
	}
	return table
}()

func crc16XMODEM(key string) uint16 {
	var remainder uint16
	for i := range len(key) {
		index := byte(remainder>>8) ^ key[i]
		remainder = _SlotCRCTable[index] ^ (remainder << 8)
	}
	return remainder
}

// SplitBySlot groups keys by hash slot and returns groups in slot order.
func SplitBySlot(keys ...string) [][]string {
	var slots []int
	groups := make(map[int][]string)
	for _, key := range keys {
		slot := Slot(key)
		group := groups[slot]
		if group == nil {
			slots = append(slots, slot)
		}
		groups[slot] = append(group, key)
	}

	slices.Sort(slots)
	bySlot := make([][]string, len(slots))
	for i, slot := range slots {
		bySlot[i] = groups[slot]
	}
	return bySlot
}
