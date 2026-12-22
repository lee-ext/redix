package redix

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// HashSlots is the total number of Redis Cluster hash slots.
const HashSlots = 16384

type _ClusterState struct {
	mapping  [HashSlots][]string // slot -> [master, replicas...]
	masters  map[string]bool
	replicas map[string]bool
}

// Cluster routes commands through a pool per Redis node.
// Concurrent use is safe.
type Cluster struct {
	startupNodes    []string
	opts            []Option
	createPool      func(address string, options ...Option) (*Pool, error)
	poolWaitTime    time.Duration
	maxRetries      int
	refreshInterval time.Duration
	layoutRefresh   func(old, new [HashSlots][]string)
	useTLS          bool
	log             _ClientLog

	state atomic.Pointer[_ClusterState] // lock-free immutable topology snapshot
	rr    atomic.Uint64                 // round-robin counter for replica selection

	mu          sync.RWMutex
	err         error
	pools       map[string]*Pool
	refreshCall *_RefreshCall // in-flight topology refresh, nil when idle
	lastRefresh time.Time     // timestamp of last completed topology refresh
	stopRefresh chan struct{} // closed by Close to stop periodic refresh goroutine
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
	if o.maxRetries < 0 {
		return nil, errors.New("redix: negative max retries")
	}
	maxRetries := 1
	if o.maxRetriesSet {
		maxRetries = o.maxRetries
	}
	cluster := &Cluster{
		startupNodes:    slices.Clone(startupNodes),
		opts:            slices.Clone(options),
		createPool:      o.createPool,
		poolWaitTime:    o.poolWaitTime,
		maxRetries:      maxRetries,
		refreshInterval: o.refreshInterval,
		layoutRefresh:   o.layoutRefresh,
		useTLS:          o.tlsConfig != nil,
		log:             o.log,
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

func (c *Cluster) reportClusterRefreshErr(err error) {
	if err == nil || errors.Is(err, _ErrClusterClosed) {
		return
	}
	c.log.reportErr(fmt.Errorf("redix: cluster refresh failed: %w", err))
}

func (c *Cluster) reportClusterRetryCloseErr(err error) {
	if err == nil {
		return
	}
	c.log.reportErr(fmt.Errorf("redix: cluster retry cleanup failed: %w", err))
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

var _ErrClusterClosed = fmt.Errorf("redix: cluster closed: %w", ErrClosed)

func (c *Cluster) getConnForSlot(ctx context.Context, slot int, readOnly bool) (*_ActiveConn, string, error) {
	st := c.state.Load()
	if st == nil {
		return nil, "", ErrNoNodeForSlot
	}
	addrs := st.mapping[slot]
	if len(addrs) == 0 {
		return nil, "", ErrNoNodeForSlot
	}

	addr := addrs[0]
	if readOnly && len(addrs) > 1 {
		// Round-robin across replicas (index 0 is the master).
		if len(addrs) == 2 {
			addr = addrs[1]
		} else {
			idx := c.rr.Add(1) % uint64(len(addrs)-1)
			addr = addrs[1+idx]
		}
	} else {
		readOnly = false
	}
	conn, err := c.getNodeConn(ctx, addr, readOnly)
	return conn, addr, err
}

func (c *Cluster) slotNodeAddr(slot int, readOnly bool) (string, bool, bool) {
	st := c.state.Load()
	if st == nil || slot < 0 || slot >= HashSlots {
		return "", false, false
	}
	addrs := st.mapping[slot]
	if len(addrs) == 0 {
		return "", false, false
	}
	if readOnly && len(addrs) > 1 {
		if len(addrs) == 2 {
			return addrs[1], true, true
		}
		idx := c.rr.Add(1) % uint64(len(addrs)-1)
		return addrs[1+idx], true, true
	}
	return addrs[0], false, true
}

func (c *Cluster) getNodeConn(ctx context.Context, addr string, readOnly bool) (*_ActiveConn, error) {
	conn, err := c.getConnForAddr(ctx, addr)
	if err != nil {
		return nil, err
	}
	if conn.pc != nil {
		if readOnly && !conn.pc.readOnly {
			if _, err := conn.do(ctx, "READONLY"); err != nil {
				c.log.reportErr(conn.discard())
				return nil, err
			}
			conn.pc.readOnly = true
		} else if !readOnly && conn.pc.readOnly {
			if _, err := conn.do(ctx, "READWRITE"); err != nil {
				c.log.reportErr(conn.discard())
				return nil, err
			}
			conn.pc.readOnly = false
		}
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
	return nil, "", errors.Join(append([]error{ErrNoClusterConn}, failures...)...)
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
		if err == ErrNoNodeForSlot || isNodeFailure(err) {
			c.requestRefresh(nil)
		}
	}
	if preferredSlot < 0 || err != nil {
		slotErr := err
		conn, addr, err = c.getRandomConn(ctx, readOnly)
		if err != nil && slotErr != nil && slotErr != ErrNoNodeForSlot {
			err = errors.Join(slotErr, err)
		}
	}
	return conn, addr, err
}

func (c *Cluster) getNodeAddrs(preferReplicas bool) []string {
	st := c.state.Load()
	if st == nil || st.masters == nil {
		return slices.Clone(c.startupNodes)
	}
	from := st.masters
	if preferReplicas && len(st.replicas) > 0 {
		from = st.replicas
	}
	addrs := make([]string, 0, len(from))
	for addr := range from {
		addrs = append(addrs, addr)
	}
	return addrs
}

// ReadOnly returns a lightweight Executor view that routes commands to cluster
// replicas when available (falling back to masters if a slot has no replicas).
func (c *Cluster) ReadOnly() Executor {
	return _ClusterReadOnly{cluster: c}
}

type _ClusterReadOnly struct {
	cluster *Cluster
}

func (r _ClusterReadOnly) connForExec(ctx context.Context) (Conn, bool, error) {
	if r.cluster == nil {
		return nil, false, ErrNoConn
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	r.cluster.mu.RLock()
	err := r.cluster.err
	r.cluster.mu.RUnlock()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, false, err
	}
	return &_ClusterConn{cluster: r.cluster, readOnly: true}, true, nil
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
		return nil, false, ErrNoConn
	}
	conn, err := c.GetConnWithCtx(ctx)
	return conn, true, err
}

// Close shuts down periodic refreshes and closes all node pools.
// Calling Close more than once returns nil.
func (c *Cluster) Close() error {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return nil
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

// Stats returns a snapshot of PoolStats keyed by node address.
func (c *Cluster) Stats() map[string]PoolStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	stats := make(map[string]PoolStats, len(c.pools))
	for address, pool := range c.pools {
		stats[address] = pool.Stats()
	}
	return stats
}

// Slot computes the Redis Cluster hash slot (0..16383) for key, honoring {hash tags}.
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
