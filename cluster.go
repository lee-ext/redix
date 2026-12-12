package redix

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// HashSlots is the number of slots supported by redis cluster.
const HashSlots = 16384

// BgErrorSrc identifies the origin of a background error as reported by calls
// to Cluster.BgError, when set.
type BgErrorSrc uint

// List of possible BgErrorSrc values.
const (
	// ClusterRefresh indicates the error comes from a background refresh of
	// cluster slots mapping, e.g. following reception of a MOVED error.
	ClusterRefresh BgErrorSrc = iota
	// RetryCloseConn indicates the error comes from the call to Close for a
	// previous connection, before retrying a command with a new one.
	RetryCloseConn
)

// Cluster routes commands through a pool per Redis node.
// Set all fields before use and leave them unchanged afterwards.
// Concurrent use is safe.
type Cluster struct {
	// StartupNodes is the list of initial nodes that make up the cluster. The
	// values are expected as "address:port" (e.g.: "127.0.0.1:6379").
	StartupNodes []string

	// DialOptions is the list of options to set on each new connection.
	DialOptions []DialOption

	// CreatePool is the function to call to create a Pool for the
	// specified TCP address, using the provided options as set in DialOptions.
	// When nil, nodes use the default DialPool settings.
	CreatePool func(address string, options ...DialOption) (*Pool, error)

	// PoolWaitTime is the time to wait when getting a connection from a pool
	// configured with MaxActive > 0 and Wait set to true, and MaxActive
	// connections are already in use.
	//
	// If <= 0, there is no wait timeout, it will wait
	// indefinitely if Pool.Wait is true.
	PoolWaitTime time.Duration

	// BgError is an optional function to call when a background error occurs
	// that would otherwise go unnoticed. The source of the error is indicated
	// by the parameter of type BgErrorSrc, see the list of BgErrorSrc values
	// for possible error sources. The function may be called in a distinct
	// goroutine, it should not access shared values that are not meant to be
	// used concurrently.
	BgError func(BgErrorSrc, error)

	// LayoutRefresh is an optional function that is called each time a cluster
	// refresh is successfully executed, either by an explicit call to
	// Cluster.Refresh or e.g.  as required following a MOVED error. Note that
	// even though it is unlikely, the old and new mappings could be identical.
	// The function may be called in a separate goroutine, it should not access
	// shared values that are not meant to be used concurrently.
	LayoutRefresh func(old, new [HashSlots][]string)

	mu         sync.RWMutex        // protects following fields
	err        error               // closed cluster error
	pools      map[string]*Pool    // created pools per node address
	masters    map[string]bool     // set of known active master nodes addresses, kept up-to-date
	replicas   map[string]bool     // set of known active replica nodes addresses, kept up-to-date
	mapping    [HashSlots][]string // hash slot number to master and replica(s) addresses, master is always at [0]
	refreshing bool                // indicates if there's a refresh in progress
}

// DialCluster discovers the cluster using the supplied startup nodes and
// creates connection pools on demand. Close the returned client after use.
func DialCluster(startupNodes []string, options ...DialOption) (*Cluster, error) {
	cluster := &Cluster{
		StartupNodes: slices.Clone(startupNodes),
		DialOptions:  slices.Clone(options),
	}
	if err := cluster.Refresh(); err != nil {
		_ = cluster.Close()
		return nil, err
	}
	return cluster, nil
}

func (c *Cluster) reportBackgroundError(source BgErrorSrc, err error) {
	if err == nil {
		return
	}
	if c.BgError != nil {
		c.BgError(source, err)
		return
	}
	if source == ClusterRefresh {
		// Closing the cluster can interrupt an in-flight refresh.
		if errors.Is(err, _ErrClusterClosed) {
			return
		}
		currentLogger().Error("redix: cluster refresh failed", "err", err)
	} else {
		currentLogger().Error("redix: cluster retry cleanup failed", "err", err)
	}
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
	if c.CreatePool == nil {
		pool = newDialPool("tcp", addr, c.DialOptions...)
	} else {
		pool, err = c.CreatePool(addr, c.DialOptions...)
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
	if c.PoolWaitTime <= 0 {
		return p.acquire(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, c.PoolWaitTime)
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
		if err == _ErrNoNodeForSlot {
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
		return slices.Clone(c.StartupNodes)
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
	c.mu.RLock()
	err := c.err
	c.mu.RUnlock()
	if err == nil {
		err = ctx.Err()
	}
	return &_ClusterConn{cluster: c, err: err}, err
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
	c.mu.Unlock()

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
