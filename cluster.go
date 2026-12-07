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

// A Cluster manages a Redis cluster. CreatePool configures a connection pool
// per node. Cluster.Dial and clusters without CreatePool dial nodes directly.
//
// All fields must be set prior to using the Cluster value, and must not be
// changed afterwards, as that could be a data race.
type Cluster struct {
	// StartupNodes is the list of initial nodes that make up the cluster. The
	// values are expected as "address:port" (e.g.: "127.0.0.1:6379").
	StartupNodes []string

	// DialOptions is the list of options to set on each new connection.
	DialOptions []DialOption

	// CreatePool is the function to call to create a Pool for the
	// specified TCP address, using the provided options as set in DialOptions.
	// If this field is not nil, a Pool is created for each node in the
	// cluster and the pool is used to manage borrowed connections.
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
		CreatePool: func(address string, options ...DialOption) (*Pool, error) {
			return newDialPool("tcp", address, options...), nil
		},
	}
	if err := cluster.Refresh(); err != nil {
		_ = cluster.Close()
		return nil, err
	}
	return cluster, nil
}

func (c *Cluster) reportBackgroundError(source BgErrorSrc, err error) {
	if err != nil && c.BgError != nil {
		c.BgError(source, err)
		return
	}
	reportErr(err)
}

func (c *Cluster) getConnForAddr(ctx context.Context, addr string, forceDial bool) (connWithCtx, error) {
	c.mu.RLock()
	p, err := c.pools[addr], c.err
	c.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	if c.CreatePool == nil || forceDial {
		return dialCtx(ctx, "tcp", addr, c.DialOptions...)
	}
	if p != nil {
		return c.getFromPool(ctx, p)
	}

	pool, err := c.CreatePool(addr, c.DialOptions...)
	if err != nil {
		return nil, err
	}
	if pool == nil {
		return nil, errors.New("redix: cluster CreatePool returned nil")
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

func (c *Cluster) getFromPool(ctx context.Context, p *Pool) (connWithCtx, error) {
	if c.PoolWaitTime <= 0 {
		return p.acquire(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, c.PoolWaitTime)
	defer cancel()
	return p.acquire(ctx)
}

var errNoNodeForSlot = errors.New("redix: cluster no node for slot")

func (c *Cluster) getConnForSlot(ctx context.Context, slot int, forceDial, readOnly bool) (connWithCtx, string, error) {
	c.mu.RLock()
	addrs := c.mapping[slot]
	c.mu.RUnlock()
	if len(addrs) == 0 {
		return nil, "", errNoNodeForSlot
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
	conn, err := c.getNodeConn(ctx, addr, forceDial, readOnly)
	return conn, addr, err
}

func (c *Cluster) getNodeConn(ctx context.Context, addr string, forceDial, readOnly bool) (connWithCtx, error) {
	conn, err := c.getConnForAddr(ctx, addr, forceDial)
	if err != nil || !readOnly {
		return conn, err
	}
	if _, err := doConn(conn, ctx, "READONLY"); err != nil {
		reportErr(discardConn(conn))
		return nil, err
	}
	return conn, nil
}

func (c *Cluster) getRandomConn(ctx context.Context, forceDial, readOnly bool) (connWithCtx, string, error) {
	addrs := c.getNodeAddrs(readOnly)

	failures := []error{errors.New("redix: cluster failed to get a connection")}
	for _, ix := range rand.Perm(len(addrs)) {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		addr := addrs[ix]
		conn, err := c.getNodeConn(ctx, addr, forceDial, readOnly)
		if err == nil {
			return conn, addr, nil
		}
		failures = append(failures, err)
	}
	return nil, "", errors.Join(failures...)
}

func (c *Cluster) getConn(ctx context.Context, preferredSlot int, forceDial, readOnly bool) (conn connWithCtx, addr string, err error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if preferredSlot >= 0 {
		conn, addr, err = c.getConnForSlot(ctx, preferredSlot, forceDial, readOnly)
		if err == errNoNodeForSlot {
			c.needsRefresh(nil)
		}
	}
	if preferredSlot < 0 || err != nil {
		slotErr := err
		conn, addr, err = c.getRandomConn(ctx, forceDial, readOnly)
		if err != nil && slotErr != nil && slotErr != errNoNodeForSlot {
			err = errors.Join(slotErr, err)
		}
	}
	return conn, addr, err
}

func (c *Cluster) getNodeAddrs(preferReplicas bool) []string {
	c.mu.Lock()

	// populate nodes lazily, only once
	if c.masters == nil {
		c.masters = make(map[string]bool, len(c.StartupNodes))
		c.replicas = make(map[string]bool)

		// StartupNodes should be masters
		for _, n := range c.StartupNodes {
			c.masters[n] = true
		}
	}

	from := c.masters
	if preferReplicas && len(c.replicas) > 0 {
		from = c.replicas
	}

	// grab a slice of addresses
	addrs := make([]string, 0, len(from))
	for addr := range from {
		addrs = append(addrs, addr)
	}
	c.mu.Unlock()

	return addrs
}

// Dial returns a query connection that dials a node without using its pool.
func (c *Cluster) Dial() (Conn, error) {
	return c.DialCtx(baseCtx())
}

// DialCtx checks ctx before preparing a direct connection.
func (c *Cluster) DialCtx(ctx context.Context) (Conn, error) {
	conn := c.newConn(ctx, true)
	if conn.err != nil {
		return Conn{}, conn.err
	}
	return Conn{conn: conn}, nil
}

// GetConn creates a connection that selects a node on first use.
func (c *Cluster) GetConn(ctx context.Context) (Conn, error) {
	conn := c.newConn(ctx, false)
	return Conn{conn: conn}, conn.err
}

func (c *Cluster) newConn(ctx context.Context, forceDial bool) *clusterConn {
	c.mu.RLock()
	defer c.mu.RUnlock()
	err := c.err
	if err == nil {
		err = ctx.Err()
	}
	return &clusterConn{
		cluster:   c,
		forceDial: forceDial,
		err:       err,
	}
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
	c.err = errors.New("redix: cluster closed")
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
