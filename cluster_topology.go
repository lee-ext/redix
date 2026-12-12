package redix

import (
	"errors"
	"fmt"
	"net"
	"strconv"
)

// Refresh updates the cluster's internal mapping of hash slots to redis node.
// It calls CLUSTER SLOTS on each known node until one of them succeeds.
//
// It should typically be called after creating the Cluster and before using
// it. The cluster automatically keeps its mapping up-to-date afterwards, based
// on the redis commands' MOVED responses.
func (c *Cluster) Refresh() error {
	c.mu.Lock()
	err := c.err
	if err == nil {
		c.refreshing = true
	}
	c.mu.Unlock()
	if err != nil {
		return err
	}

	return c.refresh()
}

func (c *Cluster) refresh() error {
	var failures []error
	for _, addr := range c.refreshNodes() {
		m, err := c.getClusterSlots(addr)
		if err != nil {
			failures = append(failures, err)
			continue
		}

		var mapping [HashSlots][]string
		masters, replicas := make(map[string]bool), make(map[string]bool)
		for _, sm := range m {
			masters[sm.nodes[0]] = true
			for _, replica := range sm.nodes[1:] {
				replicas[replica] = true
			}
			for slot := sm.start; slot <= sm.end; slot++ {
				mapping[slot] = sm.nodes
			}
		}

		c.mu.Lock()
		c.refreshing = false
		if c.err != nil {
			err := c.err
			c.mu.Unlock()
			return err
		}
		old := c.mapping
		c.mapping, c.masters, c.replicas = mapping, masters, replicas
		var unused []*Pool
		for addr, pool := range c.pools {
			if !masters[addr] && !replicas[addr] {
				unused = append(unused, pool)
				delete(c.pools, addr)
			}
		}
		c.mu.Unlock()

		for _, pool := range unused {
			_ = pool.Close()
		}
		if log := debugLogger(baseCtx()); log != nil {
			log.Debug("redix: cluster refreshed", "masters", len(masters), "replicas", len(replicas))
		}
		if c.LayoutRefresh != nil {
			c.LayoutRefresh(old, mapping)
		}

		return nil
	}

	// reset the refreshing flag
	c.mu.Lock()
	c.refreshing = false
	c.mu.Unlock()

	return errors.Join(append([]error{errors.New("redix: cluster all nodes failed")}, failures...)...)
}

func (c *Cluster) refreshNodes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	seen := make(map[string]bool)
	var nodes []string
	for _, group := range []map[string]bool{c.masters, c.replicas} {
		for node := range group {
			if !seen[node] {
				seen[node] = true
				nodes = append(nodes, node)
			}
		}
	}
	for _, node := range c.StartupNodes {
		if !seen[node] {
			seen[node] = true
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// needsRefresh handles automatic update of the mapping, either because no node
// was found for the slot, or because a MOVED error was received.
func (c *Cluster) needsRefresh(re *redirError) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	if re != nil {
		// update the mapping only if the address has changed, so that if a
		// READONLY replica read returns a MOVED to a master, it doesn't overwrite
		// that slot's replicas by setting just the master (i.e. this is not a
		// MOVED because the cluster is updating, it is a MOVED because the replica
		// cannot serve that key). Same goes for a request to a random connection
		// that gets a MOVED, should not overwrite the moved-to slot's
		// configuration if the master's address is the same.
		if current := c.mapping[re.NewSlot]; len(current) == 0 || current[0] != re.Addr {
			c.mapping[re.NewSlot] = []string{re.Addr}
		} else {
			// no refresh needed, the mapping already points to this address
			return
		}
	}
	if !c.refreshing {
		// refreshing is reset only once the goroutine has finished updating the
		// mapping, so a new refresh goroutine will only be started if none is
		// running.
		c.refreshing = true
		go func() { c.reportBackgroundError(ClusterRefresh, c.refresh()) }()
	}
}

type slotMapping struct {
	start, end int
	nodes      []string // master is always at [0]
}

func (c *Cluster) getClusterSlots(addr string) ([]slotMapping, error) {
	conn, err := c.getConnForAddr(baseCtx(), addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	reply, err := conn.exec(baseCtx(), rawCommand("CLUSTER", "SLOTS"))
	if err != nil {
		return nil, err
	}
	vals, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	if vals.Len() == 0 {
		return nil, errors.New("redix: cluster returned no slots")
	}
	host, _, hostErr := net.SplitHostPort(addr)
	m := make([]slotMapping, 0, vals.Len())
	for i := range vals.Len() {
		slotRange, err := vals.at(i).asArray()
		if err != nil {
			return nil, err
		}
		if slotRange.Len() < 3 {
			return nil, errors.New("redix: incomplete cluster slot range")
		}
		start, err := slotRange.at(0).toInt64()
		if err != nil {
			return nil, err
		}
		end, err := slotRange.at(1).toInt64()
		if err != nil {
			return nil, err
		}
		if start < 0 || end < start || end >= HashSlots {
			return nil, fmt.Errorf("redix: cluster invalid slot range %d-%d", start, end)
		}

		sm := slotMapping{start: int(start), end: int(end)}
		for j := 2; j < slotRange.Len(); j++ {
			node, err := slotRange.at(j).asArray()
			if err != nil {
				return nil, err
			}
			if node.Len() < 2 {
				return nil, errors.New("redix: incomplete cluster node")
			}
			nodeHost, err := node.at(0).toString()
			if err != nil && !errors.Is(err, ErrNil) {
				return nil, err
			}
			port, err := node.at(1).toInt64()
			if err != nil {
				return nil, err
			}
			if port < 1 || port > 65535 {
				return nil, fmt.Errorf("redix: cluster invalid node port %d", port)
			}
			if nodeHost == "" {
				if hostErr != nil {
					return nil, hostErr
				}
				nodeHost = host
			}
			sm.nodes = append(sm.nodes, net.JoinHostPort(nodeHost, strconv.Itoa(int(port))))
		}
		m = append(m, sm)
	}

	return m, nil
}
