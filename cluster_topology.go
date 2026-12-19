package redix

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
)

// Refresh updates the cluster's internal mapping of hash slots to redis node.
// It calls CLUSTER SLOTS on each known node until one of them succeeds.
func (c *Cluster) Refresh() error {
	return c.RefreshWithCtx(baseCtx())
}

type _RefreshCall struct {
	done chan struct{}
	err  error
}

// RefreshWithCtx is like Refresh with cancellation.
func (c *Cluster) RefreshWithCtx(ctx context.Context) error {
	if ctx == nil {
		ctx = baseCtx()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		if c.err != nil {
			err := c.err
			c.mu.Unlock()
			return err
		}
		if call := c.refreshCall; call != nil {
			c.mu.Unlock()
			select {
			case <-call.done:
				if (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return call.err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		call := &_RefreshCall{done: make(chan struct{})}
		c.refreshCall = call
		c.mu.Unlock()

		return c.runRefresh(ctx, call)
	}
}

func (c *Cluster) runRefresh(ctx context.Context, call *_RefreshCall) error {
	var err error
	defer func() {
		call.err = err
		c.mu.Lock()
		if c.refreshCall == call {
			c.refreshCall = nil
		}
		c.mu.Unlock()
		close(call.done)
	}()
	err = c.refresh(ctx)
	return err
}

func (c *Cluster) refresh(ctx context.Context) error {
	var failures []error
	for _, addr := range c.refreshNodes() {
		if err := ctx.Err(); err != nil {
			return err
		}
		m, err := c.getClusterSlots(ctx, addr)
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
		if log := c.log.debugLogger(ctx); log != nil {
			log.DebugContext(ctx, "redix: cluster refreshed", "masters", len(masters), "replicas", len(replicas))
		}
		if c.layoutRefresh != nil {
			c.layoutRefresh(old, mapping)
		}

		return nil
	}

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
	for _, node := range c.startupNodes {
		if !seen[node] {
			seen[node] = true
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// requestRefresh schedules a background refresh for an unmapped slot or MOVED.
// A new MOVED target is applied immediately.
func (c *Cluster) requestRefresh(re *_RedirError) {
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
	if c.refreshCall == nil {
		call := &_RefreshCall{done: make(chan struct{})}
		c.refreshCall = call
		go func() { c.reportClusterRefreshErr(c.runRefresh(baseCtx(), call)) }()
	}
}

type _SlotMapping struct {
	start, end int
	nodes      []string // master is always at [0]
}

func (c *Cluster) getClusterSlots(ctx context.Context, addr string) ([]_SlotMapping, error) {
	conn, err := c.getConnForAddr(ctx, addr)
	if err != nil {
		return nil, err
	}
	defer conn.CloseQuiet()

	host, _, hostErr := net.SplitHostPort(addr)
	useTLS := buildOptions(c.opts).tlsConfig != nil

	// Prefer CLUSTER SHARDS (Redis 7+ / Valkey). Fall back to CLUSTER SLOTS
	// when the server rejects SHARDS with a Redis error.
	if reply, err := conn.exec(ctx, rawCommand("CLUSTER", "SHARDS")); err == nil {
		if mappings, parseErr := parseClusterShards(reply, host, hostErr, useTLS); parseErr == nil {
			return mappings, nil
		}
	} else if !isServerError(err) {
		return nil, err
	}

	reply, err := conn.exec(ctx, rawCommand("CLUSTER", "SLOTS"))
	if err != nil {
		return nil, err
	}
	return parseClusterSlots(reply, host, hostErr)
}

func parseClusterShards(reply Value, fallbackHost string, hostErr error, useTLS bool) ([]_SlotMapping, error) {
	shards, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	if shards.Len() == 0 {
		return nil, errors.New("redix: cluster returned no shards")
	}

	var mappings []_SlotMapping
	for i := range shards.Len() {
		fields, err := respFieldMap(shards.at(i))
		if err != nil {
			return nil, err
		}
		slotsVal, ok := fields["slots"]
		if !ok {
			return nil, errors.New("redix: cluster shard missing slots")
		}
		nodesVal, ok := fields["nodes"]
		if !ok {
			return nil, errors.New("redix: cluster shard missing nodes")
		}

		slotNums, slotPresent, err := slotsVal.MGet[int64]()
		if err != nil {
			return nil, err
		}
		if len(slotNums) == 0 || len(slotNums)%2 != 0 {
			return nil, errors.New("redix: cluster shard has invalid slots list")
		}

		nodeItems, err := nodesVal.asArray()
		if err != nil {
			return nil, err
		}
		var master string
		var replicas []string
		for j := range nodeItems.Len() {
			nf, err := respFieldMap(nodeItems.at(j))
			if err != nil {
				return nil, err
			}
			role, _ := optionalMapString(nf, "role")
			health, _ := optionalMapString(nf, "health")
			if health == "failed" && role != "master" {
				continue
			}
			nodeHost, _ := optionalMapString(nf, "endpoint")
			if nodeHost == "" {
				nodeHost, _ = optionalMapString(nf, "ip")
			}
			if nodeHost == "" {
				if hostErr != nil {
					return nil, hostErr
				}
				nodeHost = fallbackHost
			}
			port, ok := shardNodePort(nf, useTLS)
			if !ok {
				return nil, errors.New("redix: cluster shard node missing valid port")
			}
			nodeAddr := net.JoinHostPort(nodeHost, strconv.Itoa(int(port)))
			if role == "master" && master == "" {
				master = nodeAddr
			} else {
				replicas = append(replicas, nodeAddr)
			}
		}
		if master == "" {
			return nil, errors.New("redix: cluster shard missing master node")
		}
		nodes := make([]string, 0, 1+len(replicas))
		nodes = append(nodes, master)
		nodes = append(nodes, replicas...)

		for k := 0; k < len(slotNums); k += 2 {
			if !slotPresent[k] || !slotPresent[k+1] {
				return nil, errors.New("redix: cluster shard has null slot bound")
			}
			start, end := slotNums[k], slotNums[k+1]
			if start < 0 || end < start || end >= HashSlots {
				return nil, fmt.Errorf("redix: cluster invalid slot range %d-%d", start, end)
			}
			mappings = append(mappings, _SlotMapping{
				start: int(start),
				end:   int(end),
				nodes: nodes,
			})
		}
	}
	if len(mappings) == 0 {
		return nil, errors.New("redix: cluster returned no slots")
	}
	return mappings, nil
}

func respFieldMap(v Value) (map[string]Value, error) {
	if v.Kind() == KindMap {
		return v.GetMap[string, Value]()
	}
	return v.GetMap[string, Value]()
}

func optionalMapString(fields map[string]Value, key string) (string, bool) {
	v, ok := fields[key]
	if !ok {
		return "", false
	}
	s, err := v.toString()
	if err != nil {
		return "", false
	}
	return s, true
}

func shardNodePort(fields map[string]Value, useTLS bool) (int64, bool) {
	keys := [2]string{"port", "tls-port"}
	if useTLS {
		keys = [2]string{"tls-port", "port"}
	}
	for _, k := range keys {
		if v, ok := fields[k]; ok {
			if port, err := v.toInt64(); err == nil && port >= 1 && port <= 65535 {
				return port, true
			}
		}
	}
	return 0, false
}

func parseClusterSlots(reply Value, host string, hostErr error) ([]_SlotMapping, error) {
	vals, err := reply.asArray()
	if err != nil {
		return nil, err
	}
	if vals.Len() == 0 {
		return nil, errors.New("redix: cluster returned no slots")
	}
	m := make([]_SlotMapping, 0, vals.Len())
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

		sm := _SlotMapping{start: int(start), end: int(end)}
		for j := 2; j < slotRange.Len(); j++ {
			node, err := slotRange.at(j).asArray()
			if err != nil {
				return nil, err
			}
			if node.Len() < 2 {
				return nil, errors.New("redix: incomplete cluster node")
			}
			nodeHost, err := node.at(0).toString()
			if err != nil && !errors.Is(err, _ErrNil) {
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
