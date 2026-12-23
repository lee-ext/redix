package redix

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"time"
)

const _RefreshCooldown = 500 * time.Millisecond

// Refresh reloads the cluster topology from known nodes, preferring CLUSTER SHARDS
// and falling back to CLUSTER SLOTS when unsupported.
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
		c.lastRefresh = _NowFunc()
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

		next := &_ClusterState{
			masters:  make(map[string]bool),
			replicas: make(map[string]bool),
		}
		for _, sm := range m {
			next.masters[sm.nodes[0]] = true
			for _, replica := range sm.nodes[1:] {
				next.replicas[replica] = true
			}
			for slot := sm.start; slot <= sm.end; slot++ {
				next.mapping[slot] = sm.nodes
			}
		}

		c.mu.Lock()
		if c.err != nil {
			err := c.err
			c.mu.Unlock()
			return err
		}
		oldState := c.state.Swap(next)
		var unused []*Pool
		for addr, pool := range c.pools {
			if !next.masters[addr] && !next.replicas[addr] {
				unused = append(unused, pool)
				delete(c.pools, addr)
			}
		}
		c.mu.Unlock()

		for _, pool := range unused {
			_ = pool.Close()
		}
		if log := c.log.debugLogger(ctx); log != nil {
			log.DebugContext(ctx, "redix: cluster refreshed", "masters", len(next.masters), "replicas", len(next.replicas))
		}
		if c.layoutRefresh != nil {
			var oldMapping [HashSlots][]string
			if oldState != nil {
				oldMapping = oldState.mapping
			}
			c.layoutRefresh(oldMapping, next.mapping)
		}

		return nil
	}

	return errors.Join(append([]error{errors.New("redix: cluster all nodes failed")}, failures...)...)
}

func (c *Cluster) refreshNodes() []string {
	st := c.state.Load()
	seen := make(map[string]bool)
	var nodes []string
	if st != nil {
		for _, group := range []map[string]bool{st.masters, st.replicas} {
			start := len(nodes)
			for node := range group {
				if !seen[node] {
					seen[node] = true
					nodes = append(nodes, node)
				}
			}
			if sub := nodes[start:]; len(sub) > 1 {
				rand.Shuffle(len(sub), func(i, j int) { sub[i], sub[j] = sub[j], sub[i] })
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
		// Update the mapping only if the master address has changed, so a MOVED
		// from a replica or random node does not clobber known replicas.
		cur := c.state.Load()
		if cur != nil {
			if current := cur.mapping[re.NewSlot]; len(current) > 0 && current[0] == re.Addr {
				return
			}
		}
		next := &_ClusterState{}
		if cur != nil {
			*next = *cur
		}
		next.mapping[re.NewSlot] = []string{re.Addr}
		c.state.Store(next)
	} else if !c.lastRefresh.IsZero() && _NowFunc().Sub(c.lastRefresh) < _RefreshCooldown {
		return
	}
	if c.refreshCall == nil {
		if c.bgCtx == nil {
			c.bgCtx, c.bgCancel = context.WithCancel(baseCtx())
		}
		bgCtx := c.bgCtx
		call := &_RefreshCall{done: make(chan struct{})}
		c.refreshCall = call
		go func() {
			err := c.runRefresh(bgCtx, call)
			if errors.Is(err, context.Canceled) && bgCtx.Err() != nil {
				return
			}
			c.reportClusterRefreshErr(err)
		}()
	}
}

type _SlotMapping struct {
	start, end int
	nodes      []string // [master, replicas...]
}

func (c *Cluster) getClusterSlots(ctx context.Context, addr string) ([]_SlotMapping, error) {
	conn, err := c.getConnForAddr(ctx, addr)
	if err != nil {
		return nil, err
	}
	defer conn.CloseQuiet()

	host, _, hostErr := net.SplitHostPort(addr)
	useTLS := c.isTLS()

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

func (c *Cluster) isTLS() bool {
	c.mu.RLock()
	checked, useTLS := c.tlsChecked, c.useTLS
	c.mu.RUnlock()
	if checked {
		return useTLS
	}
	useTLS = len(c.opts) > 0 && buildOptions(c.opts).tlsConfig != nil
	c.mu.Lock()
	if !c.tlsChecked {
		c.useTLS = useTLS
		c.tlsChecked = true
	}
	useTLS = c.useTLS
	c.mu.Unlock()
	return useTLS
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
