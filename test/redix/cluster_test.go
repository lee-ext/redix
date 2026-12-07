//go:build redix_whitebox

package redix

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/fixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStandaloneRedis(t *testing.T) {
	cmd, port := StartServer(t, nil, "")
	defer cmd.Process.Kill() //nolint:errcheck
	port = ":" + port

	t.Run("refresh", func(t *testing.T) {
		c := &Cluster{
			StartupNodes: []string{port},
		}
		err := c.Refresh()
		if assert.Error(t, err, "Refresh") {
			assert.Contains(t, err.Error(), "redix: cluster all nodes failed")
			assert.Contains(t, err.Error(), "cluster support disabled", "expected redis error message")
		}
	})
}

func TestClusterRedis(t *testing.T) {
	fn, ports := StartCluster(t, nil)
	defer fn()
	for i, p := range ports {
		ports[i] = ":" + p
	}

	t.Run("refresh", func(t *testing.T) { testClusterRefresh(t, ports) })
	t.Run("typed queries", func(t *testing.T) { testClusterQueries(t, ports) })
	t.Run("RESP3", func(t *testing.T) {
		cluster, err := DialCluster(ports, DialReadTimeout(2*time.Second))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
		query, err := cluster.GetConn(t.Context())
		require.NoError(t, err)
		t.Cleanup(query.Close)

		const key = "cluster:resp3:hash"
		t.Cleanup(func() {
			_, err := cmdOnBorrowed(getConn(cluster), "DEL", key)
			require.NoError(t, err)
		})
		hsetRes := Cmd.Raw("HSET", key, "count", 42).Exec(query)
		require.NoError(t, hsetRes.Err())
		hgetallRes := Cmd.Raw("HGETALL", key).Exec(query)
		fields, err := hgetallRes.GetMap[string, int64]()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{"count": 42}, fields)
	})
	t.Run("sharded pubsub", func(t *testing.T) { testClusterShardPubSub(t, ports) })
	t.Run("needs refresh", func(t *testing.T) { testClusterNeedsRefresh(t, ports) })
	t.Run("close", func(t *testing.T) { testClusterClose(t, ports) })
	t.Run("closed refresh", func(t *testing.T) { testClusterClosedRefresh(t, ports) })
	t.Run("conn readonly no replica", func(t *testing.T) { testConnReadOnlyNoReplica(t, ports) })
	t.Run("conn bind", func(t *testing.T) { testConnBind(t, ports) })
	t.Run("conn blank do", func(t *testing.T) { testConnBlankDo(t, ports) })
	t.Run("read timeout", func(t *testing.T) { testClusterReadTimeout(t, ports) })
	t.Run("retry conn too many attempts", func(t *testing.T) { testRetryConnTooManyAttempts(t, ports) })
	t.Run("retry conn moved", func(t *testing.T) { testRetryConnMoved(t, ports) })
	t.Run("retry conn trigger refresh", func(t *testing.T) { testRetryConnTriggerRefreshes(t, ports) })
}

func testClusterShardPubSub(t *testing.T, ports []string) {
	cluster, err := DialCluster(ports, DialConnectTimeout(2*time.Second), DialReadTimeout(2*time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	reply, err := cmdOnBorrowed(getConn(cluster), "COMMAND", "INFO", "SSUBSCRIBE")
	require.NoError(t, err)
	if reply.([]any)[0] == nil {
		t.Skip("server does not support sharded Pub/Sub")
	}

	const first, second = "{shard-events}:orders", "{shard-events}:invoices"
	const payload = "42"
	publish := func(want int64) {
		t.Helper()
		count, err := cmdOnBorrowed(getConn(cluster), "SPUBLISH", first, payload)
		require.NoError(t, err)
		require.Equal(t, want, count)
	}
	subConn, err := cluster.GetConn(t.Context())
	require.NoError(t, err)
	sub, err := PubSub.SSubscribe(subConn, first, second)
	require.NoError(t, err)
	defer func() {
		if subConn.conn != nil {
			subConn.Close()
		}
	}()
	receive := func(want PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		require.NoError(t, err)
		require.Equal(t, want, event)
		require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	ack := func(action, channel string, count int) {
		t.Helper()
		receive(Subscribe{Action: action, Channel: channel, Count: count})
	}

	ack("ssubscribe", first, 1)
	ack("ssubscribe", second, 2)
	publish(1)
	receive(PubSubMsg{Channel: first, Data: []byte(payload)})
	require.NoError(t, sub.SUnsubscribe(second))
	ack("sunsubscribe", second, 1)
	require.NoError(t, sub.SUnsubscribe())
	ack("sunsubscribe", first, 0)
	publish(0)

	// Close with live subscriptions and an unread message. The same socket
	// must be usable for ordinary commands when borrowed again.
	require.NoError(t, sub.SSubscribe(first))
	ack("ssubscribe", first, 1)
	require.NoError(t, sub.Subscribe(second))
	ack("subscribe", second, 1)
	publish(1)
	conn := subConn.conn.(*clusterConn)
	previous := conn.rc.(*activeConn).pc.c
	subConn.Close()
	subConn = Conn{}

	query := getConn(cluster)
	t.Cleanup(query.Close)
	require.NoError(t, query.Bind(first))
	require.Same(t, previous, query.conn.(*clusterConn).rc.(*activeConn).pc.c)
	pingRes := Cmd.Raw("PING").Exec(query)
	pong, _, err := pingRes.Get[string]()
	require.NoError(t, err)
	require.Equal(t, "PONG", pong)
	publish(0)
}

func testClusterQueries(t *testing.T, ports []string) {
	cluster, err := DialCluster(ports, DialConnectTimeout(2*time.Second), DialReadTimeout(2*time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })

	first, second := "{typed-a}:value", "{typed-b}:value"
	require.NotEqual(t, Slot(first), Slot(second))
	for _, key := range []string{first, second} {
		t.Cleanup(func() {
			_, err := cmdOnBorrowed(getConn(cluster), "DEL", key)
			require.NoError(t, err)
		})
	}
	_, err = cmdOnBorrowed(getConn(cluster), "SET", first, "hello")
	require.NoError(t, err)
	_, err = cmdOnBorrowed(getConn(cluster), "SET", second, 42)
	require.NoError(t, err)

	t.Run("typed query", func(t *testing.T) {
		conn := getConn(cluster)
		t.Cleanup(conn.Close)
		getRes := Cmd.Raw("GET", []byte(second)).Exec(conn)
		number, present, err := getRes.Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, int64(42), number)
	})

	t.Run("list pop routes by the first key", func(t *testing.T) {
		const ready, retry = "{typed-b}:ready", "{typed-b}:retry"
		t.Cleanup(func() {
			_, err := cmdOnBorrowed(getConn(cluster), "DEL", ready, retry)
			require.NoError(t, err)
		})
		_, err := cmdOnBorrowed(getConn(cluster), "RPUSH", retry, "10", "20")
		require.NoError(t, err)

		conn, err := cluster.GetConn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		lmPopRes := Cmd.LMPop("LEFT", ready, retry).Count(2).Exec(conn)
		row, present, err := lmPopRes.MGet[int64]()
		require.NoError(t, err)
		require.Equal(t, T2[string, []int64]{V0: retry, V1: []int64{10, 20}}, row)
		require.Equal(t, []bool{true, true}, present)
	})

	t.Run("pipeline", func(t *testing.T) {
		conn := getConn(cluster)
		t.Cleanup(conn.Close)
		require.NoError(t, conn.Bind(first))
		getRes := Cmd.Raw("GET", first).Exec(conn)
		value, present, err := getRes.Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "hello", value)
		require.NoError(t, conn.Send("GET", first))
		require.NoError(t, conn.Send("MGET", first, "{typed-a}:missing"))
		require.NoError(t, conn.Flush())

		value, present, err = conn.Receive().Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "hello", value)
		values, presentItems, err := conn.Receive().MGet[string]()
		require.NoError(t, err)
		require.Equal(t, []string{"hello", ""}, values)
		require.Equal(t, []bool{true, false}, presentItems)
	})

	for _, stats := range cluster.Stats() {
		require.Equal(t, stats.ActiveCount, stats.IdleCount)
	}

	// Route the first command to a different node to exercise MOVED with Do.
	slot := Slot(first)
	cluster.mu.Lock()
	owner := cluster.mapping[slot][0]
	for addr := range cluster.masters {
		if addr != owner {
			cluster.mapping[slot] = []string{addr}
			break
		}
	}
	cluster.mu.Unlock()

	reply, err := cmdOnBorrowed(getConn(cluster), "GET", first)
	require.NoError(t, err)
	value, err := stringReply(reply)
	require.NoError(t, err)
	require.Equal(t, "hello", value)
	_, err = cmdOnBorrowed(getConn(cluster), "MGET", first, second)
	require.True(t, IsCrossSlot(err), "MGET across slots: %v", err)
}

func TestClusterRedisWithReplica(t *testing.T) {
	fn, ports := StartClusterWithReplicas(t, nil)
	defer fn()
	for i, p := range ports {
		ports[i] = ":" + p
	}

	t.Run("refresh startup nodes a replica", func(t *testing.T) { testClusterRefreshStartWithReplica(t, ports) })
	t.Run("conn readonly", func(t *testing.T) { testConnReadOnlyWithReplicas(t, ports) })
	t.Run("layout refresh", func(t *testing.T) { testLayoutRefreshWithReplica(t, ports) })
	t.Run("layout moved", func(t *testing.T) { testLayoutMovedWithReplica(t, ports) })
}

func assertMapping(t *testing.T, mapping [HashSlots][]string, masterPorts, replicaPorts []string) {
	expectedMappingNodes := 1 // at least a master node
	if len(replicaPorts) > 0 {
		// if there are replicas, then we expected 2 mapping nodes (master+replica)
		expectedMappingNodes = 2
	}
	for _, maps := range mapping {
		if assert.Equal(t, expectedMappingNodes, len(maps), "Mapping has %d node(s)", expectedMappingNodes) {
			if assert.NotEmpty(t, maps[0]) {
				split := strings.Index(maps[0], ":")
				assert.Contains(t, masterPorts, maps[0][split:], "expected master")
			}
			if len(maps) > 1 && assert.NotEmpty(t, maps[1]) {
				split := strings.Index(maps[1], ":")
				assert.Contains(t, replicaPorts, maps[1][split:], "expected replica")
			}
		}
	}
}

func testLayoutRefreshWithReplica(t *testing.T, ports []string) {
	var count int
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		LayoutRefresh: func(old, new [HashSlots][]string) {
			for slot, maps := range old {
				assert.Len(t, maps, 0, "slot %d", slot)
			}
			for slot, maps := range new {
				assert.Len(t, maps, 2, "slot %d", slot)
			}
			count++
		},
	}
	defer func() { _ = c.Close() }()

	// LayoutRefresh is called synchronously when Refresh call is explicit
	require.NoError(t, c.Refresh())
	require.Equal(t, count, 1)
}

func testLayoutMovedWithReplica(t *testing.T, ports []string) {
	var count int64
	done := make(chan bool, 1)
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		LayoutRefresh: func(old, new [HashSlots][]string) {
			for slot, maps := range old {
				if slot == 15495 { // slot of key "a"
					assert.Len(t, maps, 1, "slot %d", slot)
					continue
				}
				assert.Len(t, maps, 0, "slot %d", slot)
			}
			for slot, maps := range new {
				assert.Len(t, maps, 2, "slot %d", slot)
			}
			atomic.AddInt64(&count, 1)
			done <- true
		},
	}
	defer func() { _ = c.Close() }()

	conn := getConn(c).conn.(*clusterConn)
	defer func() { _ = conn.Close() }()

	// Bind to the startup node before asking for a key in another node's slot.
	_, _, err := conn.bind(baseCtx(), -1)
	require.NoError(t, err)
	_, err = conn.Do("GET", "a")
	require.ErrorContains(t, err, "MOVED")

	// LayoutRefresh call might not have completed yet, so wait for the channel
	// receive, or fail after a second.
	waitForClusterRefresh(c, nil)

	select {
	case <-time.After(time.Second):
		require.Fail(t, "LayoutRefresh call not done after timeout")
	case <-done:
		count := atomic.LoadInt64(&count)
		require.Equal(t, int(count), 1)
	}
}

func testClusterRefresh(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[0]},
	}
	defer func() { _ = c.Close() }()

	err := c.Refresh()
	if assert.NoError(t, err, "Refresh") {
		assertMapping(t, c.mapping, ports, nil)
	}
}

func testClusterRefreshStartWithReplica(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[len(ports)-1]}, // last port is a replica
	}
	defer func() { _ = c.Close() }()

	err := c.Refresh()
	if assert.NoError(t, err, "Refresh") {
		assertMapping(t, c.mapping, ports[:NumClusterNodes], ports[NumClusterNodes:])
	}
}

func TestClusterRefreshAllFail(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return fixture.Error("nope")
	})
	defer s.Close()

	c := &Cluster{
		StartupNodes: []string{s.Addr},
		DialOptions:  []DialOption{DialProtocol(RESP2)},
	}
	defer func() { _ = c.Close() }()

	if err := c.Refresh(); assert.Error(t, err, "Refresh") {
		assert.Contains(t, err.Error(), "all nodes failed", "expected message")
		assert.Contains(t, err.Error(), "nope", "expected server message")
	}
	require.NoError(t, c.Close(), "Close")
}

func TestClusterNoNode(t *testing.T) {
	c := &Cluster{}
	defer func() { _ = c.Close() }()

	conn := getConn(c).conn.(*clusterConn)
	_, err := conn.Do("A")
	if assert.Error(t, err, "Do") {
		assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
	if err := conn.bindKeys(baseCtx()); assert.Error(t, err, "Bind without key") {
		assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
	if err := conn.bindKeys(baseCtx(), "A"); assert.Error(t, err, "Bind with key") {
		assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
}

func testClusterNeedsRefresh(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
	}
	defer func() { _ = c.Close() }()

	conn := getConn(c).conn.(*clusterConn)
	defer func() { _ = conn.Close() }()

	// at this point, no mapping is stored
	c.mu.Lock()
	for i, v := range c.mapping {
		if !assert.Empty(t, v, "No addr for %d", i) {
			break
		}
	}
	c.mu.Unlock()

	// calling Do may or may not generate a MOVED error (it will get a
	// random node, because no mapping is known yet)
	_, _ = conn.Do("GET", "b")

	waitForClusterRefresh(c, func() {
		for i, v := range c.mapping {
			if !assert.NotEmpty(t, v, "Addr for %d", i) {
				break
			}
		}
	})
}

func testClusterClose(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		DialOptions:  []DialOption{DialConnectTimeout(2 * time.Second)},
		CreatePool:   createPool,
	}
	defer func() { _ = c.Close() }()

	require.NoError(t, c.Refresh())

	// get some connections before closing
	connUnbound := getConn(c).conn
	defer func() { _ = connUnbound.Close() }()

	connBound := getConn(c).conn.(*clusterConn)
	defer func() { _ = connBound.Close() }()
	_ = connBound.bindKeys(baseCtx(), "b")

	connRetry := getConn(c).conn
	defer func() { _ = connRetry.Close() }()
	connRetry, _ = newRetryConn(connRetry, 3, time.Millisecond)

	// close the cluster and check that all API works as expected
	assert.NoError(t, c.Close(), "Close")

	if err := c.Close(); assert.Error(t, err, "Close after Close") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if conn := getConn(c).conn; assert.Error(t, conn.Err(), "GetConn after Close") {
		assert.Contains(t, conn.Err().Error(), "redix: cluster closed", "expected message")
	}
	if _, err := c.Dial(); assert.Error(t, err, "Dial after Close") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if err := c.Refresh(); assert.Error(t, err, "Refresh after Close") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}

	if _, err := connUnbound.Do("SET", "a", 1); assert.Error(t, err, "unbound connection Do") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	// connection was bound pre-cluster-close, so it already has a valid connection
	if _, err := connBound.Do("SET", "b", 1); assert.NoError(t, err, "bound connection Do") {
		err = connBound.Close()
		assert.NoError(t, err)
	}
	if _, err := connRetry.Do("GET", "a"); assert.Error(t, err, "retry connection Do") {
		assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}

	// Stats still works after Close
	stats := c.Stats()
	assert.True(t, len(stats) > 0)
}

func testClusterClosedRefresh(t *testing.T, ports []string) {
	c := &Cluster{StartupNodes: ports}
	conn := getConn(c).conn
	defer func() { _ = conn.Close() }()

	require.NoError(t, c.Close())
	_, err := conn.Do("SET", "a", 1)
	require.ErrorContains(t, err, "redix: cluster closed")
	require.ErrorContains(t, c.Refresh(), "redix: cluster closed")

	c.mu.RLock()
	defer c.mu.RUnlock()
	require.False(t, c.refreshing)
}

func TestClusterPoolDiscardsBrokenConnection(t *testing.T) {
	for _, wait := range []time.Duration{0, time.Second} {
		t.Run(wait.String(), func(t *testing.T) {
			client, peer := net.Pipe()
			defer peer.Close()
			broken := newConn(client, RESP2, 0, 0)
			require.NoError(t, broken.Close())

			pool := &Pool{MaxIdle: 1, dialFn: func() (connWithCtx, error) { return broken, nil }}
			t.Cleanup(func() { require.NoError(t, pool.Close()) })
			c := &Cluster{PoolWaitTime: wait}
			conn, err := c.getFromPool(baseCtx(), pool)
			require.ErrorIs(t, err, broken.Err())
			require.Nil(t, conn)
			require.Zero(t, pool.ActiveCount())
		})
	}
}

func TestGetPoolTimedOut(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return nil
	})
	defer s.Close()

	p := &Pool{
		MaxActive: 1,
		dialFn: func() (connWithCtx, error) {
			return dial("tcp", s.Addr, DialProtocol(RESP2))
		},
		Wait: true,
	}
	c := Cluster{
		PoolWaitTime: 100 * time.Millisecond,
	}
	defer func() { _ = c.Close() }()

	conn, err := c.getFromPool(baseCtx(), p)
	if assert.NoError(t, err) {
		defer func() { _ = conn.Close() }()
	}

	// second connection should be failed because we only have 1 MaxActive
	start := time.Now()
	_, err = c.getFromPool(baseCtx(), p)
	if assert.Error(t, err) {
		assert.Equal(t, context.DeadlineExceeded, err)
		assert.True(t, time.Since(start) >= 100*time.Millisecond)
	}
}

// TestGetPoolWaitOnFull test that we could get the connection when the pool
// is full and we can wait for it
func TestGetPoolWaitOnFull(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return nil
	})
	defer s.Close()

	var (
		usageTime = 100 * time.Millisecond // how long the connection will be used
		waitTime  = 3 * usageTime          // how long we want to wait
	)

	p := &Pool{
		MaxActive: 1,
		dialFn: func() (connWithCtx, error) {
			return dial("tcp", s.Addr, DialProtocol(RESP2))
		},
		Wait: true,
	}
	c := Cluster{
		PoolWaitTime: waitTime,
	}
	defer func() { _ = c.Close() }()

	// first connection OK
	conn, err := c.getFromPool(baseCtx(), p)
	assert.NoError(t, err)

	// second connection should be failed because we only have 1 MaxActive
	start := time.Now()
	_, err = c.getFromPool(baseCtx(), p)
	if assert.Error(t, err) {
		assert.Equal(t, context.DeadlineExceeded, err)
		assert.True(t, time.Since(start) >= waitTime)
	}

	go func() {
		time.Sleep(usageTime) // sleep before close, to simulate waiting for connection
		_ = conn.Close()
	}()

	start = time.Now()
	conn2, err := c.getFromPool(baseCtx(), p)
	if assert.NoError(t, err) {
		assert.True(t, time.Since(start) >= usageTime)
	}
	_ = conn2.Close()
}

func createPool(addr string, opts ...DialOption) (*Pool, error) {
	return &Pool{
		MaxIdle:     5,
		MaxActive:   10,
		IdleTimeout: time.Minute,
		dialFn: func() (connWithCtx, error) {
			return dial("tcp", addr, opts...)
		},
		TestOnBorrow: func(c Conn, _ time.Time) error {
			pingRes := Cmd.Raw("PING").Exec(c)
			return pingRes.Err()
		},
	}, nil
}

// waits for a running Cluster.refresh call to complete before calling fn.
// Note that fn is called while the Cluster's lock is held - to just wait
// for refresh to complete and continue without holding the lock, simply
// pass nil as fn - the lock is released before this call returns.
func waitForClusterRefresh(cluster *Cluster, fn func()) {
	// wait for refreshing to become false again
	cluster.mu.Lock()
	for cluster.refreshing {
		cluster.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		cluster.mu.Lock()
	}
	if fn != nil {
		fn()
	}
	cluster.mu.Unlock()
}

func TestClusterCommands(t *testing.T) {
	fn, ports := StartCluster(t, nil)
	defer fn()

	for i, p := range ports {
		ports[i] = ":" + p
	}
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []DialOption{DialConnectTimeout(2 * time.Second)},
		CreatePool:   createPool,
	}
	defer func() { _ = c.Close() }()

	require.NoError(t, c.Refresh(), "Refresh")

	t.Run("pubsub", func(t *testing.T) { runPubSubCommands(t, c) })
	t.Run("stream", func(t *testing.T) { runStreamCommands(t, c) })
	t.Run("script", func(t *testing.T) { runScriptCommands(t, c) })
	t.Run("transaction", func(t *testing.T) { runTransactionsCommands(t, c) })
	t.Run("cross-slot on one node", func(t *testing.T) {
		const first, second = "s{b}", "s{bcd}"
		firstSlot, secondSlot := Slot(first), Slot(second)
		c.mu.RLock()
		firstNodes, secondNodes := c.mapping[firstSlot], c.mapping[secondSlot]
		c.mu.RUnlock()
		require.NotEqual(t, firstSlot, secondSlot)
		require.NotEmpty(t, firstNodes)
		require.Equal(t, firstNodes, secondNodes)

		_, err := cmdOnBorrowed(getConn(c), "MGET", first, second)
		require.True(t, IsCrossSlot(err), "%v", err)
	})
}

func runTransactionsCommands(t *testing.T, c *Cluster) {
	conn := getConn(c).conn.(*clusterConn)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.bindKeys(baseCtx(), "tr{a}1", "tr{a}2"), "Bind")

	_, err := conn.Do("WATCH", "tr{a}1")
	assert.NoError(t, err, "WATCH")
	_, err = conn.Do("MULTI")
	assert.NoError(t, err, "MULTI")
	_, err = conn.Do("SET", "tr{a}1", "a")
	assert.NoError(t, err, "SET 1")
	_, err = conn.Do("SET", "tr{a}2", "b")
	assert.NoError(t, err, "SET 2")
	_, err = conn.Do("EXEC")
	assert.NoError(t, err, "EXEC")

	reply, err := conn.Do("MGET", "tr{a}1", "tr{a}2")
	require.NoError(t, err, "MGET")
	values, present, err := receivedRes(reply, nil).MGet[string]()
	require.NoError(t, err, "MGET")
	require.Equal(t, []string{"a", "b"}, values)
	require.Equal(t, []bool{true, true}, present)
}

func runPubSubCommands(t *testing.T, c *Cluster) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	subConn, err := c.GetConn(ctx)
	require.NoError(t, err)
	defer subConn.Close()
	sub, err := PubSub.PSubscribeWithCtx(ctx, subConn, "ev*")
	require.NoError(t, err)
	receive := func(want PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		require.NoError(t, err)
		require.Equal(t, want, event)
		require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	receive(Subscribe{Action: "psubscribe", Channel: "ev*", Count: 1})
	require.NoError(t, sub.Subscribe("e1"))
	receive(Subscribe{Action: "subscribe", Channel: "e1", Count: 2})

	_, err = cmdOnBorrowed(getConn(c), "PUBLISH", "ev1", "a")
	require.NoError(t, err)
	receive(PubSubMsg{Channel: "ev1", Pattern: "ev*", Data: []byte("a")})
	_, err = cmdOnBorrowed(getConn(c), "PUBLISH", "e1", "b")
	require.NoError(t, err)
	receive(PubSubMsg{Channel: "e1", Data: []byte("b")})

	require.NoError(t, sub.Ping("ready"))
	receive(PubSubPong{Data: "ready"})
	require.NoError(t, sub.Unsubscribe())
	receive(Subscribe{Action: "unsubscribe", Channel: "e1", Count: 1})
	require.NoError(t, sub.PUnsubscribe())
	receive(Subscribe{Action: "punsubscribe", Channel: "ev*", Count: 0})
}

func runStreamCommands(t *testing.T, c *Cluster) {
	const key = "{events}:orders"
	const otherKey = "{events}:invoices"
	t.Cleanup(func() {
		_, err := cmdOnBorrowed(getConn(c), "DEL", key, otherKey)
		assert.NoError(t, err)
	})

	writer := getConn(c)
	defer writer.Close()
	require.NoError(t, Stream.CreateGroupWithCtx(t.Context(), writer, key, "workers", "0", true))
	id, err := Stream.AddWithCtx(t.Context(), writer, key, "*", "name", "order")
	require.NoError(t, err)
	otherID, err := Stream.AddWithCtx(t.Context(), writer, otherKey, "*", "name", "invoice")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	reader, err := c.GetConn(ctx)
	require.NoError(t, err)
	defer reader.Close()
	cursor := StreamCursor{Key: key, ID: "0"}
	batches, err := Stream.ReadWithCtx(ctx, reader, 1, 0, cursor, StreamCursor{Key: otherKey, ID: "0"}).Receive()
	require.NoError(t, err)
	require.Len(t, batches, 2)
	require.Equal(t, key, batches[0].Name)
	require.Equal(t, id, batches[0].Msgs[0].ID)
	require.Equal(t, otherKey, batches[1].Name)
	require.Equal(t, otherID, batches[1].Msgs[0].ID)

	_, err = Stream.ReadWithCtx(ctx, reader, 0, 0, cursor, StreamCursor{Key: "{elsewhere}:events", ID: "0"}).Receive()
	require.True(t, IsCrossSlot(err), "%v", err)

	cursor.ID = ">"
	batches, err = Stream.ReadGroupWithCtx(ctx, reader, "workers", "worker-1", 0, 0, cursor).Receive()
	require.NoError(t, err)
	require.Equal(t, []StreamBatch{{Name: key, Msgs: []StreamMsg{
		{ID: id, Fields: []T2[string, []byte]{{V0: "name", V1: []byte("order")}}},
	}}}, batches)
	acknowledged, err := Stream.AckWithCtx(ctx, reader, key, "workers", id)
	require.NoError(t, err)
	require.EqualValues(t, 1, acknowledged)
}

func runScriptCommands(t *testing.T, c *Cluster) {
	const key1, key2 = "scr{a}1", "scr{a}2"
	script := Script.Lua(2, `
		redis.call("SET", KEYS[1], ARGV[1])
		redis.call("SET", KEYS[2], ARGV[2])
		return 1
	`)

	conn := getConn(c)
	defer conn.Close()

	evalRes := Cmd.Eval(script, key1, key2, "x", "y").Exec(conn)
	result, present, err := evalRes.Get[int64]()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 1, result)

	getRes := Cmd.Raw("GET", key2).Exec(conn)
	value, present, err := getRes.Get[string]()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "y", value)

	require.NoError(t, script.SendHash(conn, key1, key2, "x", "y"))
	require.NoError(t, conn.Flush())
	result, present, err = conn.Receive().Get[int64]()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 1, result)

	evalRes2 := Cmd.Eval(script, key1, "scr{b}2", "x", "y").Exec(conn)
	_, _, err = evalRes2.Get[int64]()
	require.True(t, IsCrossSlot(err), "%v", err)
	delRes := Cmd.Raw("DEL", key1, key2).Exec(conn)
	err = delRes.Err()
	require.NoError(t, err)
}
