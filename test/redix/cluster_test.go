//go:build redix_whitebox

package redix

import (
	"context"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
	"github.com/lee-ext/redix/test/fixture"
)

func TestStandaloneRedis(t *testing.T) {
	cmd, port := StartServer(t, nil, "")
	defer cmd.Process.Kill() //nolint:errcheck
	port = ":" + port

	t.Run("refresh", func(t *testing.T) {
		c := &Cluster{
			startupNodes: []string{port},
		}
		err := c.Refresh()
		if check.Assert.Error(t, err, "Refresh") {
			check.Assert.Contains(t, err.Error(), "redix: cluster all nodes failed")
			check.Assert.Contains(t, err.Error(), "cluster support disabled", "expected redis error message")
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
	t.Run("tx batch", func(t *testing.T) {
		cluster, err := DialCluster(ports, WithReadTimeout(2*time.Second))
		check.Require.NoError(t, err)
		defer cluster.Close()
		for _, key := range []string{"tx:{a}", "tx:{b}"} {
			// The first command has no key. MULTI must still go to the owner.
			tx := Tx.Batch(Cmd.Raw("ECHO", "hello"), Cmd.Set(key, "42"), Cmd.Get(key), Cmd.Del(key))
			values, _, err := tx.ExecWithCtx(t.Context(), cluster).MGet[string]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, []string{"hello", "OK", "42", "1"}, values)
		}
		cross := Tx.Batch(Cmd.Get("tx:{a}"), Cmd.Get("tx:{b}")).Exec(cluster)
		check.Require.True(t, IsCrossSlot(cross.Err()), "%v", cross.Err())
	})
	t.Run("executor", func(t *testing.T) {
		// A Cluster without a custom factory must use node pools too.
		cluster := &Cluster{startupNodes: ports}
		defer cluster.Close()
		check.Require.NoError(t, cluster.Refresh())
		for _, key := range []string{"exec:{a}", "exec:{b}"} {
			set := Cmd.Set(key, key).Exec(cluster)
			_, _, err := set.Get[string]()
			check.Require.NoError(t, err)
			get := Cmd.Get(key).ExecWithCtx(t.Context(), cluster)
			got, _, err := get.Get[string]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, key, got)
			del := Cmd.Raw("DEL", key).Exec(cluster)
			check.Require.NoError(t, del.Err())
		}
		stats := cluster.Stats()
		check.Require.True(t, len(stats) >= 2)
		for _, node := range stats {
			check.Require.Equal(t, 1, node.IdleCount)
			check.Require.Equal(t, node.ActiveCount, node.IdleCount)
		}
	})
	t.Run("RESP3", func(t *testing.T) {
		cluster, err := DialCluster(ports, WithReadTimeout(2*time.Second))
		check.Require.NoError(t, err)
		t.Cleanup(func() { check.Require.NoError(t, cluster.Close()) })
		query, err := cluster.GetConnWithCtx(t.Context())
		check.Require.NoError(t, err)
		t.Cleanup(query.CloseQuiet)

		const key = "cluster:resp3:hash"
		t.Cleanup(func() {
			_, err := cmdOnBorrowed(getConn(cluster), "DEL", key)
			check.Require.NoError(t, err)
		})
		hsetRes := Cmd.Raw("HSET", key, "count", 42).Exec(query)
		check.Require.NoError(t, hsetRes.Err())
		hgetallRes := Cmd.Raw("HGETALL", key).Exec(query)
		fields, err := hgetallRes.GetMap[string, int64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, map[string]int64{"count": 42}, fields)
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
	// Run last because this changes the original three-way split.
	t.Run("slot migration", func(t *testing.T) { testSlotMigration(t, ports) })
}

func requireClusterPubSubMsg(t *testing.T, sub *PubSubReceiver, channel, pattern, payload string) {
	t.Helper()
	event, err := sub.Receive()
	check.Require.NoError(t, err)
	msg, ok := event.(PubSubMsg)
	check.Require.True(t, ok, "expected PubSubMsg, got %T", event)
	check.Require.Equal(t, "message", msg.PubSubKind())
	check.Require.Equal(t, channel, msg.Channel)
	check.Require.Equal(t, pattern, msg.Pattern)
	got, err := msg.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, payload, got)
	data, err := msg.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte(payload), data)
}

func testClusterShardPubSub(t *testing.T, ports []string) {
	cluster, err := DialCluster(ports, WithConnectTimeout(2*time.Second), WithReadTimeout(2*time.Second))
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, cluster.Close()) })

	const first, second = "{shard-events}:orders", "{shard-events}:invoices"
	const payload = "42"
	publish := func(want int64) {
		t.Helper()
		count, err := cmdOnBorrowed(getConn(cluster), "SPUBLISH", first, payload)
		check.Require.NoError(t, err)
		check.Require.Equal(t, want, count)
	}
	subConn, err := cluster.GetConnWithCtx(t.Context())
	check.Require.NoError(t, err)
	sub, err := PubSub.SSubscribe(subConn, first, second)
	check.Require.NoError(t, err)
	defer func() {
		if subConn != nil {
			subConn.Close()
		}
	}()
	ack := func(action, channel string, count int) {
		t.Helper()
		event, err := sub.Receive()
		check.Require.NoError(t, err)
		check.Require.Equal(t, PubSubAck{Action: action, Channel: channel, Count: count}, event)
		check.Require.Equal(t, action, event.PubSubKind())
	}

	ack("ssubscribe", first, 1)
	ack("ssubscribe", second, 2)
	publish(1)
	requireClusterPubSubMsg(t, sub, first, "", payload)
	check.Require.NoError(t, sub.SUnsubscribe(second))
	ack("sunsubscribe", second, 1)
	check.Require.NoError(t, sub.SUnsubscribe())
	ack("sunsubscribe", first, 0)
	publish(0)

	// Close with live subscriptions and an unread message. The same socket
	// must be usable for ordinary commands when borrowed again.
	check.Require.NoError(t, sub.SSubscribe(first))
	ack("ssubscribe", first, 1)
	check.Require.NoError(t, sub.Subscribe(second))
	ack("subscribe", second, 1)
	publish(1)
	conn := subConn.(*_ClusterConn)
	previous := conn.conn.pc.c
	subConn.Close()
	subConn = nil

	query := getConn(cluster)
	t.Cleanup(query.CloseQuiet)
	check.Require.NoError(t, query.Bind(first))
	check.Require.True(t, previous == query.(*_ClusterConn).conn.pc.c, "want identical pointers")
	pingRes := Cmd.Raw("PING").Exec(query)
	pong, _, err := pingRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "PONG", pong)
	publish(0)
}

func testClusterQueries(t *testing.T, ports []string) {
	cluster, err := DialCluster(ports, WithConnectTimeout(2*time.Second), WithReadTimeout(2*time.Second))
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, cluster.Close()) })

	first, second := "{typed-a}:value", "{typed-b}:value"
	check.Require.True(t, Slot(first) != Slot(second))
	for _, key := range []string{first, second} {
		t.Cleanup(func() {
			_, err := cmdOnBorrowed(getConn(cluster), "DEL", key)
			check.Require.NoError(t, err)
		})
	}
	_, err = cmdOnBorrowed(getConn(cluster), "SET", first, "hello")
	check.Require.NoError(t, err)
	_, err = cmdOnBorrowed(getConn(cluster), "SET", second, 42)
	check.Require.NoError(t, err)

	t.Run("typed query", func(t *testing.T) {
		conn := getConn(cluster)
		t.Cleanup(conn.CloseQuiet)
		getRes := Cmd.Raw("GET", []byte(second)).Exec(conn)
		number, present, err := getRes.Get[int64]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, int64(42), number)
	})

	t.Run("list pop routes by the first key", func(t *testing.T) {
		const ready, retry = "{typed-b}:ready", "{typed-b}:retry"
		t.Cleanup(func() {
			_, err := cmdOnBorrowed(getConn(cluster), "DEL", ready, retry)
			check.Require.NoError(t, err)
		})
		_, err = cmdOnBorrowed(getConn(cluster), "RPUSH", retry, "10", "20")
		check.Require.NoError(t, err)

		conn, err := cluster.GetConnWithCtx(t.Context())
		check.Require.NoError(t, err)
		defer conn.Close()
		lmPopRes := Cmd.LMPop("LEFT", ready, retry).Count(2).Exec(conn)
		row, present, err := lmPopRes.GetKeyValues[int64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, T2[string, []int64]{V0: retry, V1: []int64{10, 20}}, row)
		check.Require.Equal(t, []bool{true, true}, present)
	})

	t.Run("pipeline", func(t *testing.T) {
		conn := getConn(cluster)
		t.Cleanup(conn.CloseQuiet)
		check.Require.NoError(t, conn.Bind(first))
		getRes := Cmd.Raw("GET", first).Exec(conn)
		value, present, err := getRes.Get[string]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, "hello", value)
		check.Require.NoError(t, conn.Send("GET", first))
		check.Require.NoError(t, conn.Send("MGET", first, "{typed-a}:missing"))
		check.Require.NoError(t, conn.Flush())

		value, present, err = conn.Receive().Get[string]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, "hello", value)
		values, presentItems, err := conn.Receive().MGet[string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, []string{"hello", ""}, values)
		check.Require.Equal(t, []bool{true, false}, presentItems)
	})

	for _, stats := range cluster.Stats() {
		check.Require.Equal(t, stats.ActiveCount, stats.IdleCount)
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
	check.Require.NoError(t, err)
	value, err := stringReply(reply)
	check.Require.NoError(t, err)
	check.Require.Equal(t, "hello", value)
	_, err = cmdOnBorrowed(getConn(cluster), "MGET", first, second)
	check.Require.True(t, IsCrossSlot(err), "MGET across slots: %v", err)
	waitForClusterRefresh(cluster, nil)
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
		if check.Assert.Equal(t, expectedMappingNodes, len(maps), "Mapping has %d node(s)", expectedMappingNodes) {
			if check.Assert.True(t, len(maps[0]) > 0) {
				split := strings.Index(maps[0], ":")
				check.Assert.True(t, slices.Contains(masterPorts, maps[0][split:]), "unexpected master %q", maps[0])
			}
			if len(maps) > 1 && check.Assert.True(t, len(maps[1]) > 0) {
				split := strings.Index(maps[1], ":")
				check.Assert.True(t, slices.Contains(replicaPorts, maps[1][split:]), "unexpected replica %q", maps[1])
			}
		}
	}
}

func testLayoutRefreshWithReplica(t *testing.T, ports []string) {
	var count int
	c := &Cluster{
		startupNodes: []string{ports[0]},
		layoutRefresh: func(old, new [HashSlots][]string) {
			for slot, maps := range old {
				check.Assert.Equal(t, 0, len(maps), "slot %d", slot)
			}
			for slot, maps := range new {
				check.Assert.Equal(t, 2, len(maps), "slot %d", slot)
			}
			count++
		},
	}
	defer func() { _ = c.Close() }()

	// LayoutRefresh is called synchronously when Refresh call is explicit
	check.Require.NoError(t, c.Refresh())
	check.Require.Equal(t, count, 1)
}

func testLayoutMovedWithReplica(t *testing.T, ports []string) {
	var count int64
	done := make(chan bool, 1)
	c := &Cluster{
		startupNodes: []string{ports[0]},
		layoutRefresh: func(old, new [HashSlots][]string) {
			for slot, maps := range old {
				if slot == 15495 { // slot of key "a"
					check.Assert.Equal(t, 1, len(maps), "slot %d", slot)
					continue
				}
				check.Assert.Equal(t, 0, len(maps), "slot %d", slot)
			}
			for slot, maps := range new {
				check.Assert.Equal(t, 2, len(maps), "slot %d", slot)
			}
			atomic.AddInt64(&count, 1)
			done <- true
		},
	}
	defer func() { _ = c.Close() }()

	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	// Bind to the startup node before asking for a key in another node's slot.
	_, _, err := conn.bind(baseCtx(), -1)
	check.Require.NoError(t, err)
	_, err = conn.doOnce("GET", "a")
	check.Require.ErrorContains(t, err, "MOVED")

	// LayoutRefresh call might not have completed yet, so wait for the channel
	// receive, or fail after a second.
	waitForClusterRefresh(c, nil)

	select {
	case <-time.After(time.Second):
		t.Fatal("LayoutRefresh call not done after timeout")
	case <-done:
		count := atomic.LoadInt64(&count)
		check.Require.Equal(t, int(count), 1)
	}
}

func testClusterRefresh(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: []string{ports[0]},
	}
	defer func() { _ = c.Close() }()

	err := c.Refresh()
	if check.Assert.NoError(t, err, "Refresh") {
		assertMapping(t, c.mapping, ports, nil)
	}
}

func testClusterRefreshStartWithReplica(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: []string{ports[len(ports)-1]}, // last port is a replica
	}
	defer func() { _ = c.Close() }()

	err := c.Refresh()
	if check.Assert.NoError(t, err, "Refresh") {
		assertMapping(t, c.mapping, ports[:NumClusterNodes], ports[NumClusterNodes:])
	}
}

func TestClusterRefreshAllFail(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return fixture.Error("nope")
	})
	defer s.Close()

	c := &Cluster{
		startupNodes: []string{s.Addr},
		opts:         []Option{WithProtocol(RESP2)},
	}
	defer func() { _ = c.Close() }()

	if err := c.Refresh(); check.Assert.Error(t, err, "Refresh") {
		check.Assert.Contains(t, err.Error(), "all nodes failed", "expected message")
		check.Assert.Contains(t, err.Error(), "nope", "expected server message")
	}
	check.Require.NoError(t, c.Close(), "Close")
}

func TestClusterNoNode(t *testing.T) {
	failed := make(chan error, 1)
	prevHandler := _ErrHandler.Load()
	t.Cleanup(func() { _ErrHandler.Store(prevHandler) })
	SetErrHandler(func(err error) {
		select {
		case failed <- err:
		default:
		}
	})
	c := &Cluster{}
	defer func() { _ = c.Close() }()

	conn := getConn(c).(*_ClusterConn)
	_, err := conn.doOnce("A")
	if check.Assert.Error(t, err, "Do") {
		check.Assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
	if err := conn.BindWithCtx(baseCtx()); check.Assert.Error(t, err, "Bind without key") {
		check.Assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
	if err := conn.BindWithCtx(baseCtx(), "A"); check.Assert.Error(t, err, "Bind with key") {
		check.Assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
	select {
	case err := <-failed:
		check.Require.ErrorContains(t, err, "all nodes failed")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for failed cluster refresh")
	}
}

func testClusterNeedsRefresh(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: ports,
	}
	defer func() { _ = c.Close() }()

	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	// at this point, no mapping is stored
	c.mu.Lock()
	for i, v := range c.mapping {
		if !check.Assert.Equal(t, 0, len(v), "No addr for %d", i) {
			break
		}
	}
	c.mu.Unlock()

	// calling Do may or may not generate a MOVED error (it will get a
	// random node, because no mapping is known yet)
	_, _ = conn.doOnce("GET", "b")

	waitForClusterRefresh(c, func() {
		for i, v := range c.mapping {
			if !check.Assert.True(t, len(v) > 0, "Addr for %d", i) {
				break
			}
		}
	})
}

func testClusterClose(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: []string{ports[0]},
		opts:         []Option{WithConnectTimeout(2 * time.Second)},
		createPool:   createPool,
	}
	defer func() { _ = c.Close() }()

	check.Require.NoError(t, c.Refresh())

	// get some connections before closing
	connUnbound := getConn(c).(*_ClusterConn)
	defer connUnbound.Close()

	connBound := getConn(c).(*_ClusterConn)
	defer connBound.Close()
	_ = connBound.BindWithCtx(baseCtx(), "b")

	connRetry := newRetryConn(getConn(c).(*_ClusterConn), 3, time.Millisecond)
	defer connRetry.Close()

	// close the cluster and check that all API works as expected
	check.Assert.NoError(t, c.Close(), "Close")

	if err := c.Close(); check.Assert.Error(t, err, "Close after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if conn, err := c.GetConn(); check.Assert.Error(t, err, "GetConn after Close") {
		check.Assert.Nil(t, conn)
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if err := c.Refresh(); check.Assert.Error(t, err, "Refresh after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}

	if _, err := connUnbound.doOnce("SET", "a", 1); check.Assert.Error(t, err, "unbound connection Do") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	// connection was bound pre-cluster-close, so it already has a valid connection
	if _, err := connBound.doOnce("SET", "b", 1); check.Assert.NoError(t, err, "bound connection Do") {
		err = connBound.close()
		check.Assert.NoError(t, err)
	}
	if _, err := connRetry.Do("GET", "a"); check.Assert.Error(t, err, "retry connection Do") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}

	// Stats still works after Close
	stats := c.Stats()
	check.Assert.True(t, len(stats) > 0)
}

func testClusterClosedRefresh(t *testing.T, ports []string) {
	c := &Cluster{startupNodes: ports}
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	check.Require.NoError(t, c.Close())
	_, err := conn.doOnce("SET", "a", 1)
	check.Require.ErrorContains(t, err, "redix: cluster closed")
	check.Require.ErrorContains(t, c.Refresh(), "redix: cluster closed")

	c.mu.RLock()
	defer c.mu.RUnlock()
	check.Require.Nil(t, c.refreshCall)
}

func TestClusterPoolDiscardsBrokenConnection(t *testing.T) {
	for _, wait := range []time.Duration{0, time.Second} {
		t.Run(wait.String(), func(t *testing.T) {
			client, peer := net.Pipe()
			defer peer.Close()
			broken := newConn(client, RESP2, 0, 0)
			check.Require.NoError(t, broken.Close())

			pool := &Pool{maxIdle: 1, dialFunc: func(context.Context) (_ConnWithCtx, error) { return broken, nil }}
			t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
			c := &Cluster{poolWaitTime: wait}
			conn, err := c.getFromPool(baseCtx(), pool)
			check.Require.ErrorIs(t, err, broken.Err())
			check.Require.Nil(t, conn)
			check.Require.Zero(t, pool.ActiveCount())
		})
	}
}

func TestGetPoolTimedOut(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return nil
	})
	defer s.Close()

	p := &Pool{
		maxActive: 1,
		dialFunc: func(ctx context.Context) (_ConnWithCtx, error) {
			return dialWithCtx(ctx, "tcp", s.Addr, WithProtocol(RESP2))
		},
		wait: true,
	}
	c := Cluster{
		poolWaitTime: 100 * time.Millisecond,
	}
	defer func() { _ = c.Close() }()

	conn, err := c.getFromPool(baseCtx(), p)
	if check.Assert.NoError(t, err) {
		defer conn.Close()
	}

	// second connection should be failed because we only have 1 MaxActive
	start := time.Now()
	_, err = c.getFromPool(baseCtx(), p)
	if check.Assert.Error(t, err) {
		check.Assert.Equal(t, context.DeadlineExceeded, err)
		check.Assert.True(t, time.Since(start) >= 100*time.Millisecond)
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
		maxActive: 1,
		dialFunc: func(ctx context.Context) (_ConnWithCtx, error) {
			return dialWithCtx(ctx, "tcp", s.Addr, WithProtocol(RESP2))
		},
		wait: true,
	}
	c := Cluster{
		poolWaitTime: waitTime,
	}
	defer func() { _ = c.Close() }()

	// first connection OK
	conn, err := c.getFromPool(baseCtx(), p)
	check.Assert.NoError(t, err)

	// second connection should be failed because we only have 1 MaxActive
	start := time.Now()
	_, err = c.getFromPool(baseCtx(), p)
	if check.Assert.Error(t, err) {
		check.Assert.Equal(t, context.DeadlineExceeded, err)
		check.Assert.True(t, time.Since(start) >= waitTime)
	}

	go func() {
		time.Sleep(usageTime) // sleep before close, to simulate waiting for connection
		conn.Close()
	}()

	start = time.Now()
	conn2, err := c.getFromPool(baseCtx(), p)
	if check.Assert.NoError(t, err) {
		check.Assert.True(t, time.Since(start) >= usageTime)
	}
	conn2.Close()
}

func createPool(addr string, opts ...Option) (*Pool, error) {
	return &Pool{
		maxIdle:     5,
		maxActive:   10,
		idleTimeout: time.Minute,
		dialFunc: func(ctx context.Context) (_ConnWithCtx, error) {
			return dialWithCtx(ctx, "tcp", addr, opts...)
		},
		testOnBorrow: func(_ context.Context, c Conn, _ time.Time) error {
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
	cluster.mu.Lock()
	for cluster.refreshCall != nil {
		done := cluster.refreshCall.done
		cluster.mu.Unlock()
		<-done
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
		startupNodes: ports,
		opts:         []Option{WithConnectTimeout(2 * time.Second)},
		createPool:   createPool,
	}
	defer func() { _ = c.Close() }()

	check.Require.NoError(t, c.Refresh(), "Refresh")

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
		check.Require.True(t, firstSlot != secondSlot)
		check.Require.True(t, len(firstNodes) > 0)
		check.Require.Equal(t, firstNodes, secondNodes)

		_, err := cmdOnBorrowed(getConn(c), "MGET", first, second)
		check.Require.True(t, IsCrossSlot(err), "%v", err)
	})
}

func runTransactionsCommands(t *testing.T, c *Cluster) {
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()
	check.Require.NoError(t, conn.BindWithCtx(baseCtx(), "tr{a}1", "tr{a}2"), "Bind")

	_, err := conn.doOnce("WATCH", "tr{a}1")
	check.Assert.NoError(t, err, "WATCH")
	_, err = conn.doOnce("MULTI")
	check.Assert.NoError(t, err, "MULTI")
	_, err = conn.doOnce("SET", "tr{a}1", "a")
	check.Assert.NoError(t, err, "SET 1")
	_, err = conn.doOnce("SET", "tr{a}2", "b")
	check.Assert.NoError(t, err, "SET 2")
	_, err = conn.doOnce("EXEC")
	check.Assert.NoError(t, err, "EXEC")

	reply, err := conn.doOnce("MGET", "tr{a}1", "tr{a}2")
	check.Require.NoError(t, err, "MGET")
	values, present, err := newBaseRes(reply, nil).MGet[string]()
	check.Require.NoError(t, err, "MGET")
	check.Require.Equal(t, []string{"a", "b"}, values)
	check.Require.Equal(t, []bool{true, true}, present)
}

func runPubSubCommands(t *testing.T, c *Cluster) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	subConn, err := c.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer subConn.Close()
	sub, err := PubSub.PSubscribeWithCtx(ctx, subConn, "ev*")
	check.Require.NoError(t, err)
	receive := func(want PubSubEvent) {
		t.Helper()
		event, err := sub.Receive()
		check.Require.NoError(t, err)
		check.Require.Equal(t, want, event)
		check.Require.Equal(t, want.PubSubKind(), event.PubSubKind())
	}
	receive(PubSubAck{Action: "psubscribe", Channel: "ev*", Count: 1})
	check.Require.NoError(t, sub.Subscribe("e1"))
	receive(PubSubAck{Action: "subscribe", Channel: "e1", Count: 2})

	_, err = cmdOnBorrowed(getConn(c), "PUBLISH", "ev1", "a")
	check.Require.NoError(t, err)
	requireClusterPubSubMsg(t, sub, "ev1", "ev*", "a")
	_, err = cmdOnBorrowed(getConn(c), "PUBLISH", "e1", "b")
	check.Require.NoError(t, err)
	requireClusterPubSubMsg(t, sub, "e1", "", "b")

	check.Require.NoError(t, sub.Ping("ready"))
	receive(PubSubPong{Data: "ready"})
	check.Require.NoError(t, sub.Unsubscribe())
	receive(PubSubAck{Action: "unsubscribe", Channel: "e1", Count: 1})
	check.Require.NoError(t, sub.PUnsubscribe())
	receive(PubSubAck{Action: "punsubscribe", Channel: "ev*", Count: 0})
}

func runStreamCommands(t *testing.T, c *Cluster) {
	const key = "{events}:orders"
	const otherKey = "{events}:invoices"
	t.Cleanup(func() {
		_, err := cmdOnBorrowed(getConn(c), "DEL", key, otherKey)
		check.Assert.NoError(t, err)
	})

	writer := getConn(c)
	defer writer.Close()
	check.Require.NoError(t, Cmd.XGroup("CREATE", key, "workers", "0", "MKSTREAM").ExecWithCtx(t.Context(), writer).Err())
	id, _, err := Cmd.XAdd(key, "*", "name", "order").ExecWithCtx(t.Context(), writer).Get[string]()
	check.Require.NoError(t, err)
	otherID, _, err := Cmd.XAdd(otherKey, "*", "name", "invoice").ExecWithCtx(t.Context(), writer).Get[string]()
	check.Require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	reader, err := c.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer reader.Close()
	cursor := StreamCursor{Key: key, ID: "0"}
	batches, err := Stream.ReadWithCtx(ctx, reader, 1, 0, cursor, StreamCursor{Key: otherKey, ID: "0"}).Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 2, len(batches))
	check.Require.Equal(t, key, batches[0].Key)
	check.Require.Equal(t, id, batches[0].Msgs[0].ID)
	check.Require.Equal(t, otherKey, batches[1].Key)
	check.Require.Equal(t, otherID, batches[1].Msgs[0].ID)

	_, err = Stream.ReadWithCtx(ctx, reader, 0, 0, cursor, StreamCursor{Key: "{elsewhere}:events", ID: "0"}).Receive()
	check.Require.True(t, IsCrossSlot(err), "%v", err)

	cursor.ID = ">"
	batches, err = Stream.ReadGroupWithCtx(ctx, reader, "workers", "worker-1", 0, 0, cursor).Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []StreamBatch{{Key: key, Msgs: []StreamMsg{
		{ID: id, Fields: []T2[string, []byte]{{V0: "name", V1: []byte("order")}}},
	}}}, batches)
	acknowledged, _, err := Cmd.XAck(key, "workers", id).ExecWithCtx(ctx, reader).Get[int64]()
	check.Require.NoError(t, err)
	check.Require.EqualValues(t, 1, acknowledged)
}

func runScriptCommands(t *testing.T, c *Cluster) {
	const key1, key2 = "scr{a}1", "scr{a}2"
	script := Script.Lua(`
		redis.call("SET", KEYS[1], ARGV[1])
		redis.call("SET", KEYS[2], ARGV[2])
		return 1
	`)

	conn := getConn(c)
	defer conn.Close()

	evalRes := script.Eval(key1, key2).Args("x", "y").Exec(conn)
	result, present, err := evalRes.Get[int64]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.EqualValues(t, 1, result)

	getRes := Cmd.Raw("GET", key2).Exec(conn)
	value, present, err := getRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "y", value)

	check.Require.NoError(t, script.EvalSHA(key1, key2).Args("x", "y").rawCmd().Send(conn))
	check.Require.NoError(t, conn.Flush())
	result, present, err = conn.Receive().Get[int64]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.EqualValues(t, 1, result)

	evalRes2 := script.Eval(key1, "scr{b}2").Args("x", "y").Exec(conn)
	_, _, err = evalRes2.Get[int64]()
	check.Require.True(t, IsCrossSlot(err), "%v", err)
	delRes := Cmd.Raw("DEL", key1, key2).Exec(conn)
	err = delRes.Err()
	check.Require.NoError(t, err)
}

func TestClusterIterScan(t *testing.T) {
	nodePages := [3][2][]any{
		{{"n0:k1", "n0:k2"}, {"n0:k3"}},
		{{"n1:k1"}, {"n1:k2", "n1:k3"}},
		{{"n2:k1", "n2:k2"}, {"n2:k3", "n2:k4"}},
	}
	var servers [3]*fixture.MockServer
	for i := range servers {
		pages := nodePages[i]
		servers[i] = fixture.StartMockServer(t, func(cmd string, args ...string) any {
			switch cmd {
			case "SCAN":
				if len(args) == 0 {
					return fixture.Error("ERR wrong number of arguments")
				}
				switch args[0] {
				case "0":
					return []any{"1", pages[0]}
				case "1":
					return []any{"0", pages[1]}
				default:
					return fixture.Error("ERR unexpected cursor " + args[0])
				}
			default:
				return fixture.Error("ERR unsupported " + cmd)
			}
		})
		defer servers[i].Close()
	}

	c := &Cluster{
		opts: []Option{WithProtocol(RESP2)},
		masters: map[string]bool{
			servers[0].Addr: true,
			servers[1].Addr: true,
			servers[2].Addr: true,
		},
	}
	defer func() { _ = c.Close() }()

	var got []string
	for key, err := range Iter.ScanWithCtx(t.Context(), c, "n*:*", 1) {
		check.Require.NoError(t, err)
		got = append(got, key)
	}
	slices.Sort(got)
	want := []string{"n0:k1", "n0:k2", "n0:k3", "n1:k1", "n1:k2", "n1:k3", "n2:k1", "n2:k2", "n2:k3", "n2:k4"}
	check.Require.Equal(t, want, got)

	// Breaking early stops scanning and releases the borrowed node connection.
	var first string
	for key, err := range Iter.ScanWithCtx(t.Context(), c, "", 1) {
		check.Require.NoError(t, err)
		first = key
		break
	}
	check.Require.True(t, first != "")
	for addr, stats := range c.Stats() {
		check.Require.Zero(t, stats.ActiveCount-stats.IdleCount, "leaked conn on %s", addr)
	}

	check.Require.NoError(t, c.Close())
	var closedErr error
	for _, err := range Iter.ScanWithCtx(t.Context(), c, "", 1) {
		closedErr = err
		break
	}
	check.Require.ErrorContains(t, closedErr, "redix: cluster closed")
}

func TestClusterRefreshSingleflight(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	var srvAddr string

	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		if cmd == "CLUSTER" && len(args) == 1 && args[0] == "SHARDS" {
			return fixture.Error("ERR unknown subcommand")
		}
		if cmd == "CLUSTER" && len(args) == 1 && args[0] == "SLOTS" {
			n := calls.Add(1)
			if n == 1 {
				select {
				case started <- struct{}{}:
				default:
				}
				<-release
			}
			host, portStr, _ := net.SplitHostPort(srvAddr)
			port, _ := strconv.Atoi(portStr)
			return []any{
				[]any{int64(0), int64(HashSlots - 1), []any{host, int64(port)}},
			}
		}
		return "OK"
	})
	defer s.Close()
	srvAddr = s.Addr

	c := &Cluster{
		startupNodes: []string{s.Addr},
		opts:         []Option{WithProtocol(RESP2)},
	}
	defer func() { _ = c.Close() }()

	// Concurrent explicit refreshes must coalesce into one CLUSTER SLOTS call.
	const workers = 4
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			errs[i] = c.RefreshWithCtx(t.Context())
		})
	}
	<-started
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()

	for i, err := range errs {
		check.Require.NoError(t, err, "worker %d", i)
	}
	check.Require.EqualValues(t, 1, calls.Load())

	// If the leader cancels its context, a waiter with a live context retries and succeeds.
	calls.Store(0)
	leaderStarted := make(chan struct{}, 1)
	unblockLeader := make(chan struct{})
	s2 := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		if cmd == "CLUSTER" && len(args) == 1 && args[0] == "SHARDS" {
			return fixture.Error("ERR unknown subcommand")
		}
		if cmd == "CLUSTER" && len(args) == 1 && args[0] == "SLOTS" {
			n := calls.Add(1)
			if n == 1 {
				select {
				case leaderStarted <- struct{}{}:
				default:
				}
				<-unblockLeader
			}
			host, portStr, _ := net.SplitHostPort(srvAddr)
			port, _ := strconv.Atoi(portStr)
			return []any{
				[]any{int64(0), int64(HashSlots - 1), []any{host, int64(port)}},
			}
		}
		return "OK"
	})
	defer s2.Close()
	srvAddr = s2.Addr

	c2 := &Cluster{
		startupNodes: []string{s2.Addr},
		opts:         []Option{WithProtocol(RESP2)},
	}
	defer func() { _ = c2.Close() }()

	leaderCtx, cancelLeader := context.WithCancel(t.Context())
	leaderErrCh := make(chan error, 1)
	waiterErrCh := make(chan error, 1)
	go func() { leaderErrCh <- c2.RefreshWithCtx(leaderCtx) }()
	<-leaderStarted
	go func() { waiterErrCh <- c2.RefreshWithCtx(t.Context()) }()
	time.Sleep(20 * time.Millisecond)
	cancelLeader()
	close(unblockLeader)

	check.Require.ErrorIs(t, <-leaderErrCh, context.Canceled)
	check.Require.NoError(t, <-waiterErrCh)
}
