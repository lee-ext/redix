//go:build redix_whitebox

package redix

import (
	"context"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lee-ext/redix/test/check"
	"github.com/lee-ext/redix/test/fixture"
)

func testSlotMigration(t *testing.T, ports []string) {
	const key = "{moving-slot}:order"
	slot := Slot(key)
	cluster, err := DialCluster(ports, WithReadTimeout(2*time.Second), WithWriteTimeout(2*time.Second), WithMaxActive(4, false))
	check.Require.NoError(t, err)
	defer cluster.Close()
	source := cluster.mapping[slot][0]
	nodes := make(map[string]_ConnWithCtx)
	var target string
	for _, addr := range cluster.getNodeAddrs(false) {
		node, err := dial("tcp", addr, WithReadTimeout(2*time.Second))
		check.Require.NoError(t, err)
		defer func() { _ = node.Close() }()
		nodes[addr] = node
		if addr != source && target == "" {
			target = addr
		}
	}
	src, dest := nodes[source], nodes[target]
	srcID, _, err := newBaseRes(src.Do("CLUSTER", "MYID")).Get[string]()
	check.Require.NoError(t, err)
	destID, _, err := newBaseRes(dest.Do("CLUSTER", "MYID")).Get[string]()
	check.Require.NoError(t, err)
	_, err = dest.Do("CLUSTER", "SETSLOT", slot, "IMPORTING", srcID)
	check.Require.NoError(t, err)
	_, err = src.Do("CLUSTER", "SETSLOT", slot, "MIGRATING", destID)
	check.Require.NoError(t, err)

	// The missing key is created on the ASK target. Its script cache is cold.
	check.Require.NoError(t, Cmd.Set(key, "42").Exec(cluster).Err())
	script := Script.Lua("return redis.call('GET', KEYS[1]) -- migrating slot")
	missing := script.EvalSHA(key).Exec(cluster)
	check.Require.True(t, isRedisErr(missing.Err(), "NOSCRIPT"), "%v", missing.Err())
	res := script.EvalSHA(key).Fallback().Exec(cluster)
	value, _, err := res.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "42", value)
	check.Require.Equal(t, source, cluster.mapping[slot][0])

	// A transaction must never replay its commands on the ASK target.
	tx := Tx.Batch(Cmd.Incr(key)).Exec(cluster)
	check.Require.True(t, isRedisErr(tx.Err(), "ASK"), "%v", tx.Err())

	conn, err := cluster.GetConn()
	check.Require.NoError(t, err)
	defer conn.Close()
	check.Require.NoError(t, conn.Bind(key))
	// A caller's explicit binding must not follow ASK.
	check.Require.True(t, isRedisErr(script.EvalSHA(key).Fallback().Exec(conn).Err(), "ASK"))
	batch, err := Pipe.Batch(Cmd.Get(key), Cmd.Ping()).Send(conn)
	check.Require.NoError(t, err)
	check.Require.True(t, isRedisErr(batch.Receive().Err(), "ASK"))
	check.Require.NoError(t, batch.Receive().Err())
	check.Require.NoError(t, Cmd.Multi().Exec(conn).Err())
	queued := Cmd.Get(key).Exec(conn)
	exec := Cmd.TxExec().Exec(conn)
	check.Require.True(t, isRedisErr(queued.Err(), "ASK") || isRedisErr(exec.Err(), "ASK"),
		"bound transaction: GET %v, EXEC %v", queued.Err(), exec.Err())
	check.Require.Equal(t, source, conn.(*_ClusterConn).boundAddr)

	// Announce the change on the importing node before the exporting node.
	_, err = dest.Do("CLUSTER", "SETSLOT", slot, "NODE", destID)
	check.Require.NoError(t, err)
	delete(nodes, target)
	for _, node := range nodes {
		_, err = node.Do("CLUSTER", "SETSLOT", slot, "NODE", destID)
		check.Require.NoError(t, err)
	}
	_, err = src.Do("GET", key)
	check.Require.True(t, isRedisErr(err, "MOVED"), "%v", err)
	// The stale mapping sends EVALSHA to the original owner. The new owner
	// has never seen this source and must receive the EVAL retry.
	cold := Script.Lua("return redis.call('GET', KEYS[1]) -- moved slot")
	moved := cold.EvalSHA(key).Fallback().ExecWithCtx(t.Context(), cluster)
	value, _, err = moved.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "42", value)
	get := Cmd.Get(key).Exec(cluster)
	value, _, err = get.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "42", value)
	waitForClusterRefresh(cluster, nil)
	check.Require.Equal(t, target, cluster.mapping[slot][0])
}

func TestCancelClusterRetryDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		attempts := 0
		raw := &_AskTestConn{do: func(string) (Value, error) {
			attempts++
			return Value{}, Error("TRYAGAIN")
		}}
		conn := &_ClusterConn{cluster: &Cluster{}, conn: pooledTestConn(raw)}
		defer conn.Close()
		done := make(chan error, 1)
		go func() {
			q := Cmd.Get("key").rawCmd()
			_, err := conn.doQueryAtSlot(ctx, q.slot(), true, &q)
			done <- err
		}()
		synctest.Wait()
		cancel()
		check.Require.ErrorIs(t, <-done, context.Canceled)
		check.Require.Equal(t, 1, attempts)
	})
}

func createAskTestPool(addr string, opts ...Option) (*Pool, error) {
	return &Pool{maxActive: 1, maxIdle: 1, wait: true, dialFunc: func(ctx context.Context) (_ConnWithCtx, error) {
		return dialWithCtx(ctx, "tcp", addr, opts...)
	}}, nil
}

func TestClusterStreamRetriesInitialMoved(t *testing.T) {
	t.Run("explicit cursor", func(t *testing.T) { testClusterStreamRetriesInitialMoved(t, "0") })
	t.Run("latest cursor", func(t *testing.T) { testClusterStreamRetriesInitialMoved(t, "$") })
}

func testClusterStreamRetriesInitialMoved(t *testing.T, cursorID string) {
	t.Helper()
	output := captureLogs(t, slog.LevelDebug)
	const key = "events"
	target := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		if cmd == "XREAD" {
			return []any{[]any{key, []any{[]any{"1-0", []any{"field", "value"}}}}}
		}
		return fixture.Error("unexpected " + cmd)
	})
	defer target.Close()

	var source *fixture.MockServer
	source = fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "CLUSTER":
			_, port, _ := net.SplitHostPort(source.Addr)
			n, _ := strconv.Atoi(port)
			return []any{[]any{int64(0), int64(HashSlots - 1), []any{"127.0.0.1", int64(n)}}}
		case "XREAD":
			return fixture.Error("MOVED " + strconv.Itoa(Slot(key)) + " 127.0.0.1" + target.Addr)
		case "XREVRANGE":
			return []any{}
		}
		return fixture.Error("unexpected " + cmd)
	})
	defer source.Close()

	cluster, err := DialCluster([]string{source.Addr}, WithProtocol(RESP2))
	check.Require.NoError(t, err)
	defer cluster.Close()
	// Let the MOVED refresh finish before closing either mock server.
	refreshed := make(chan error, 1)
	cluster.layoutRefresh = func(_, _ [HashSlots][]string) { refreshed <- nil }
	prevHandler := _ErrHandler.Load()
	t.Cleanup(func() { _ErrHandler.Store(prevHandler) })
	SetErrHandler(func(err error) {
		select {
		case refreshed <- err:
		default:
		}
	})
	conn, err := cluster.GetConn()
	check.Require.NoError(t, err)
	defer conn.Close()
	receiver := Stream.ReadWithCtx(t.Context(), conn, 0, 0, StreamCursor{Key: key, ID: cursorID})
	batches, err := receiver.Receive()
	check.Require.NoError(t, err)
	check.Require.Equal(t, 1, len(batches))
	check.Require.Equal(t, 1, len(batches[0].Msgs))
	check.Require.Equal(t, "1-0", batches[0].Msgs[0].ID)
	select {
	case err := <-refreshed:
		check.Require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for MOVED refresh")
	}
	check.Require.Contains(t, output.take(), `"type":"MOVED"`)
}

func TestRetryConnAsk(t *testing.T) {
	output := captureLogs(t, slog.LevelDebug)
	var s *fixture.MockServer
	var asking int32

	// test a newRetryConn that receves an ASK error, but that redirects
	// to the same address (only to validate that ASKING is properly
	// sent first).
	s = fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s.Addr)
			nPort, _ := strconv.Atoi(port)
			// reply that all slots are served by this server
			return []any{[]any{int64(0), int64(HashSlots - 1), []any{addr, int64(nPort)}}}

		case "GET":
			// if asking wasn't sent first, reply with ASK for slot 1234 to
			// the same current address.
			if !atomic.CompareAndSwapInt32(&asking, 1, 0) {
				return fixture.Error("ASK 1234 " + s.Addr)
			}

			// if asking was sent, reply with OK
			return "ok"

		case "ASKING":
			// record that ASKING was sent
			atomic.AddInt32(&asking, 1)
			return nil
		}

		return fixture.Error("unexpected command " + cmd)
	})
	defer s.Close()

	c := &Cluster{
		startupNodes: []string{s.Addr},
		opts:         []Option{WithProtocol(RESP2)},
		createPool:   createAskTestPool,
	}
	defer func() { _ = c.Close() }()
	check.Require.NoError(t, c.Refresh(), "Refresh")

	conn := getConn(c).(*_ClusterConn)

	_, err := conn.doOnce("GET", "x")
	if check.Assert.Error(t, err, "GET without retry") {
		re := parseRedir(err)
		if check.Assert.NotNil(t, re, "parseRedir") {
			check.Assert.Equal(t, "ASK", re.Type, "ASK")
		}
	}
	check.Require.NoError(t, conn.close())

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	query, err := c.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer query.Close()
	getRes := Cmd.Raw("GET", "x").ExecWithCtx(ctx, query)
	value, present, err := getRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "ok", value)
	logs := output.take()
	check.Require.Contains(t, logs, `"msg":"redix: cluster refreshed"`)
	check.Require.Contains(t, logs, `"type":"ASK"`)
	check.Require.Contains(t, logs, `"slot":1234`)
}

func TestRetryConnAskDistinctServers(t *testing.T) {
	var s1, s2 *fixture.MockServer
	var asking int32

	// all slots are served by server s1, but simulate a migration on a slot
	// and reply with ASK to s2, and make sure that s2 received the ASKING
	// and subsequent command.
	s1 = fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s1.Addr)
			nPort, _ := strconv.Atoi(port)
			// reply that all slots are served by this server
			return []any{[]any{int64(0), int64(HashSlots - 1), []any{addr, int64(nPort)}}}
		case "GET", "WATCH":
			if args[0] == "next" {
				return "source"
			}
			// reply with ASK redirection
			return fixture.Error("ASK 1234 " + s2.Addr)
		case "UNWATCH":
			return "OK"
		}
		return fixture.Error("unexpected command " + cmd)
	})
	defer s1.Close()

	s2 = fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "GET":
			if !atomic.CompareAndSwapInt32(&asking, 1, 0) {
				return fixture.Error("ERR missing ASKING")
			}
			return "ok"
		case "ASKING":
			// record that ASKING was sent
			atomic.AddInt32(&asking, 1)
			return nil
		}
		return fixture.Error("unexpected command " + cmd)
	})
	defer s2.Close()

	c := &Cluster{
		startupNodes: []string{s1.Addr},
		opts:         []Option{WithProtocol(RESP2)},
		createPool:   createAskTestPool,
	}
	defer func() { _ = c.Close() }()
	check.Require.NoError(t, c.Refresh(), "Refresh")

	// WATCH cannot carry its state back from a temporary ASK connection.
	watch, err := c.GetConn()
	check.Require.NoError(t, err)
	watchErr := Cmd.Watch("x").Exec(watch).Err()
	watch.Close()
	check.Require.True(t, isRedisErr(watchErr, "ASK"), "%v", watchErr)
	check.Require.Equal(t, 1, len(c.Stats()))

	// Only the redirected GET payload should reach the writer.
	var buf strings.Builder
	n, present, err := Cmd.Get("x").WriteTo(c, &buf)
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, int64(2), n)
	check.Require.Equal(t, "ok", buf.String())

	// A server-style error from the destination must never replay a partial write.
	n, _, err = Cmd.Get("x").WriteTo(c, _WriteFunc(func([]byte) (int, error) {
		return 1, Error("TRYAGAIN")
	}))
	check.Require.ErrorIs(t, err, Error("TRYAGAIN"))
	check.Require.Equal(t, int64(1), n)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	conn, err := c.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer conn.Close()
	getRes := Cmd.Get("x").ExecWithCtx(ctx, conn)
	reply, _, err := getRes.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "ok", reply)
	check.Require.Equal(t, int32(0), atomic.LoadInt32(&asking))

	stats := c.Stats()
	check.Require.Equal(t, 1, stats[s1.Addr].ActiveCount)
	check.Require.Zero(t, stats[s1.Addr].IdleCount)
	check.Require.Equal(t, 1, stats[s2.Addr].IdleCount)
	getRes2 := Cmd.Get("next").ExecWithCtx(ctx, conn)
	reply, _, err = getRes2.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "source", reply)
}

type _AskTestConn struct {
	_ConnWithCtx
	do     func(cmd string) (Value, error)
	closed bool
}

func (c *_AskTestConn) doCommand(ctx context.Context, q _Command) (Value, error) {
	return c.DoWithCtx(ctx, q.cmd, q.args...)
}

func (c *_AskTestConn) DoWithCtx(_ context.Context, cmd string, _ ...any) (Value, error) {
	return c.do(cmd)
}

func (*_AskTestConn) Do(string, ...any) (Value, error) { return _NullValue, nil }

func (*_AskTestConn) Err() error { return nil }

func (c *_AskTestConn) Close() error {
	c.closed = true
	return nil
}

func TestRetryConnAskDiscardsCanceledTarget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const sourceAddr, targetAddr = "127.0.0.1:7000", "127.0.0.1:7001"
	source := &_AskTestConn{do: func(cmd string) (Value, error) {
		check.Require.Equal(t, "GET", cmd)
		return Value{}, Error("ASK 1234 " + targetAddr)
	}}
	target := &_AskTestConn{do: func(cmd string) (Value, error) {
		check.Require.Equal(t, "ASKING", cmd)
		cancel()
		return _NullValue, nil
	}}
	pool := &Pool{maxIdle: 1, dialFunc: func(context.Context) (_ConnWithCtx, error) { return target, nil }}
	cluster := &Cluster{
		createPool: func(addr string, _ ...Option) (*Pool, error) {
			check.Require.Equal(t, targetAddr, addr)
			return pool, nil
		},
	}
	t.Cleanup(func() { check.Require.NoError(t, cluster.Close()) })
	conn := &_ClusterConn{cluster: cluster, conn: pooledTestConn(source), boundAddr: sourceAddr}
	t.Cleanup(func() { check.Require.NoError(t, conn.close()) })

	retry := _RetryConn{c: conn, maxAttempts: 2}
	q := Cmd.Get("key").rawCmd()
	_, err := retry.doWithCtx(ctx, q.slot(), &q)
	check.Require.ErrorIs(t, err, context.Canceled)
	check.Require.True(t, target.closed)
	check.Require.Zero(t, pool.ActiveCount())
	check.Require.Zero(t, pool.IdleCount())
	check.Require.False(t, source.closed)
	check.Require.True(t, source == conn.conn.pc.c, "want identical pointers")
	check.Require.Equal(t, sourceAddr, conn.boundAddr)
}

func TestRetryConnTryAgain(t *testing.T) {
	output := captureLogs(t, slog.LevelDebug)
	var s *fixture.MockServer
	var tryagain int32

	s = fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s.Addr)
			nPort, _ := strconv.Atoi(port)
			return []any{[]any{int64(0), int64(16383), []any{addr, int64(nPort)}}}
		case "GET":
			if atomic.LoadInt32(&tryagain) < 2 {
				atomic.AddInt32(&tryagain, 1)
				return fixture.Error("TRYAGAIN")
			}
			return "ok"
		}
		return fixture.Error("unexpected command " + cmd)
	})
	defer s.Close()

	c := &Cluster{
		startupNodes: []string{s.Addr},
		opts:         []Option{WithProtocol(RESP2)},
	}
	defer func() { _ = c.Close() }()
	check.Require.NoError(t, c.Refresh(), "Refresh")

	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	_, err := conn.doOnce("GET", "x")
	if check.Assert.Error(t, err, "GET without retry") {
		check.Assert.True(t, isTryAgain(err), "isTryAgain")
	}

	rc := newRetryConn(conn, 3, 1*time.Millisecond)
	v, err := rc.Do("GET", "x")
	if check.Assert.NoError(t, err, "GET with retry") {
		check.Assert.Equal(t, []byte("ok"), testReplyValue(v), "expected result")
	}
	logs := output.take()
	check.Require.Contains(t, logs, `"reason":"TRYAGAIN"`)
	check.Require.Contains(t, logs, `"attempt":2`)
}

func testRetryConnTooManyAttempts(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: ports,
		opts:         []Option{WithConnectTimeout(2 * time.Second)},
	}
	defer func() { _ = c.Close() }()

	check.Require.NoError(t, c.Refresh(), "Refresh")

	// create a connection and bind to key "a"
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()
	check.Require.NoError(t, conn.BindWithCtx(baseCtx(), "a"), "Bind")

	// wrap it in a newRetryConn with a single attempt allowed
	rc := newRetryConn(conn, 1, 100*time.Millisecond)

	_, err := rc.Do("SET", "b", "x")
	if check.Assert.Error(t, err, "SET b") {
		check.Assert.Contains(t, err.Error(), "too many attempts")
	}
}

func testRetryConnMoved(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: ports,
		opts:         []Option{WithConnectTimeout(2 * time.Second)},
	}
	defer func() { _ = c.Close() }()

	check.Require.NoError(t, c.Refresh(), "Refresh")

	// create a connection and bind to key "a"
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()
	check.Require.NoError(t, conn.BindWithCtx(baseCtx(), "a"), "Bind")

	// cluster's mapping for "a" should be 15495, "b" is 3300, check that
	// the MOVED did update the mapping of "b", and did not touch "a"
	c.mu.Lock()
	addrA := c.mapping[15495]
	addrB := c.mapping[3300]
	c.mapping[3300] = []string{"x"}
	c.mu.Unlock()

	// set key "b", which is on a different node (generates a MOVED) - this is NOT a newRetryConn
	_, err := conn.doOnce("SET", "b", "x")
	if check.Assert.Error(t, err, "SET b") {
		re := parseRedir(err)
		if check.Assert.NotNil(t, re, "parseRedir") {
			check.Assert.Equal(t, "MOVED", re.Type, "Redir type")
		}
	}

	// cluster updated its mapping even though it did not follow the redirection
	c.mu.Lock()
	check.Assert.Equal(t, addrA, c.mapping[15495], "Addr A")
	check.Assert.Equal(t, addrB, c.mapping[3300], "Sentinel value B")
	c.mapping[3300] = []string{"x"}
	c.mu.Unlock()

	// now wrap it in a newRetryConn
	rc := newRetryConn(conn, 3, 100*time.Millisecond)

	_, err = rc.Do("SET", "b", "x")
	check.Assert.NoError(t, err, "SET b")

	// the cluster should've updated its mapping
	c.mu.Lock()
	check.Assert.Equal(t, addrA, c.mapping[15495], "Addr A")
	check.Assert.Equal(t, addrB, c.mapping[3300], "Addr B")
	c.mu.Unlock()

	reply, err := rc.Do("GET", "b")
	check.Require.NoError(t, err, "GET b")
	v, err := stringReply(reply)
	if check.Assert.NoError(t, err, "GET b") {
		check.Assert.Equal(t, "x", v, "GET value")
	}
}

func testRetryConnTriggerRefreshes(t *testing.T, ports []string) {
	var count int64
	done := make(chan bool, 1)
	c := &Cluster{
		startupNodes: []string{ports[0]},
		opts:         []Option{WithConnectTimeout(2 * time.Second)},
		createPool:   createPool,
		layoutRefresh: func(old, new [HashSlots][]string) {
			atomic.AddInt64(&count, 1)
			select {
			case done <- true:
			default:
			}
		},
	}
	defer func() { _ = c.Close() }()

	conn := newRetryConn(getConn(c).(*_ClusterConn), 3, 100*time.Millisecond)
	defer conn.Close()

	// set keys from different slots served by different servers
	// (a=15495, b=3300, abc=7638).
	_, err := conn.Do("SET", "a", 1)
	check.Assert.NoError(t, err, "SET a")
	_, err = conn.Do("SET", "b", 2)
	check.Assert.NoError(t, err, "SET b")
	_, err = conn.Do("SET", "abc", 3)
	check.Assert.NoError(t, err, "SET abc")
	_, err = conn.Do("INCR", "a")
	check.Assert.NoError(t, err, "INCR a")
	_, err = conn.Do("INCR", "b")
	check.Assert.NoError(t, err, "INCR b")
	_, err = conn.Do("INCR", "abc")
	check.Assert.NoError(t, err, "INCR abc")

	reply, err := conn.Do("GET", "a")
	check.Require.NoError(t, err, "GET a")
	v, err := int64Reply(reply)
	if check.Assert.NoError(t, err, "GET a") {
		check.Assert.Equal(t, int64(2), v)
	}
	reply, err = conn.Do("GET", "b")
	check.Require.NoError(t, err, "GET b")
	v, err = int64Reply(reply)
	if check.Assert.NoError(t, err, "GET b") {
		check.Assert.Equal(t, int64(3), v)
	}
	reply, err = conn.Do("GET", "abc")
	check.Require.NoError(t, err, "GET abc")
	v, err = int64Reply(reply)
	if check.Assert.NoError(t, err, "GET abc") {
		check.Assert.Equal(t, int64(4), v)
	}
	// return the conn to the pool
	check.Assert.NoError(t, conn.close(), "Close conn")

	waitForClusterRefresh(c, nil)
	<-done
	// only the first command triggered a refresh, the rest were all known
	check.Assert.Equal(t, 1, int(atomic.LoadInt64(&count)))

	stats := c.Stats()
	check.Assert.Equal(t, 3, len(stats))
	var inuse, idle int
	for _, st := range stats {
		inuse += st.ActiveCount - st.IdleCount
		idle += st.IdleCount
	}
	check.Assert.Equal(t, 0, inuse, "connections in use")
	check.Assert.Equal(t, len(ports), idle, "idle connections in pools")

	// verify the connections count from the servers
	var clients int
	for addr := range stats {
		conn, err := c.getConnForAddr(baseCtx(), addr)
		check.Require.NoError(t, err)
		reply, err := conn.exec(baseCtx(), rawCommand("CLIENT", "LIST", "TYPE", "normal"))
		closeErr := conn.close()
		check.Require.NoError(t, err)
		check.Require.NoError(t, closeErr)
		s, err := stringReply(reply)
		check.Require.NoError(t, err)
		clients += strings.Count(s, "\n")
	}
	check.Assert.Equal(t, idle, clients, "server-reported clients count")
}
