//go:build redix_whitebox

package redix

import (
	"context"
	"io"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
)

func cmdSlot(cmd string, args []any) int {
	q := rawCommand(cmd, args...)
	return q.slot()
}

func TestScriptCommandSlot(t *testing.T) {
	const key = "lua:{orders}"
	check.Require.Equal(t, Slot(key), cmdSlot("EVAL", []any{"return KEYS[1]", 1, key}))
	check.Require.Equal(t, Slot(key), cmdSlot("evalsha", []any{"digest", []byte("1"), []byte(key)}))
	check.Require.Equal(t, -1, cmdSlot("EVAL", []any{"return ARGV[1]", "0", key}))
	check.Require.Equal(t, -1, cmdSlot("EVALSHA", []any{"digest", int64(1)}))
}

func TestFunctionCommandSlot(t *testing.T) {
	const key = "function:{orders}"
	for _, cmd := range []string{"FCALL", "fcall_ro"} {
		t.Run(cmd, func(t *testing.T) {
			check.Require.Equal(t, Slot(key), cmdSlot(cmd, []any{"get_order", 1, key, "arg"}))
			check.Require.Equal(t, -1, cmdSlot(cmd, []any{"get_order", 0, "arg"}))
			check.Require.Equal(t, -1, cmdSlot(cmd, []any{"get_order", 1}))
		})
	}
}

func TestStreamInfoCommandSlot(t *testing.T) {
	const key = "stream:{orders}"
	check.Require.Equal(t, Slot(key), cmdSlot("XINFO", []any{"STREAM", key}))
	check.Require.Equal(t, Slot(key), cmdSlot("xinfo", []any{"groups", key}))
	check.Require.Equal(t, Slot(key), cmdSlot("XINFO", []any{"CONSUMERS", key, "workers"}))
	check.Require.Equal(t, -1, cmdSlot("XINFO", []any{"HELP"}))
}

func TestStreamReadCommandSlot(t *testing.T) {
	const key = "{orders}:events"
	for _, cmd := range []PipeCmd{
		Cmd.Raw("XREAD", "COUNT", 2, "BLOCK", 1, "STREAMS", key, "{orders}:more", "0", "0"),
		Cmd.Raw("XREADGROUP", "GROUP", "streams", "STREAMS", "noack", "streams", key, ">"),
		Cmd.Raw("xreadgroup", "group", "g", "c", "CLAIM", 100, []byte("streams"), []byte(key), ">"),
	} {
		q := cmd.rawCmd()
		check.Require.Equal(t, Slot(key), q.slot())
	}
	for _, args := range [][]any{{"COUNT"}, {"GROUP", "streams"}, {"STREAMS"}, {"STREAMS", key}} {
		check.Require.Equal(t, -1, cmdSlot("XREAD", args))
	}
}

func TestListCommandSlot(t *testing.T) {
	const key = "{orders}:ready"
	check.Require.Equal(t, Slot(key), cmdSlot("LMPOP", []any{2, key, "{orders}:retry", "LEFT", "COUNT", 2}))
	check.Require.Equal(t, Slot(key), cmdSlot("lmpop", []any{"1", []byte(key), "RIGHT"}))
	check.Require.Equal(t, -1, cmdSlot("LMPOP", []any{0, "LEFT"}))
	check.Require.Equal(t, -1, cmdSlot("LMPOP", []any{1}))
}

func TestCountedSetCommandSlot(t *testing.T) {
	const key = "{orders}:ready"
	for _, cmd := range []string{"ZINTER", "ZUNION", "ZDIFF", "SINTERCARD", "ZINTERCARD"} {
		check.Require.Equal(t, Slot(key), cmdSlot(cmd, []any{1, key}), cmd)
		check.Require.Equal(t, -1, cmdSlot(cmd, []any{0, key}), cmd)
	}
	check.Require.Equal(t, Slot(key), cmdSlot("zmpop", []any{1, key, "MIN"}))
}

func TestBitmapCommandSlot(t *testing.T) {
	const key = "{metrics}:out"
	check.Require.Equal(t, Slot(key), cmdSlot("BITOP", []any{"AND", key, "{metrics}:source"}))
	check.Require.Equal(t, Slot(key), cmdSlot("bitop", []any{"NOT", []byte(key), "{metrics}:source"}))
	check.Require.Equal(t, -1, cmdSlot("BITOP", []any{"AND", key}))
}

func TestMSetExCommandSlot(t *testing.T) {
	const key = "{orders}:first"
	check.Require.Equal(t, Slot(key), cmdSlot("MSETEX", []any{"2", key, "a", "{orders}:second", "b", "NX"}))
	check.Require.Equal(t, -1, cmdSlot("MSETEX", []any{0, key, "a", "NX"}))
}

func TestModuleCommandSlot(t *testing.T) {
	const key = "{catalog}:product"
	check.Require.Equal(t, Slot(key), cmdSlot("JSON.GET", []any{key, "$"}))
	check.Require.Equal(t, Slot(key), cmdSlot("JSON.MGET", []any{key, "{catalog}:other", "$"}))
	check.Require.Equal(t, -1, cmdSlot("JSON.MGET", []any{"$"}))
	check.Require.Equal(t, Slot(key), cmdSlot("BF.EXISTS", []any{key, "sku"}))
	check.Require.Equal(t, Slot(key), cmdSlot("BF.CARD", []any{key}))
	for _, cmd := range []string{
		"FT.CREATE", "FT.ALTER", "FT.DROPINDEX", "ft.search", "FT.AGGREGATE",
		"FT.INFO", "FT._LIST", "FT.ALIASADD", "FT.ALIASUPDATE", "FT.ALIASDEL",
	} {
		check.Require.Equal(t, -1, cmdSlot(cmd, []any{"catalog", "*"}), cmd)
	}
}

func TestTimeSeriesCommandSlot(t *testing.T) {
	const key = "{sensor}:temperature"
	check.Require.Equal(t, Slot(key), cmdSlot("TS.ADD", []any{key, 0, 18.5}))
	check.Require.Equal(t, Slot(key), cmdSlot("TS.MADD", []any{key, 0, 18.5, key, 1, 19.0}))
	check.Require.Equal(t, Slot(key), cmdSlot("TS.NRANGE", []any{2, key, "{sensor}:humidity", "-", "+"}))
	check.Require.Equal(t, Slot(key), cmdSlot("ts.nrevrange", []any{"1", []byte(key), "-", "+"}))
	for _, cmd := range []string{"TS.MGET", "TS.MRANGE", "TS.MREVRANGE", "TS.QUERYINDEX", "TS.QUERYLABELS"} {
		check.Require.Equal(t, -1, cmdSlot(cmd, []any{"FILTER", "sensor=lab"}), cmd)
	}
}

func TestClusterExecWithCtxCancelsNodeDial(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const key = "orders"
	cluster := &Cluster{
		opts: []Option{WithDialFunc(func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			cancel()
			check.Require.ErrorIs(t, dialCtx.Err(), context.Canceled)
			return nil, dialCtx.Err()
		})},
	}
	setTestClusterSlot(cluster, Slot(key), "127.0.0.1:6379")
	conn, err := cluster.GetConnWithCtx(ctx)
	check.Require.NoError(t, err)
	defer conn.Close()
	getRes := Cmd.Raw("GET", key).ExecWithCtx(ctx, conn)
	check.Require.ErrorIs(t, getRes.Err(), context.Canceled)
}

// Test the conn.ReadOnly behaviour in a cluster setup with 1 replica per
// node.
func testConnReadOnlyWithReplicas(t *testing.T, ports []string) {
	t.Run("bind random without node", func(t *testing.T) {
		c := &Cluster{}
		defer func() { _ = c.Close() }()
		testWithReplicaBindRandomWithoutNode(t, c)
	})

	t.Run("bind empty slot", func(t *testing.T) {
		c := &Cluster{startupNodes: []string{ports[0]}}
		defer func() { _ = c.Close() }()
		testWithReplicaBindEmptySlot(t, c)
	})

	t.Run("with refresh", func(t *testing.T) {
		c := &Cluster{startupNodes: []string{ports[0]}}
		defer func() { _ = c.Close() }()
		testWithReplicaClusterRefresh(t, c, ports)

		// at this point the cluster has refreshed its mapping
		testReadWriteFromReplica(t, c, ports[NumClusterNodes:])

		testReadOnlyWithRandomConn(t, c, ports[NumClusterNodes:])

		testRetryReadOnlyConn(t, c, ports[:NumClusterNodes], ports[NumClusterNodes:])
	})
}

func testRetryReadOnlyConn(t *testing.T, c *Cluster, masters []string, replicas []string) {
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	check.Assert.NoError(t, conn.ReadOnly(), "ReadOnly")
	rc := newRetryConn(conn, 4, time.Second)

	// keys "a" and "b" are not in the same slot - bind to "a" and
	// then ask for "b" to force a redirect.
	check.Assert.NoError(t, conn.BindWithCtx(baseCtx(), "a"), "Bind")
	addr1 := assertBoundTo(t, conn, replicas)

	if _, err := rc.Do("GET", "b"); check.Assert.NoError(t, err, "GET b") {
		addr2 := assertBoundTo(t, conn, replicas)
		check.Assert.True(t, addr1 != addr2, "Bound to different replica")

		// conn is now bound to the node serving slot "b". Send a READWRITE
		// command and get "b" again, should re-bind to the same slot, but to
		// the master.
		_, err := rc.Do("READWRITE")
		check.Assert.NoError(t, err, "READWRITE")
		if _, err := rc.Do("GET", "b"); check.Assert.NoError(t, err, "GET b") {
			addr3 := assertBoundTo(t, conn, masters)
			check.Assert.True(t, addr2 != addr3, "Bound to the master")
		}
	}
}

// assert that conn is bound to one of the specified ports.
func assertBoundTo(t *testing.T, conn *_ClusterConn, ports []string) string {
	conn.mu.Lock()
	addr := conn.boundAddr
	conn.mu.Unlock()

	found := false
	for _, port := range ports {
		if strings.HasSuffix(addr, port) {
			found = true
			break
		}
	}
	check.Assert.True(t, found, "Bound address")
	return addr
}

func testReadOnlyWithRandomConn(t *testing.T, c *Cluster, replicas []string) {
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	check.Assert.NoError(t, conn.ReadOnly(), "ReadOnly")
	check.Assert.NoError(t, conn.BindWithCtx(baseCtx()), "Bind")

	// it should now be bound to a random replica
	assertBoundTo(t, conn, replicas)
}

func testReadWriteFromReplica(t *testing.T, c *Cluster, replicas []string) {
	conn1 := getConn(c).(*_ClusterConn)
	defer conn1.Close()

	_, err := conn1.doOnce("SET", "k1", "a")
	check.Assert.NoError(t, err, "SET on master")

	conn2 := getConn(c).(*_ClusterConn)
	defer conn2.Close()
	_ = conn2.ReadOnly()

	// can read the key from the replica (may take a moment to replicate,
	// so retry a few times)
	var got string
	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		var reply any
		reply, err = conn2.doOnce("GET", "k1")
		if err == nil {
			got, err = stringReply(reply)
			if err == nil && got == "a" {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if check.Assert.NoError(t, err, "GET from replica") {
		check.Assert.Equal(t, "a", got, "expected value")
	}

	// bound address should be a replica
	assertBoundTo(t, conn2, replicas)

	// write command should fail with a MOVED
	if _, err = conn2.doOnce("SET", "k1", "b"); check.Assert.Error(t, err, "SET on ReadOnly conn") {
		check.Assert.Contains(t, err.Error(), "MOVED", "MOVED error")
	}

	// sending READWRITE switches the connection back to read from master
	_, err = conn2.doOnce("READWRITE")
	check.Assert.NoError(t, err, "READWRITE")

	// now even a GET fails with a MOVED
	if _, err = conn2.doOnce("GET", "k1"); check.Assert.Error(t, err, "GET on replica conn after READWRITE") {
		check.Assert.Contains(t, err.Error(), "MOVED", "MOVED error")
	}
}

func testWithReplicaBindEmptySlot(t *testing.T, c *Cluster) {
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	// key "a" is not in node at [0], so will generate a refresh and connect
	// to a random node (to node at [0]).
	check.Assert.NoError(t, conn.BindWithCtx(baseCtx(), "a"), "Bind to missing slot")
	if _, err := conn.doOnce("GET", "a"); check.Assert.Error(t, err, "GET") {
		check.Assert.Contains(t, err.Error(), "MOVED", "MOVED error")
	}

	waitForClusterRefresh(c, func() {
		for i, v := range c.state.Load().mapping {
			if !check.Assert.True(t, len(v) > 0, "Addr for %d", i) {
				break
			}
		}
	})
}

func testWithReplicaBindRandomWithoutNode(t *testing.T, c *Cluster) {
	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()
	if err := conn.BindWithCtx(baseCtx()); check.Assert.Error(t, err, "Bind fails") {
		check.Assert.Contains(t, err.Error(), "failed to get a connection", "expected message")
	}
}

func testWithReplicaClusterRefresh(t *testing.T, c *Cluster, ports []string) {
	err := c.Refresh()
	if check.Assert.NoError(t, err, "Refresh") {
		var prev string
		pix := -1
		m := c.state.Load().mapping
		for ix, node := range m {
			if check.Assert.Equal(t, 2, len(node), "Mapping for slot %d must have 2 nodes", ix) {
				if node[0] != prev || ix == len(m)-1 {
					prev = node[0]
					t.Logf("%5d: %s\n", ix, node[0])
					pix++
				}
				if check.Assert.True(t, len(node[0]) > 0) {
					split0, split1 := strings.Index(node[0], ":"), strings.Index(node[1], ":")
					check.Assert.True(t, slices.Contains(ports, node[0][split0:]), "unexpected address %q", node[0])
					check.Assert.True(t, slices.Contains(ports, node[1][split1:]), "unexpected address %q", node[1])
				}
			} else {
				break
			}
		}
	}
}

func testConnReadOnlyNoReplica(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: []string{ports[0]},
	}
	defer func() { _ = c.Close() }()
	check.Require.NoError(t, c.Refresh(), "Refresh")

	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()
	cc := conn
	check.Assert.NoError(t, cc.ReadOnly(), "ReadOnly")

	// both get and set work, because the connection is on a master
	_, err := cc.doOnce("SET", "b", 1)
	check.Assert.NoError(t, err, "SET")
	reply, err := cc.doOnce("GET", "b")
	check.Require.NoError(t, err, "GET")
	v, err := int64Reply(reply)
	if check.Assert.NoError(t, err, "GET") {
		check.Assert.Equal(t, int64(1), v, "expected result")
	}

	conn2 := getConn(c).(*_ClusterConn)
	defer conn2.Close()
	cc2 := conn2
	check.Assert.NoError(t, cc2.BindWithCtx(baseCtx()), "Bind")
	check.Assert.Error(t, cc2.ReadOnly(), "ReadOnly after Bind")
}

func testConnBind(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: ports,
		opts:         []Option{WithConnectTimeout(2 * time.Second)},
	}
	defer func() { _ = c.Close() }()
	check.Require.NoError(t, c.Refresh(), "Refresh")

	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()

	if err := conn.BindWithCtx(baseCtx(), "A", "B"); check.Assert.Error(t, err, "Bind with different keys") {
		check.Assert.Contains(t, err.Error(), "keys do not belong to the same slot", "expected message")
	}
	check.Assert.NoError(t, conn.BindWithCtx(baseCtx(), "A"), "Bind")
	if err := conn.BindWithCtx(baseCtx(), "B"); check.Assert.Error(t, err, "Bind after Bind") {
		check.Assert.Contains(t, err.Error(), "connection already bound", "expected message")
	}

	conn2 := getConn(c).(*_ClusterConn)
	defer conn2.Close()

	check.Assert.NoError(t, conn2.BindWithCtx(baseCtx()), "Bind without key")
}

func testConnBlankDo(t *testing.T, ports []string) {
	c := &Cluster{
		startupNodes: ports,
		opts:         []Option{WithConnectTimeout(2 * time.Second)},
	}
	defer func() { _ = c.Close() }()
	check.Require.NoError(t, c.Refresh(), "Refresh")

	conn := getConn(c).(*_ClusterConn)
	defer conn.Close()
	cconn := conn

	_, err := conn.doOnce("")
	check.Assert.NoError(t, err)
	check.Assert.Nil(t, cconn.conn)

	err = cconn.BindWithCtx(baseCtx(), "A")
	check.Assert.NoError(t, err, "Bind")
	check.Assert.NotNil(t, cconn.conn)
}

func testClusterReadTimeout(t *testing.T, ports []string) {
	cluster := &Cluster{
		startupNodes: []string{ports[0]},
		opts: []Option{
			WithConnectTimeout(2 * time.Second),
			WithReadTimeout(time.Second),
		},
	}
	defer func() { _ = cluster.Close() }()
	check.Require.NoError(t, cluster.Refresh())

	t.Run("command uses dial timeout", func(t *testing.T) {
		conn := getConn(cluster)
		defer conn.Close()

		var timeout net.Error
		blpopRes := Cmd.Raw("BLPOP", "x", 2).Exec(conn)
		check.Require.ErrorAs(t, blpopRes.Err(), &timeout)
		check.Require.True(t, timeout.Timeout())
	})
	t.Run("context cannot extend dial timeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		conn, err := cluster.GetConnWithCtx(ctx)
		check.Require.NoError(t, err)
		defer conn.Close()

		check.Require.NoError(t, conn.Send("BLPOP", "x", 2))
		check.Require.NoError(t, conn.Flush())
		var timeout net.Error
		check.Require.ErrorAs(t, conn.Receive().Err(), &timeout)
		check.Require.True(t, timeout.Timeout())
	})
}

func TestConnClose(t *testing.T) {
	c := &Cluster{
		startupNodes: []string{":6379"},
	}
	defer func() { _ = c.Close() }()

	conn := getConn(c).(*_ClusterConn)
	check.Require.NoError(t, conn.close(), "Close")

	_, err := conn.doOnce("A")
	if check.Assert.Error(t, err, "Do after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if check.Assert.Error(t, conn.Err(), "Err after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	check.Assert.NoError(t, conn.close(), "repeated close has no cleanup error")
	check.Assert.ErrorIs(t, conn.Err(), _ErrClusterClosed)
	if check.Assert.Error(t, conn.Flush(), "Flush after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if check.Assert.Error(t, conn.Send("A"), "Send after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	_, err = conn.receiveWithCtx(baseCtx())
	if check.Assert.Error(t, err, "Receive after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	cc := conn
	if check.Assert.Error(t, cc.BindWithCtx(baseCtx(), "A"), "Bind after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
	if check.Assert.Error(t, cc.ReadOnly(), "ReadOnly after Close") {
		check.Assert.Contains(t, err.Error(), "redix: cluster closed", "expected message")
	}
}

func TestIsRedisError(t *testing.T) {
	err := error(Error("CROSSSLOT some message"))
	check.Assert.True(t, IsCrossSlot(err), "CrossSlot")
	check.Assert.False(t, isTryAgain(err), "CrossSlot")
	err = Error("TRYAGAIN some message")
	check.Assert.False(t, IsCrossSlot(err), "TryAgain")
	check.Assert.True(t, isTryAgain(err), "TryAgain")
	err = io.EOF
	check.Assert.False(t, IsCrossSlot(err), "EOF")
	check.Assert.False(t, isTryAgain(err), "EOF")
	err = Error("ERR some error")
	check.Assert.False(t, IsCrossSlot(err), "ERR")
	check.Assert.False(t, isTryAgain(err), "ERR")
}

func TestBatchMultiKeyCrossSlot(t *testing.T) {
	// A Cluster with empty pools ensures any unexpected network dial fails loudly,
	// proving CROSSSLOT is rejected client-side before sending a request.
	cluster := &Cluster{}
	script := Script.Lua("return 1")
	fn := Script.Func("my_fn")

	crossSlotCmds := []struct {
		name string
		cmd  PipeCmd
	}{
		{"MGet", Cmd.MGet("{a}:1", "{b}:2")},
		{"Del", Cmd.Del("{a}:1", "{b}:2")},
		{"MSet", Cmd.MSet("{a}:1", "v1", "{b}:2", "v2")},
		{"MSetEx", Cmd.MSetEx("{a}:1", "v1", "{b}:2", "v2")},
		{"Rename", Cmd.Rename("{a}:1", "{b}:2")},
		{"LMove", Cmd.LMove("{a}:1", "{b}:2", "LEFT", "RIGHT")},
		{"SMove", Cmd.SMove("{a}:1", "{b}:2", "m")},
		{"BLPop", Cmd.BLPop(time.Second, "{a}:1", "{b}:2")},
		{"LMPop", Cmd.LMPop("LEFT", "{a}:1", "{b}:2")},
		{"BitOp", Cmd.BitOp("AND", "{a}:dest", "{b}:src")},
		{"XRead", Cmd.Raw("XREAD", "COUNT", 2, "STREAMS", "{a}:1", "{b}:2", "0", "0")},
		{"Eval", script.Eval("{a}:1", "{b}:2").Args("arg")},
		{"FCall", fn.Call("{a}:1", "{b}:2").Args("arg")},
		{"ZUnionStore", Cmd.Raw("ZUNIONSTORE", "{a}:dest", 2, "{a}:1", "{b}:2")},
		{"TSMAdd", Cmd.TSMAdd("{a}:1", 1, 1.0, "{b}:2", 2, 2.0)},
		{"GeoSearchStore", Cmd.GeoSearchStore("{a}:dest", "{b}:src")},
		{"PFMerge", Cmd.PFMerge("{a}:dest", "{b}:src")},
	}

	for _, tc := range crossSlotCmds {
		t.Run("Pipe/"+tc.name, func(t *testing.T) {
			_, err := Pipe.Batch(tc.cmd).Exec(cluster)
			check.Require.True(t, IsCrossSlot(err), "got %v", err)
		})
		t.Run("Tx/"+tc.name, func(t *testing.T) {
			err := Tx.Batch(tc.cmd).Exec(cluster).Err()
			check.Require.True(t, IsCrossSlot(err), "got %v", err)
		})
	}

	// Same-slot multi-key commands must pass mergeSlot cleanly (including MSetEx values that differ in slot).
	for _, cmd := range []PipeCmd{
		Cmd.MGet("{a}:1", "{a}:2"),
		Cmd.MSet("{a}:1", "{b}:val", "{a}:2", "{c}:val"),
		Cmd.MSetEx("{a}:1", "{b}:val", "{a}:2", "{c}:val"),
		Cmd.Raw("XREAD", "COUNT", 2, "STREAMS", "{a}:1", "{a}:2", "0", "0"),
		script.Eval("{a}:1", "{a}:2").Args("{b}:arg"),
		fn.Call("{a}:1", "{a}:2").Args("{b}:arg"),
		Cmd.BitOp("AND", "{a}:dest", "{a}:src1", "{a}:src2"),
		Cmd.Raw("ZUNIONSTORE", "{a}:dest", 2, "{a}:1", "{a}:2"),
	} {
		q := cmd.rawCmd()
		slot, ok := q.mergeSlot(-1)
		check.Require.True(t, ok, q.cmd)
		check.Require.Equal(t, Slot("{a}:1"), slot, q.cmd)
	}
}
