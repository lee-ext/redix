//go:build redix_whitebox

package redix

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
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

func setTestClusterSlot(c *Cluster, slot int, addrs ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := &_ClusterState{}
	if cur := c.state.Load(); cur != nil {
		*next = *cur
	}
	next.mapping[slot] = addrs
	c.state.Store(next)
}

func getTestClusterSlot(c *Cluster, slot int) []string {
	if st := c.state.Load(); st != nil {
		return st.mapping[slot]
	}
	return nil
}

type _FailArg struct{ err error }

func (a _FailArg) AppendRedisArg([]byte) ([]byte, error) {
	return nil, a.err
}

func TestEncodeFailureKeepsConnHealthy(t *testing.T) {
	var wire bytes.Buffer
	raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn("+OK\r\n", &wire))
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	defer conn.Close()

	// JSON marshal error on a single command must not write or close conn.
	res := Cmd.Set("k", JSON(make(chan int))).Exec(conn)
	check.Require.Error(t, res.Err())
	check.Require.Equal(t, 0, wire.Len())
	check.Require.NoError(t, conn.Err())

	// Custom Argument error via Send must not write, increment pending, or close conn.
	encodeErr := errors.New("encode boom")
	check.Require.ErrorIs(t, conn.Send("SET", "k", _FailArg{err: encodeErr}), encodeErr)
	check.Require.Equal(t, 0, wire.Len())
	check.Require.NoError(t, conn.Err())

	// Pipeline encoding failure mid-batch must not send earlier commands or drop conn.
	pipe := Pipe.Batch(
		Cmd.Set("k1", "v1"),
		Cmd.Set("k2", JSON(make(chan int))),
	)
	_, err = pipe.Send(conn)
	check.Require.Error(t, err)
	check.Require.Equal(t, 0, wire.Len())
	check.Require.NoError(t, conn.Err())

	// The connection remains completely usable afterwards.
	okVal, present, err := Cmd.Ping().Exec(conn).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "OK", okVal)
}

func TestUnsupportedArgTypesRejected(t *testing.T) {
	var wire bytes.Buffer
	raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn("+OK\r\n", &wire))
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	defer conn.Close()

	type user struct {
		ID   int
		Name string
	}
	res := Cmd.Set("k", user{ID: 1, Name: "Lee"}).Exec(conn)
	check.Require.ErrorContains(t, res.Err(), "unsupported argument type")
	check.Require.Equal(t, 0, wire.Len())
	check.Require.NoError(t, conn.Err())

	s := "hello"
	res = Cmd.Set("k", &s).Exec(conn)
	check.Require.ErrorContains(t, res.Err(), "unsupported argument type *string")
	check.Require.Equal(t, 0, wire.Len())
	check.Require.NoError(t, conn.Err())

	// Supported scalar types still encode cleanly.
	check.Require.NoError(t, Cmd.Raw("MSET", "a", uint64(42), "b", int8(-3), "c", float32(1.5), "d", true, "e", nil).Exec(conn).Err())
	check.Require.True(t, strings.Contains(wire.String(), "$2\r\n42\r\n"))
	check.Require.True(t, strings.Contains(wire.String(), "$2\r\n-3\r\n"))
}

func TestBlockingCommandEffectiveReadTimeout(t *testing.T) {
	c := &_Conn{readTimeout: 3 * time.Second}

	qBLPop := Cmd.BLPop(5*time.Second, "list").rawCmd()
	check.Require.Equal(t, 8*time.Second, c.effectiveReadTimeout(&qBLPop))

	qBLPopInf := Cmd.BLPop(0, "list").rawCmd()
	check.Require.Equal(t, time.Duration(0), c.effectiveReadTimeout(&qBLPopInf))

	qBLMove := Cmd.BLMove("a", "b", "LEFT", "RIGHT", 5*time.Second).rawCmd()
	check.Require.Equal(t, 8*time.Second, c.effectiveReadTimeout(&qBLMove))

	qXReadBlock := Cmd.Raw("XREAD", "BLOCK", 5000, "STREAMS", "s", "0").rawCmd()
	check.Require.Equal(t, 8*time.Second, c.effectiveReadTimeout(&qXReadBlock))

	qXReadInf := Cmd.Raw("XREAD", "BLOCK", 0, "STREAMS", "s", "0").rawCmd()
	check.Require.Equal(t, time.Duration(0), c.effectiveReadTimeout(&qXReadInf))

	qXReadNoBlock := Cmd.Raw("XREAD", "STREAMS", "s", "0").rawCmd()
	check.Require.Equal(t, 3*time.Second, c.effectiveReadTimeout(&qXReadNoBlock))

	qGet := Cmd.Get("k").rawCmd()
	check.Require.Equal(t, 3*time.Second, c.effectiveReadTimeout(&qGet))
}

func TestBlockingCommandOutlivesDefaultReadTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()

		go func() {
			br := bufio.NewReader(peer)
			// Read the 4-line RESP array (*3, $5, BLPOP, $1, k, $1, 5).
			for range 7 {
				if _, err := br.ReadString('\n'); err != nil {
					return
				}
			}
			time.Sleep(4 * time.Second)
			_, _ = peer.Write([]byte("*2\r\n$1\r\nk\r\n$3\r\nval\r\n"))
		}()

		conn := pooledTestConn(newConn(client, RESP2, 3*time.Second, 3*time.Second))
		defer conn.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		pair, present, err := Cmd.BLPop(5*time.Second, "k").ExecWithCtx(ctx, conn).GetT2[string, string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, [2]bool{true, true}, present)
		check.Require.Equal(t, T2[string, string]{V0: "k", V1: "val"}, pair)
	})
}

func TestPoolRecoversAfterServerRestart(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check.Require.NoError(t, err)
	defer ln.Close()

	var serverConns atomic.Int64
	var closeExisting atomic.Bool
	closeCh := make(chan struct{})

	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			gen := serverConns.Add(1)
			go func(c net.Conn, firstGen bool) {
				defer c.Close()
				if firstGen {
					go func() {
						<-closeCh
						_ = c.Close()
					}()
				}
				br := bufio.NewReader(c)
				for {
					line, err := br.ReadString('\n')
					if err != nil {
						return
					}
					if strings.HasPrefix(line, "*") {
						// Drain array elements (simple 1-arg PING).
						_, _ = br.ReadString('\n')
						_, _ = br.ReadString('\n')
						if firstGen && closeExisting.Load() {
							return
						}
						_, _ = c.Write([]byte("+PONG\r\n"))
					}
				}
			}(nc, gen == 1)
		}
	}()

	pool, err := DialPool(ln.Addr().String(), WithProtocol(RESP2))
	check.Require.NoError(t, err)
	defer pool.Close()

	check.Require.NoError(t, Cmd.Ping().Exec(pool).Err())
	check.Require.Equal(t, 1, pool.IdleCount())

	// Simulate Redis restart closing the idle connection.
	closeExisting.Store(true)
	close(closeCh)
	time.Sleep(20 * time.Millisecond)

	// Next command transparently detects the dead idle socket (or retries) and succeeds.
	val, ok, err := Cmd.Ping().Exec(pool).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "PONG", val)
	check.Require.True(t, serverConns.Load() >= 2)
}

func TestPoolRetryOnTransientEOF(t *testing.T) {
	var attempts atomic.Int32
	pool := newDialPool("127.0.0.1:6379", WithProtocol(RESP2), WithDialFunc(func(context.Context, string, string) (net.Conn, error) {
		if attempts.Add(1) == 1 {
			return &_TestConn{Reader: strings.NewReader(""), Writer: io.Discard}, nil
		}
		return &_TestConn{Reader: strings.NewReader("+PONG\r\n"), Writer: io.Discard}, nil
	}))
	defer pool.Close()

	val, ok, err := Cmd.Ping().Exec(pool).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "PONG", val)
	check.Require.Equal(t, int32(2), attempts.Load())

	// WithMaxRetries(0) disables retries.
	attempts.Store(0)
	poolNoRetry := newDialPool("127.0.0.1:6379", WithProtocol(RESP2), WithMaxRetries(0), WithDialFunc(func(context.Context, string, string) (net.Conn, error) {
		attempts.Add(1)
		return &_TestConn{Reader: strings.NewReader(""), Writer: io.Discard}, nil
	}))
	defer poolNoRetry.Close()

	check.Require.ErrorIs(t, Cmd.Ping().Exec(poolNoRetry).Err(), io.EOF)
	check.Require.Equal(t, int32(1), attempts.Load())
}

func TestPoolDefaultWaitAndClusterDoubleClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := DialPool("", WithMaxActive(1), WithProtocol(RESP2), dialTestConn("+PONG\r\n", io.Discard))
		check.Require.NoError(t, err)
		defer p.Close()

		c1, err := p.GetConn()
		check.Require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			c2, err := p.GetConn()
			if err == nil {
				c2.Close()
			}
			done <- err
		}()
		synctest.Wait()
		c1.Close()
		check.Require.NoError(t, <-done)
	})

	cluster := &Cluster{}
	check.Require.NoError(t, cluster.Close())
	check.Require.NoError(t, cluster.Close())
}

func TestClusterReadOnlyZeroExtraRTTAndRoundRobin(t *testing.T) {
	var masterHits, r1Hits, r2Hits, readOnlyCmds, readWriteCmds atomic.Int32
	master := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		masterHits.Add(1)
		return "master"
	})
	defer master.Close()

	makeReplica := func(name string, hits *atomic.Int32) *fixture.MockServer {
		return fixture.StartMockServer(t, func(cmd string, args ...string) any {
			switch strings.ToUpper(cmd) {
			case "READONLY":
				readOnlyCmds.Add(1)
				return "OK"
			case "READWRITE":
				readWriteCmds.Add(1)
				return "OK"
			default:
				hits.Add(1)
				return name
			}
		})
	}
	r1 := makeReplica("r1", &r1Hits)
	defer r1.Close()
	r2 := makeReplica("r2", &r2Hits)
	defer r2.Close()

	cluster := &Cluster{opts: []Option{WithProtocol(RESP2)}}
	defer cluster.Close()
	setTestClusterSlot(cluster, Slot("k"), master.Addr, r1.Addr, r2.Addr)

	ro := cluster.ReadOnly()
	for range 6 {
		val, ok, err := Cmd.Get("k").Exec(ro).Get[string]()
		check.Require.NoError(t, err)
		check.Require.True(t, ok)
		check.Require.True(t, val == "r1" || val == "r2")
	}
	check.Require.Zero(t, masterHits.Load())
	check.Require.Equal(t, int32(3), r1Hits.Load())
	check.Require.Equal(t, int32(3), r2Hits.Load())
	// Each replica connection should send READONLY only once and never READWRITE.
	check.Require.Equal(t, int32(2), readOnlyCmds.Load())
	check.Require.Zero(t, readWriteCmds.Load())
}

func TestClusterCrossSlotPipelineAutoGroup(t *testing.T) {
	nodeA := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return "A:" + args[0]
	})
	defer nodeA.Close()
	nodeB := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return "B:" + args[0]
	})
	defer nodeB.Close()

	cluster := &Cluster{opts: []Option{WithProtocol(RESP2)}}
	defer cluster.Close()
	setTestClusterSlot(cluster, Slot("{a}:1"), nodeA.Addr)
	setTestClusterSlot(cluster, Slot("{b}:2"), nodeB.Addr)

	results, err := Pipe.Batch(
		Cmd.Get("{a}:1"),
		Cmd.Get("{b}:2"),
		Cmd.Get("{a}:3"),
		Cmd.Get("{b}:4"),
	).Exec(cluster)
	check.Require.NoError(t, err)
	check.Require.Equal(t, 4, len(results))

	wants := []string{"A:{a}:1", "B:{b}:2", "A:{a}:3", "B:{b}:4"}
	for i, want := range wants {
		got, ok, err := results[i].Get[string]()
		check.Require.NoError(t, err)
		check.Require.True(t, ok)
		check.Require.Equal(t, want, got)
	}

	// A single command spanning multiple slots must still be rejected client-side.
	_, err = Pipe.Batch(Cmd.MGet("{a}:1", "{b}:2")).Exec(cluster)
	check.Require.True(t, IsCrossSlot(err), "got %v", err)
}

func TestClusterFailoverRetry(t *testing.T) {
	var attempts atomic.Int32
	node := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		if strings.EqualFold(cmd, "CLUSTER") {
			return fixture.Error("ERR unsupported")
		}
		switch attempts.Add(1) {
		case 1:
			return fixture.Error("CLUSTERDOWN Hash slot not served")
		case 2:
			return fixture.Error("LOADING Redis is loading the dataset in memory")
		default:
			return "recovered"
		}
	})
	defer node.Close()

	cluster := &Cluster{
		startupNodes: []string{node.Addr},
		opts:         []Option{WithProtocol(RESP2)},
		maxRetries:   1,
	}
	defer cluster.Close()
	setTestClusterSlot(cluster, Slot("k"), node.Addr)

	val, ok, err := Cmd.Get("k").Exec(cluster).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "recovered", val)
	check.Require.Equal(t, int32(3), attempts.Load())
}

func TestClusterRefreshCooldownAndMovedBypass(t *testing.T) {
	var refreshes atomic.Int32
	cluster := &Cluster{
		startupNodes: []string{"127.0.0.1:7000"},
		opts: []Option{WithProtocol(RESP2), WithDialFunc(func(context.Context, string, string) (net.Conn, error) {
			refreshes.Add(1)
			return nil, errors.New("offline")
		})},
	}
	defer cluster.Close()

	// Record a recent refresh; background requestRefresh(nil) must respect cooldown.
	cluster.mu.Lock()
	cluster.lastRefresh = _NowFunc()
	cluster.mu.Unlock()

	cluster.requestRefresh(nil)
	waitForClusterRefresh(cluster, nil)
	check.Require.Zero(t, refreshes.Load())

	// Explicit MOVED with a new owner must bypass cooldown and update lock-free state.
	cluster.requestRefresh(&_RedirError{Type: "MOVED", NewSlot: 42, Addr: "127.0.0.1:7001"})
	check.Require.Equal(t, []string{"127.0.0.1:7001"}, getTestClusterSlot(cluster, 42))
	waitForClusterRefresh(cluster, nil)
	check.Require.True(t, refreshes.Load() >= 1)
}

func TestPoolDrainsMultipleStaleIdleConns(t *testing.T) {
	var dialed atomic.Int32
	pool := newDialPool("127.0.0.1:6379", WithProtocol(RESP2), WithMaxIdle(4), WithDialFunc(func(context.Context, string, string) (net.Conn, error) {
		if dialed.Add(1) <= 3 {
			// First 3 connections succeed on initial use, then EOF on reuse.
			return &_TestConn{Reader: strings.NewReader("+PONG\r\n"), Writer: io.Discard}, nil
		}
		return &_TestConn{Reader: strings.NewReader("+PONG\r\n"), Writer: io.Discard}, nil
	}))
	defer pool.Close()

	// Warm 3 idle connections whose readers are now exhausted (EOF on next read).
	var conns []Conn
	for range 3 {
		c, err := pool.GetConn()
		check.Require.NoError(t, err)
		check.Require.NoError(t, Cmd.Ping().Exec(c).Err())
		conns = append(conns, c)
	}
	for _, c := range conns {
		check.Require.NoError(t, c.Close())
	}
	check.Require.Equal(t, 3, pool.IdleCount())

	// Even with default maxRetries=1, all 3 dead idle conns are drained and the 4th fresh conn succeeds.
	val, ok, err := Cmd.Ping().Exec(pool).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "PONG", val)
	check.Require.Equal(t, int32(4), dialed.Load())
}

func TestPubSubAndStreamIterators(t *testing.T) {
	// PubSubReceiver.Events yields ack and message, then stops on break.
	wire := "*3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n" +
		"*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$5\r\nhello\r\n"
	raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(wire, io.Discard))
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	defer conn.Close()

	sub, err := PubSub.Subscribe(conn, "ch")
	check.Require.NoError(t, err)

	var kinds []string
	for ev, err := range sub.Events(t.Context()) {
		check.Require.NoError(t, err)
		kinds = append(kinds, ev.PubSubKind())
		if msg, ok := ev.(PubSubMsg); ok {
			body, err := msg.Get[string]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, "hello", body)
			break
		}
	}
	check.Require.Equal(t, []string{"subscribe", "message"}, kinds)

	// StreamReceiver.Batches drains non-blocking stream reads and stops cleanly on empty reply.
	streamWire := "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nk\r\n$1\r\nv\r\n" +
		"$-1\r\n"
	raw2, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(streamWire, io.Discard))
	check.Require.NoError(t, err)
	conn2 := pooledTestConn(raw2)
	defer conn2.Close()

	reader := Stream.Read(conn2, 10, 0, StreamCursor{Key: "s", ID: "0-0"})
	var ids []string
	for batches, err := range reader.Batches(t.Context()) {
		check.Require.NoError(t, err)
		for _, b := range batches {
			ids = append(ids, b.IDs()...)
		}
	}
	check.Require.Equal(t, []string{"1-0"}, ids)
}

func TestZeroAllocErrorClassifiers(t *testing.T) {
	errMoved := Error("MOVED 3999 127.0.0.1:7001")
	errDown := Error("CLUSTERDOWN Hash slot not served")

	allocs := testing.AllocsPerRun(200, func() {
		if !isServerError(errMoved) || !isRedisErr(errMoved, "MOVED") || !isClusterFailoverErr(errDown) {
			t.Fatal("unexpected classification")
		}
	})
	check.Require.Zero(t, allocs)
}

func TestClusterPipelinePartialMovedAndAskRetry(t *testing.T) {
	var nodeCAsking atomic.Int32
	var nodeAHits atomic.Int32

	nodeC := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		switch strings.ToUpper(cmd) {
		case "ASKING":
			nodeCAsking.Add(1)
			return "OK"
		case "CLUSTER":
			return fixture.Error("ERR unsupported")
		default:
			return "C:" + args[0]
		}
	})
	defer nodeC.Close()

	nodeA := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		if strings.EqualFold(cmd, "CLUSTER") {
			return fixture.Error("ERR unsupported")
		}
		if args[0] == "{a}:ask" {
			return fixture.Error("ASK " + strconv.Itoa(Slot("{a}:ask")) + " " + nodeC.Addr)
		}
		nodeAHits.Add(1)
		return "A:" + args[0]
	})
	defer nodeA.Close()

	nodeB := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		if strings.EqualFold(cmd, "CLUSTER") {
			return fixture.Error("ERR unsupported")
		}
		if args[0] == "{b}:moved" {
			return fixture.Error("MOVED " + strconv.Itoa(Slot("{b}:moved")) + " " + nodeC.Addr)
		}
		return fixture.Error("WRONGTYPE Operation against a key holding the wrong kind of value")
	})
	defer nodeB.Close()

	cluster := &Cluster{opts: []Option{WithProtocol(RESP2)}}
	defer cluster.Close()
	setTestClusterSlot(cluster, Slot("{a}:ok"), nodeA.Addr)
	setTestClusterSlot(cluster, Slot("{b}:moved"), nodeB.Addr)

	results, err := Pipe.Batch(
		Cmd.Get("{a}:ok"),
		Cmd.Get("{b}:moved"),
		Cmd.Get("{a}:ask"),
		Cmd.Get("{b}:err"),
	).Exec(cluster)
	check.Require.NoError(t, err)
	check.Require.Equal(t, 4, len(results))

	// Command 0 succeeded on first pass and must not be re-executed.
	v0, ok, err := results[0].Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "A:{a}:ok", v0)
	check.Require.Equal(t, int32(1), nodeAHits.Load())

	// Command 1 followed MOVED to nodeC and updated the lock-free slot snapshot.
	v1, ok, err := results[1].Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "C:{b}:moved", v1)
	check.Require.Equal(t, []string{nodeC.Addr}, getTestClusterSlot(cluster, Slot("{b}:moved")))

	// Command 2 followed ASK with ASKING to nodeC.
	v2, ok, err := results[2].Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "C:{a}:ask", v2)
	check.Require.Equal(t, int32(1), nodeCAsking.Load())

	// Command 3 kept its non-redirect Redis error untouched.
	check.Require.ErrorContains(t, results[3].Err(), "WRONGTYPE")
}

func TestExpiredCtxDoesNotCloseConn(t *testing.T) {
	raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn("+PONG\r\n", io.Discard))
	check.Require.NoError(t, err)
	conn := pooledTestConn(raw)
	defer conn.Close()

	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()

	check.Require.ErrorIs(t, Cmd.Ping().ExecWithCtx(expired, conn).Err(), context.DeadlineExceeded)
	check.Require.NoError(t, conn.Err())

	check.Require.ErrorIs(t, conn.ReceiveWithCtx(expired).Err(), context.DeadlineExceeded)
	check.Require.NoError(t, conn.Err())

	// Connection remains completely usable afterwards.
	val, ok, err := Cmd.Ping().Exec(conn).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, ok)
	check.Require.Equal(t, "PONG", val)
}

func TestBlockingRoutesAndTSReadTimeout(t *testing.T) {
	qBLMPop := rawCommand("BLMPOP", 5, 2, "{a}:1", "{a}:2", "LEFT")
	slot, ok := qBLMPop.mergeSlot(-1)
	check.Require.True(t, ok)
	check.Require.Equal(t, Slot("{a}:1"), slot)

	qBLMPopCross := rawCommand("BLMPOP", 5, 2, "{a}:1", "{b}:2", "LEFT")
	_, ok = qBLMPopCross.mergeSlot(-1)
	check.Require.False(t, ok)

	qBZPopCross := rawCommand("BZPOPMIN", "{a}:1", "{b}:2", 5)
	_, ok = qBZPopCross.mergeSlot(-1)
	check.Require.False(t, ok)

	qBRPopLPushCross := rawCommand("BRPOPLPUSH", "{a}:1", "{b}:2", 5)
	_, ok = qBRPopLPushCross.mergeSlot(-1)
	check.Require.False(t, ok)

	c := &_Conn{readTimeout: 3 * time.Second}
	qTSRead := Cmd.TSRead("ts:1", 0, "BLOCK", 5000).rawCmd()
	check.Require.Equal(t, 8*time.Second, c.effectiveReadTimeout(&qTSRead))

	// StreamReceiver stores keys+IDs in q.words; firstKey must still extract the first stream key.
	qStream := rawCommand("XREAD", "COUNT", 1, "STREAMS")
	qStream.words = []string{"orders", "0-0"}
	firstKey, hasKey := qStream.firstKey()
	check.Require.True(t, hasKey)
	check.Require.Equal(t, "orders", firstKey)
}

func TestClusterRetryNetErrHonorsMaxRetries(t *testing.T) {
	var attempts atomic.Int32
	cluster := &Cluster{
		maxRetries: 5,
		opts: []Option{WithProtocol(RESP2), WithDialFunc(func(context.Context, string, string) (net.Conn, error) {
			attempts.Add(1)
			return &_TestConn{Reader: strings.NewReader(""), Writer: io.Discard}, nil
		})},
	}
	defer cluster.Close()
	setTestClusterSlot(cluster, Slot("k"), "127.0.0.1:7000")

	err := Cmd.Get("k").Exec(cluster).Err()
	check.Require.ErrorIs(t, err, io.EOF)
	check.Require.Equal(t, int32(6), attempts.Load())
}

func TestClusterCloseCancelsBackgroundRefresh(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	cluster := &Cluster{
		startupNodes: []string{"127.0.0.1:7000"},
		opts: []Option{WithProtocol(RESP2), WithDialFunc(func(ctx context.Context, _, _ string) (net.Conn, error) {
			close(started)
			<-ctx.Done()
			close(canceled)
			return nil, ctx.Err()
		})},
	}

	cluster.requestRefresh(nil)
	<-started
	check.Require.NoError(t, cluster.Close())
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("background refresh was not canceled by Cluster.Close")
	}
}

func TestIterScanWithClusterReadOnly(t *testing.T) {
	s1 := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return []any{"0", []any{"k1"}}
	})
	defer s1.Close()
	s2 := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return []any{"0", []any{"k2"}}
	})
	defer s2.Close()

	cluster := &Cluster{opts: []Option{WithProtocol(RESP2)}}
	defer cluster.Close()
	cluster.state.Store(&_ClusterState{
		masters: map[string]bool{s1.Addr: true, s2.Addr: true},
	})

	var keys []string
	for k, err := range Iter.ScanWithCtx(t.Context(), cluster.ReadOnly(), "*", 10) {
		check.Require.NoError(t, err)
		keys = append(keys, k)
	}
	check.Require.Equal(t, 2, len(keys))
}
