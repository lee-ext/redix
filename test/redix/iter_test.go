//go:build redix_whitebox

package redix

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
)

func TestIterScanFamily(t *testing.T) {
	t.Run("Scan multi-page and early break", func(t *testing.T) {
		wire := "*2\r\n$1\r\n5\r\n*2\r\n$2\r\nk1\r\n$2\r\nk2\r\n" +
			"*2\r\n$1\r\n0\r\n*1\r\n$2\r\nk3\r\n"
		var written bytes.Buffer
		raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(wire, &written))
		check.Require.NoError(t, err)
		conn := pooledTestConn(raw)
		defer conn.Close()

		var keys []string
		for k, err := range Iter.ScanWithCtx(t.Context(), conn, "k*", 10) {
			check.Require.NoError(t, err)
			keys = append(keys, k)
		}
		check.Require.Equal(t, []string{"k1", "k2", "k3"}, keys)
		check.Require.Contains(t, written.String(), "MATCH")
		check.Require.Contains(t, written.String(), "COUNT")

		// Early break stops after first page.
		raw2, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(wire, io.Discard))
		check.Require.NoError(t, err)
		conn2 := pooledTestConn(raw2)
		defer conn2.Close()

		var first string
		for k, err := range Iter.Scan(conn2, "", 0) {
			check.Require.NoError(t, err)
			first = k
			break
		}
		check.Require.Equal(t, "k1", first)
	})

	t.Run("HScan typed values", func(t *testing.T) {
		wire := "*2\r\n$1\r\n0\r\n*4\r\n$1\r\na\r\n$2\r\n10\r\n$1\r\nb\r\n$2\r\n20\r\n"
		raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(wire, io.Discard))
		check.Require.NoError(t, err)
		conn := pooledTestConn(raw)
		defer conn.Close()

		got := make(map[string]int)
		for pair, err := range Iter.HScan[int](conn, "counts", "", 0) {
			check.Require.NoError(t, err)
			got[pair.V0] = pair.V1
		}
		check.Require.Equal(t, map[string]int{"a": 10, "b": 20}, got)
	})

	t.Run("SScan typed members", func(t *testing.T) {
		wire := "*2\r\n$1\r\n0\r\n*2\r\n$2\r\n42\r\n$2\r\n99\r\n"
		raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(wire, io.Discard))
		check.Require.NoError(t, err)
		conn := pooledTestConn(raw)
		defer conn.Close()

		var nums []int
		for n, err := range Iter.SScan[int](conn, "ids", "", 0) {
			check.Require.NoError(t, err)
			nums = append(nums, n)
		}
		check.Require.Equal(t, []int{42, 99}, nums)
	})

	t.Run("ZScan member-score pairs", func(t *testing.T) {
		wire := "*2\r\n$1\r\n0\r\n*4\r\n$3\r\nAda\r\n$4\r\n12.5\r\n$5\r\nGrace\r\n$2\r\n20\r\n"
		raw, err := dial("tcp", "", WithProtocol(RESP2), dialTestConn(wire, io.Discard))
		check.Require.NoError(t, err)
		conn := pooledTestConn(raw)
		defer conn.Close()

		var entries []T2[string, float64]
		for entry, err := range Iter.ZScan[string](conn, "rank", "", 0) {
			check.Require.NoError(t, err)
			entries = append(entries, entry)
		}
		check.Require.Equal(t, []T2[string, float64]{
			{V0: "Ada", V1: 12.5},
			{V0: "Grace", V1: 20},
		}, entries)
	})

	t.Run("Canceled context yields error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var gotErr error
		for _, err := range Iter.ScanWithCtx(ctx, nil, "", 0) {
			gotErr = err
		}
		check.Require.ErrorIs(t, gotErr, context.Canceled)
	})
}

func TestClusterNodeFailureAndRefreshInterval(t *testing.T) {
	check.Require.True(t, isNodeFailure(io.EOF))
	check.Require.True(t, isNodeFailure(io.ErrUnexpectedEOF))
	check.Require.True(t, isNodeFailure(ErrNoClusterConn))
	check.Require.True(t, isNodeFailure(&net.OpError{Op: "read", Err: errors.New("connection reset")}))

	check.Require.False(t, isNodeFailure(nil))
	check.Require.False(t, isNodeFailure(Error("WRONGTYPE wrong kind")))
	check.Require.False(t, isNodeFailure(context.Canceled))
	check.Require.False(t, isNodeFailure(context.DeadlineExceeded))
	check.Require.False(t, isNodeFailure(ErrPoolExhausted))
	check.Require.False(t, isNodeFailure(_ErrClusterClosed))

	_, err := DialCluster([]string{"127.0.0.1:7000"}, WithRefreshInterval(-time.Second))
	check.Require.ErrorContains(t, err, "negative refresh interval")
}

func TestClusterShardsAndFallback(t *testing.T) {
	t.Run("RESP2 CLUSTER SHARDS with multi-range, failed replica, and TLS port", func(t *testing.T) {
		reply := testData([]any{
			[]any{
				"slots", []any{int64(0), int64(5460), int64(10923), int64(16383)},
				"nodes", []any{
					[]any{"endpoint", "replica-bad", "port", int64(7003), "role", "replica", "health", "failed"},
					[]any{"endpoint", "replica-ok", "port", int64(7002), "tls-port", int64(17002), "role", "replica", "health", "online"},
					[]any{"ip", "10.0.0.1", "port", int64(7001), "tls-port", int64(17001), "role", "master", "health", "online"},
				},
			},
		})
		mappings, err := parseClusterShards(reply, "127.0.0.1", nil, false)
		check.Require.NoError(t, err)
		check.Require.Equal(t, 2, len(mappings))
		check.Require.Equal(t, 0, mappings[0].start)
		check.Require.Equal(t, 5460, mappings[0].end)
		check.Require.Equal(t, []string{"10.0.0.1:7001", "replica-ok:7002"}, mappings[0].nodes)
		check.Require.Equal(t, 10923, mappings[1].start)
		check.Require.Equal(t, 16383, mappings[1].end)
		check.Require.Equal(t, []string{"10.0.0.1:7001", "replica-ok:7002"}, mappings[1].nodes)

		tlsMappings, err := parseClusterShards(reply, "127.0.0.1", nil, true)
		check.Require.NoError(t, err)
		check.Require.Equal(t, []string{"10.0.0.1:17001", "replica-ok:17002"}, tlsMappings[0].nodes)
	})

	t.Run("RESP3 CLUSTER SHARDS map format", func(t *testing.T) {
		wire := "*1\r\n%2\r\n+slots\r\n*2\r\n:0\r\n:16383\r\n+nodes\r\n*1\r\n%4\r\n+endpoint\r\n+127.0.0.1\r\n+port\r\n:7000\r\n+role\r\n+master\r\n+health\r\n+online\r\n"
		mappings, err := parseClusterShards(Value{raw: []byte(wire)}, "fallback", nil, false)
		check.Require.NoError(t, err)
		check.Require.Equal(t, 1, len(mappings))
		check.Require.Equal(t, []string{"127.0.0.1:7000"}, mappings[0].nodes)
	})

	t.Run("Fallback to CLUSTER SLOTS when SHARDS returns server error", func(t *testing.T) {
		wire := "-ERR unknown subcommand 'SHARDS'\r\n" +
			"*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:7000\r\n"
		var written bytes.Buffer
		cluster := &Cluster{
			startupNodes: []string{"127.0.0.1:7000"},
			opts:         []Option{WithProtocol(RESP2), dialTestConn(wire, &written)},
		}
		defer cluster.Close()

		check.Require.NoError(t, cluster.Refresh())
		check.Require.Equal(t, []string{"127.0.0.1:7000"}, getTestClusterSlot(cluster, 0))
		check.Require.Contains(t, written.String(), "SHARDS")
		check.Require.Contains(t, written.String(), "SLOTS")
	})
}
