//go:build redix_whitebox

package redix

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
	"github.com/lee-ext/redix/test/fixture"
)

func TestConcurrentExecutors(t *testing.T) {
	server := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return args[0]
	})
	defer server.Close()
	pool := newDialPool(server.Addr, WithProtocol(RESP2))
	pool.maxActive, pool.wait = 2, true
	cluster := &Cluster{pools: map[string]*Pool{server.Addr: pool}}
	setTestClusterSlot(cluster, Slot("key"), server.Addr)
	defer cluster.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, ex := range []Executor{pool, cluster} {
		for range 8 {
			wg.Go(func() {
				for range 20 {
					result := Cmd.Get("key").ExecWithCtx(ctx, ex)
					got, present, err := result.Get[string]()
					if err != nil || !present || got != "key" {
						t.Errorf("GET returned %q, %v, %v", got, present, err)
						return
					}
				}
			})
		}
	}
	wg.Wait()
	stats := pool.Stats()
	check.Require.True(t, stats.ActiveCount > 0 && stats.ActiveCount <= pool.maxActive)
	check.Require.Equal(t, stats.ActiveCount, stats.IdleCount)
}

// _ExecutorBenchConn returns a fixed RESP null to isolate client-side overhead.
type _ExecutorBenchConn struct{ _ConnWithCtx }

func (_ExecutorBenchConn) doCommand(context.Context, _Command) (Value, error) { return _NullValue, nil }
func (_ExecutorBenchConn) Do(string, ...any) (Value, error)                   { return _NullValue, nil }
func (_ExecutorBenchConn) Err() error                                         { return nil }
func (_ExecutorBenchConn) Close() error                                       { return nil }

func TestPoolExecAllocs(t *testing.T) {
	pool := newDialPool("")
	pool.dialFunc = func(context.Context) (_ConnWithCtx, error) { return _ExecutorBenchConn{}, nil }
	defer pool.Close()

	// AllocsPerRun warms the pool before measuring repeated execution.
	cmd := Cmd.Get("key")
	allocs := testing.AllocsPerRun(1000, func() {
		res := cmd.Exec(pool)
		if err := res.Err(); err != nil {
			t.Fatal(err)
		}
	})
	check.Require.Zero(t, allocs)
}

func TestDefaultPoolReuse(t *testing.T) {
	pool := newDialPool("")
	defer pool.Close()
	dials := 0
	pool.dialFunc = func(context.Context) (_ConnWithCtx, error) {
		dials++
		return _ExecutorBenchConn{}, nil
	}

	conns := make([]Conn, min(4*runtime.GOMAXPROCS(0), 32))
	for range 2 {
		for i := range conns {
			conn, err := pool.GetConn()
			check.Require.NoError(t, err)
			conns[i] = conn
		}
		for _, conn := range conns {
			conn.Close()
		}
		check.Require.Equal(t, len(conns), dials)
	}
}

func BenchmarkExecutor(b *testing.B) {
	pool := &Pool{
		maxIdle: 2,
		dialFunc: func(context.Context) (_ConnWithCtx, error) {
			return _ExecutorBenchConn{}, nil
		},
	}
	cluster := &Cluster{startupNodes: []string{"node"}, pools: map[string]*Pool{"node": pool}}
	setTestClusterSlot(cluster, Slot("key"), "node")
	defer cluster.Close()

	run := func(name string, ex Executor, cmd CmdRaw) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res := cmd.Exec(ex)
				if err := res.Err(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	get := Cmd.Raw("GET", "key")
	conn, err := pool.GetConn()
	if err != nil {
		b.Fatal(err)
	}
	run("Conn", conn, get)
	conn.Close()
	run("Pool", pool, get)
	run("Cluster", cluster, get)
	run("ClusterPing", cluster, Cmd.Raw("PING"))
}
