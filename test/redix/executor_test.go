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
	pool := newDialPool("tcp", server.Addr, DialProtocol(RESP2))
	pool.MaxActive, pool.Wait = 2, true
	cluster := &Cluster{pools: map[string]*Pool{server.Addr: pool}}
	cluster.mapping[Slot("key")] = []string{server.Addr}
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
	check.Require.True(t, stats.ActiveCount > 0 && stats.ActiveCount <= pool.MaxActive)
	check.Require.Equal(t, stats.ActiveCount, stats.IdleCount)
}

// executorBenchConn returns a fixed RESP null to isolate client-side overhead.
type executorBenchConn struct{ contextDeadTestConn }

func (executorBenchConn) doCommand(context.Context, command) (Value, error) { return _NullData, nil }

func (executorBenchConn) Do(string, ...any) (Value, error) { return _NullData, nil }

func TestPoolExecAllocs(t *testing.T) {
	pool := newDialPool("tcp", "")
	pool.dialCtxFn = func(context.Context) (connWithCtx, error) { return executorBenchConn{}, nil }
	defer pool.Close()

	// AllocsPerRun warms the pool before measuring repeated execution.
	cmd := Cmd.Get("key")
	allocs := testing.AllocsPerRun(1000, func() {
		res := cmd.Exec(pool)
		if err := res.base.Err(); err != nil {
			t.Fatal(err)
		}
	})
	check.Require.Zero(t, allocs)
}

func TestDefaultPoolReuse(t *testing.T) {
	pool := newDialPool("tcp", "")
	defer pool.Close()
	dials := 0
	pool.dialCtxFn = func(context.Context) (connWithCtx, error) {
		dials++
		return executorBenchConn{}, nil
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
		MaxIdle: 2,
		dialCtxFn: func(context.Context) (connWithCtx, error) {
			return executorBenchConn{}, nil
		},
	}
	cluster := &Cluster{StartupNodes: []string{"node"}, pools: map[string]*Pool{"node": pool}}
	cluster.mapping[Slot("key")] = []string{"node"}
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
