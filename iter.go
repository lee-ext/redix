package redix

import (
	"context"
	"iter"
	"slices"
)

// IterAPI builds iter.Seq2 iterators over Redis SCAN-family commands.
type IterAPI struct{}

// Iter provides iter.Seq2 iterators for SCAN, HSCAN, SSCAN, and ZSCAN.
var Iter IterAPI

func makeScanOpts(match string, count int) _ScanOpts {
	var o _ScanOpts
	if match != "" {
		o.match, o.hasMatch = match, true
	}
	if count > 0 {
		o.count, o.hasCount = int64(count), true
	}
	return o
}

// Scan iterates over keys matching match (empty omits MATCH) with an optional
// page size hint (<= 0 omits COUNT). Breaking early stops scanning immediately.
// When ex is a *Cluster, Scan iterates each known master node independently
// using a per-node cursor so keys across all shards are visited.
func (api IterAPI) Scan(ex Executor, match string, count int) iter.Seq2[string, error] {
	return api.ScanWithCtx(baseCtx(), ex, match, count)
}

// ScanWithCtx is like Scan with cancellation and deadline support.
func (IterAPI) ScanWithCtx(ctx context.Context, ex Executor, match string, count int) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := makeScanOpts(match, count)
		if cluster, _, ok := unwrapClusterExec(ex); ok {
			scanCluster(ctx, cluster, opts, yield)
			return
		}
		scanNode(ctx, ex, opts, yield)
	}
}

func scanCluster(ctx context.Context, cluster *Cluster, opts _ScanOpts, yield func(string, error) bool) {
	if cluster == nil {
		yield("", ErrNoConn)
		return
	}
	if err := ctx.Err(); err != nil {
		yield("", err)
		return
	}
	cluster.mu.RLock()
	err := cluster.err
	cluster.mu.RUnlock()
	if err != nil {
		yield("", err)
		return
	}
	addrs := cluster.getNodeAddrs(false)
	if len(addrs) == 0 {
		yield("", ErrNoClusterConn)
		return
	}
	slices.Sort(addrs)
	for _, addr := range addrs {
		if err := ctx.Err(); err != nil {
			yield("", err)
			return
		}
		if !scanClusterAddr(ctx, cluster, addr, opts, yield) {
			return
		}
	}
}

func scanClusterAddr(ctx context.Context, cluster *Cluster, addr string, opts _ScanOpts, yield func(string, error) bool) bool {
	conn, err := cluster.getNodeConn(ctx, addr, false)
	if err != nil {
		yield("", err)
		return false
	}
	defer conn.CloseQuiet()
	return scanNode(ctx, conn, opts, yield)
}

func scanNode(ctx context.Context, ex Executor, opts _ScanOpts, yield func(string, error) bool) bool {
	var cursor uint64
	for {
		if err := ctx.Err(); err != nil {
			yield("", err)
			return false
		}
		cmd := CmdScan{cursor: cursor, opts: opts}
		page, _, err := cmd.ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
		if err != nil {
			yield("", err)
			return false
		}
		keys, _, err := page.V1.MGet[string]()
		if err != nil {
			yield("", err)
			return false
		}
		for _, key := range keys {
			if !yield(key, nil) {
				return false
			}
		}
		cursor = page.V0
		if cursor == 0 {
			return true
		}
	}
}

// HScan iterates over field-value pairs in a hash, decoding each value as V.
// An empty match omits MATCH and count <= 0 omits COUNT.
func (api IterAPI) HScan[V RedisType](ex Executor, key, match string, count int) iter.Seq2[T2[string, V], error] {
	return api.HScanWithCtx[V](baseCtx(), ex, key, match, count)
}

// HScanWithCtx is like HScan with cancellation and deadline support.
func (IterAPI) HScanWithCtx[V RedisType](ctx context.Context, ex Executor, key, match string, count int) iter.Seq2[T2[string, V], error] {
	return func(yield func(T2[string, V], error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := makeScanOpts(match, count)
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				yield(T2[string, V]{}, err)
				return
			}
			cmd := CmdHScan{key: key, cursor: cursor, opts: opts}
			page, _, err := cmd.ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
			if err != nil {
				yield(T2[string, V]{}, err)
				return
			}
			pairs, _, err := page.V1.MGetT2[string, V]()
			if err != nil {
				yield(T2[string, V]{}, err)
				return
			}
			for _, pair := range pairs {
				if !yield(pair, nil) {
					return
				}
			}
			cursor = page.V0
			if cursor == 0 {
				return
			}
		}
	}
}

// SScan iterates over members in a set, decoding each member as T.
// An empty match omits MATCH and count <= 0 omits COUNT.
func (api IterAPI) SScan[T RedisType](ex Executor, key, match string, count int) iter.Seq2[T, error] {
	return api.SScanWithCtx[T](baseCtx(), ex, key, match, count)
}

// SScanWithCtx is like SScan with cancellation and deadline support.
func (IterAPI) SScanWithCtx[T RedisType](ctx context.Context, ex Executor, key, match string, count int) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := makeScanOpts(match, count)
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				yield(*new(T), err)
				return
			}
			cmd := CmdSScan{key: key, cursor: cursor, opts: opts}
			page, _, err := cmd.ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
			if err != nil {
				yield(*new(T), err)
				return
			}
			members, _, err := page.V1.MGet[T]()
			if err != nil {
				yield(*new(T), err)
				return
			}
			for _, member := range members {
				if !yield(member, nil) {
					return
				}
			}
			cursor = page.V0
			if cursor == 0 {
				return
			}
		}
	}
}

// ZScan iterates over member-score pairs in a sorted set, decoding each member as T.
// An empty match omits MATCH and count <= 0 omits COUNT.
func (api IterAPI) ZScan[T RedisType](ex Executor, key, match string, count int) iter.Seq2[T2[T, float64], error] {
	return api.ZScanWithCtx[T](baseCtx(), ex, key, match, count)
}

// ZScanWithCtx is like ZScan with cancellation and deadline support.
func (IterAPI) ZScanWithCtx[T RedisType](ctx context.Context, ex Executor, key, match string, count int) iter.Seq2[T2[T, float64], error] {
	return func(yield func(T2[T, float64], error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := makeScanOpts(match, count)
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				yield(T2[T, float64]{}, err)
				return
			}
			cmd := CmdZScan{key: key, cursor: cursor, opts: opts}
			page, _, err := cmd.ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
			if err != nil {
				yield(T2[T, float64]{}, err)
				return
			}
			entries, _, err := page.V1.MGetT2[T, float64]()
			if err != nil {
				yield(T2[T, float64]{}, err)
				return
			}
			for _, entry := range entries {
				if !yield(entry, nil) {
					return
				}
			}
			cursor = page.V0
			if cursor == 0 {
				return
			}
		}
	}
}
