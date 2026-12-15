package redix

import (
	"context"
	"iter"
)

// IterAPI builds iter.Seq2 iterators over Redis SCAN-family commands.
type IterAPI struct{}

// Iter provides iter.Seq2 iterators for SCAN, HSCAN, SSCAN, and ZSCAN.
var Iter IterAPI

func scanOptions(match string, count int64) []any {
	var opts []any
	if match != "" {
		opts = append(opts, "MATCH", match)
	}
	if count > 0 {
		opts = append(opts, "COUNT", count)
	}
	return opts
}

// Scan iterates over keys matching match (empty omits MATCH) with an optional
// page size hint (<= 0 omits COUNT). Breaking early stops scanning immediately.
func (api IterAPI) Scan(ex Executor, match string, count int64) iter.Seq2[string, error] {
	return api.ScanWithCtx(baseCtx(), ex, match, count)
}

// ScanWithCtx is like Scan with cancellation and deadline support.
func (IterAPI) ScanWithCtx(ctx context.Context, ex Executor, match string, count int64) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := scanOptions(match, count)
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				yield("", err)
				return
			}
			page, _, err := Cmd.Scan(cursor, opts...).ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
			if err != nil {
				yield("", err)
				return
			}
			keys, _, err := page.V1.MGet[string]()
			if err != nil {
				yield("", err)
				return
			}
			for _, key := range keys {
				if !yield(key, nil) {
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

// HScan iterates over field-value pairs in a hash, decoding each value as V.
// An empty match omits MATCH and count <= 0 omits COUNT.
func (api IterAPI) HScan[V RedisType](ex Executor, key, match string, count int64) iter.Seq2[T2[string, V], error] {
	return api.HScanWithCtx[V](baseCtx(), ex, key, match, count)
}

// HScanWithCtx is like HScan with cancellation and deadline support.
func (IterAPI) HScanWithCtx[V RedisType](ctx context.Context, ex Executor, key, match string, count int64) iter.Seq2[T2[string, V], error] {
	return func(yield func(T2[string, V], error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := scanOptions(match, count)
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				yield(T2[string, V]{}, err)
				return
			}
			page, _, err := Cmd.HScan(key, cursor, opts...).ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
			if err != nil {
				yield(T2[string, V]{}, err)
				return
			}
			pairs, _, err := page.V1.MGetT2Flat[string, V]()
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
func (api IterAPI) SScan[T RedisType](ex Executor, key, match string, count int64) iter.Seq2[T, error] {
	return api.SScanWithCtx[T](baseCtx(), ex, key, match, count)
}

// SScanWithCtx is like SScan with cancellation and deadline support.
func (IterAPI) SScanWithCtx[T RedisType](ctx context.Context, ex Executor, key, match string, count int64) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := scanOptions(match, count)
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				yield(*new(T), err)
				return
			}
			page, _, err := Cmd.SScan(key, cursor, opts...).ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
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
func (api IterAPI) ZScan[T RedisType](ex Executor, key, match string, count int64) iter.Seq2[T2[T, float64], error] {
	return api.ZScanWithCtx[T](baseCtx(), ex, key, match, count)
}

// ZScanWithCtx is like ZScan with cancellation and deadline support.
func (IterAPI) ZScanWithCtx[T RedisType](ctx context.Context, ex Executor, key, match string, count int64) iter.Seq2[T2[T, float64], error] {
	return func(yield func(T2[T, float64], error) bool) {
		if ctx == nil {
			ctx = baseCtx()
		}
		opts := scanOptions(match, count)
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				yield(T2[T, float64]{}, err)
				return
			}
			page, _, err := Cmd.ZScan(key, cursor, opts...).ExecWithCtx(ctx, ex).GetT2[uint64, Value]()
			if err != nil {
				yield(T2[T, float64]{}, err)
				return
			}
			entries, _, err := page.V1.MGetT2Flat[T, float64]()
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
