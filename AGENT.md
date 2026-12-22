# redix AI Guide

`github.com/lee-ext/redix` is a zero-dependency Go 1.27+ Redis & Valkey client (RESP3 by default). See [README.md](README.md) for narrative examples.

Every command follows one uniform, immutable, composable formula:

```go
val, present, err := redix.Cmd.Get("user:42:name").ExecWithCtx(ctx, pool).Get[string]()
```

- **No `redis.Nil`**: missing/null replies return `(zero, false, nil)`. Check `err` first, then `present`.
- **Immutable builders**: every option method returns a copy; reuse builders safely across goroutines.
- **One canonical API per task**: no `*Flat` decoders, no `Cmd*.Send(conn)`, no `Cmd.XRead*`.

---

## 1. Connect (`Pool` & `Cluster`)

`*redix.Pool`, `*redix.Cluster`, `cluster.ReadOnly()`, and borrowed `redix.Conn` all implement `redix.Executor`. `*Pool` and `*Cluster` are safe for concurrent use and borrow/return a connection per execution.

```go
pool, err := redix.DialPool("127.0.0.1:6379",
	redix.WithAuth("default", "secret"),
	redix.WithMaxActive(64),
	redix.WithWait(true), // default true (pass false to fail fast with ErrPoolExhausted)
	redix.WithConnectTimeout(2*time.Second),
	redix.WithReadTimeout(time.Second),
	redix.WithWriteTimeout(time.Second),
	redix.WithMaxRetries(1),              // default 1 (0 disables retries)
	redix.WithLogger(logger),             // defaults to slog.Default()
	redix.WithErrHandler(func(err error) { /* cleanup/background errors */ }),
)
defer pool.Close()

cluster, err := redix.DialCluster([]string{"127.0.0.1:7000", "127.0.0.1:7001"},
	redix.WithPoolWaitTime(time.Second),
)
defer cluster.Close()
// Replica round-robin reads:
// val, ok, err := redix.Cmd.Get("k").ExecWithCtx(ctx, cluster.ReadOnly()).Get[string]()
```

Key options: `WithProtocol(RESP2|RESP3)`, `WithNetwork`, `WithDatabase(n)`, `WithClientName(s)`, `WithTLSConfig(cfg)`, `WithTLSHandshakeTimeout(d)`, `WithMaxIdle(n)`, `WithIdleTimeout(d)`, `WithMaxConnLifetime(d)`, `WithPoolWaitTime(d)`, `WithMaxRetries(n)`, `WithBufferSize(r, w)`, `WithTestOnBorrow(fn)`, `WithRefreshInterval(d)`, `WithCreatePool(fn)`, `WithLayoutRefresh(fn)`, `WithDialFunc(fn)`, `WithHook(hooks...)`.

Borrow a dedicated `Conn` for `WATCH`, manual `MULTI`, `Pipe.Batch(...).Send`, `PubSub`, `Stream`, or session-state commands:

```go
conn, err := pool.GetConnWithCtx(ctx)
if err != nil { return err }
defer conn.CloseQuiet() // or check conn.Close() (io.Closer)
```

---

## 2. Result Decoders

All read-only decoders use value receivers, can be chained directly after `Exec`/`ExecWithCtx`, and can be called repeatedly (including after conversion errors). Assign to a variable only when calling `Take[T]()` or decoding multiple times.

| Decoder | Return | Use for |
| :--- | :--- | :--- |
| `.Err()` | `error` | Writes or checks where reply value is ignored |
| `.Get[T]()` | `(T, bool, error)` | Single value (`int*`, `uint*`, `float64`, `bool`, `string`, `[]byte`, `GeoPos`, `Value`) |
| `.MGet[T]()` | `([]T, []bool, error)` | Arrays (`MGET`, `LRANGE`, `SMEMBERS`, etc.) |
| `.GetMap[K, V]()` | `(map[K]V, error)` | Maps & flat alternating pairs (`HGETALL`, `ZRANGE ... WITHSCORES`, RESP2/RESP3) |
| `.GetT2..T8[...]` | `(T2[...], [2]bool, error)` | Single tuple (`SCAN` cursor+items, `TS.GET`, etc.) |
| `.MGetT2..T8[...]` | `([]T2[...], [][2]bool, error)` | Nested rows or ordered key-value pairs (`ZRANGE WITHSCORES`, Lua rows) |
| `.GetJSON[T](options...)` | `(T, bool, error)` | JSON bulk string via `encoding/json/v2` |
| `.MGetJSON[T](options...)` | `([]T, []bool, error)` | Array of JSON bulk strings |
| `.GetStruct[T]()` | `(T, bool, error)` | **Experimental, RESP3-only**: decode RESP3 map/array (`HGETALL`, Lua `{map=...}`) into struct/slice via `json` tags (auto-parses string numbers & bools) |
| `res.Take[string\|[]byte]()` | `(T, bool, error)` | Zero-copy ownership transfer (pointer receiver; consumes result even on error; later reads return `ErrResultRead`) |
| `.WriteToWithCtx(ctx, ex, w)` | `(int64, bool, error)` | Stream large bulk string to `io.Writer` (`Get`, `GetRange`, `GetEx`, `GetDel`, `HGet`, `JSONGet`, `Cmd.Raw`) |

Write JSON anywhere with `redix.JSON(v, options...)`:

```go
err := redix.Cmd.Set("user:42", redix.JSON(user)).EX(60).ExecWithCtx(ctx, pool).Err()
got, ok, err := redix.Cmd.Get("user:42").ExecWithCtx(ctx, pool).GetJSON[User]()
```

---

## 3. Command Builders (`redix.Cmd`)

Every builder exposes `Exec(ex)` and `ExecWithCtx(ctx, ex)`.

- **Strings & Expiry** (last expiry option wins: `.EX(s)`, `.PX(ms)`, `.EXAT(ts)`, `.PXAT(ms)`, `.KeepTTL()` / `.Persist()`):
  - `Cmd.Set(k, v).NX().PX(5000)` / `.XX()` / `.Get()`
  - `Cmd.Get(k)`, `Cmd.GetDel(k)`, `Cmd.GetEx(k).EX(60)` / `.Persist()`
  - `Cmd.MGet(keys...)`, `Cmd.MSet(k1, v1, ...)`, `Cmd.MSetNX(...)`, `Cmd.MSetEx(k1, v1, ...).NX().EX(60)`
  - `Cmd.Incr(k)`, `Cmd.IncrBy(k, n)`, `Cmd.IncrByFloat(k, f)`, `Cmd.Decr(k)`, `Cmd.DecrBy(k, n)`
- **Hashes**:
  - `Cmd.HSet(k, f1, v1, ...)`, `Cmd.HGet(k, f)`, `Cmd.HMGet(k, f1, f2)`, `Cmd.HGetAll(k)`
  - `Cmd.HGetEx(k, fields...).EX(60)` / `.Persist()`, `Cmd.HSetEx(k, f1, v1, ...).FNX().EX(60)`
  - `Cmd.HExpire(k, sec, fields...).NX()`, `Cmd.HTTL(k, fields...)`, `Cmd.HScan(k, cur).Match("a*").Count(100).NoValues()`
- **Lists / Sets / ZSets**:
  - `Cmd.LPush`, `Cmd.RPush`, `Cmd.LPop`, `Cmd.RPop`, `Cmd.LRange`, `Cmd.LPos(k, elem).Rank(1).Count(5)`, `Cmd.LMPop("LEFT", k1, k2).Count(3)`, `Cmd.BLPop`, `Cmd.BRPop`, `Cmd.BLMove`
  - `Cmd.SAdd`, `Cmd.SRem`, `Cmd.SMembers`, `Cmd.SIsMember`, `Cmd.SScan(k, cur).Match("a*").Count(100)`
  - `Cmd.ZAdd(k, score, member).NX().CH()`, `Cmd.ZRange(k, 0, -1).ByScore().Rev().Limit(0, 10).WithScores()`, `Cmd.ZScan(k, cur).Match("a*").Count(100)`
- **Geo / Bitmap / Bloom / JSON**:
  - `Cmd.GeoAdd(k, lon, lat, member).NX()`, `Cmd.GeoSearch(k).FromMember("a").ByRadius(20, "km").Asc().Count(5).WithDist().WithCoord()`
  - `Cmd.GeoSearchStore(dst, src).FromMember("a").ByRadius(20, "km").StoreDist()`
  - `Cmd.BitCount(k).Range(0, 7).Bit()`, `Cmd.BitPos(k, 1).Range(0, 7).Bit()`, `Cmd.BitField(k).Set("u8", 0, 1).Get("u8", 0)`
  - `Cmd.BFReserve(k, 0.01, 1000).Expansion(2).NonScaling()`, `Cmd.BFInsert(k, "a", "b").Capacity(1000).Error(0.01)`, `Cmd.BFAdd`, `Cmd.BFExists`, `Cmd.BFMAdd`, `Cmd.BFMExists`, `Cmd.BFInfo`, `Cmd.BFCard`
  - `Cmd.JSONSet(k, "$", v).NX()`, `Cmd.JSONGet(k, "$")`, `Cmd.JSONMGet("$", k1, k2)`, `Cmd.JSONDel`, `Cmd.JSONMerge`, `Cmd.JSONNumIncrBy`, `Cmd.JSONArr*`, `Cmd.JSONStrAppend`, `Cmd.JSONToggle`, `Cmd.JSONObjLen`
- **Streams** (non-consumer commands, with structured decoders `Msgs`, `Summary`, `Entries`, `AutoClaim`, `AutoClaimIDs`, `StreamInfo`, `Groups`, `Consumers`):
  - `Cmd.XAdd(k, "*", f1, v1).MaxLenApprox(1000).Limit(100)`
  - `Cmd.XRange(k, "-", "+").Count(10).Exec(pool).Msgs()` / `Cmd.XRevRange`
  - `Cmd.XTrim(k).MaxLenApprox(1000).Limit(100)`, `Cmd.XAck(k, g, ids...)`, `Cmd.XDel(k, ids...)`
  - `Cmd.XPending(k, g).Exec(pool).Summary()` / `Cmd.XPending(k, g).Range("-", "+", 10).Idle(5000).Consumer("c1").Exec(pool).Entries()`
  - `Cmd.XClaim(k, g, c, minIdleMs, ids...).Idle(0).Force().JustID()`, `Cmd.XAutoClaim(k, g, c, minIdleMs, "0-0").Count(10).JustID()`
  - `Cmd.XGroupCreate(k, g, "0").MKStream()`, `Cmd.XGroupSetID`, `Cmd.XGroupDestroy`, `Cmd.XGroupCreateConsumer`, `Cmd.XGroupDelConsumer`
  - `Cmd.XInfoStream(k).Full().Count(10).Exec(pool).StreamInfo()`, `Cmd.XInfoGroups(k).Exec(pool).Groups()`, `Cmd.XInfoConsumers(k, g).Exec(pool).Consumers()`
- **Raw / Experimental**: `Cmd.Raw("COMMAND", args...)`, `Cmd.FT*` (Search), `Cmd.TS*` (Time Series).

---

## 4. Pipelines & Transactions

```go
// Pipeline (returns []BaseRes in order; auto-groups cross-slot commands on *Cluster)
results, err := redix.Pipe.Batch(
	redix.Cmd.Get("k1"),
	redix.Cmd.Incr("cnt"),
).ExecWithCtx(ctx, pool)
v1, ok, err := results[0].Get[string]()

// Transaction (atomic MULTI/EXEC, returns BaseRes of EXEC array)
tx := redix.Tx.Batch(
	redix.Cmd.Incr("cnt"),
	redix.Cmd.Expire("cnt", 60),
)
vals, _, err := tx.ExecWithCtx(ctx, pool).MGet[int64]()

// Optimistic lock with WATCH on a borrowed Conn
_ = redix.Tx.Watch("cnt").ExecWithCtx(ctx, conn).Err()
_, committed, err := tx.ExecWithCtx(ctx, conn).Get[redix.Value]()
```

---

## 5. Iterators, Streams & Pub/Sub

```go
// Range-over-func SCAN (automatically scans every master on *Cluster)
for key, err := range redix.Iter.ScanWithCtx(ctx, pool, "user:*", 100) {
	if err != nil { return err }
	fmt.Println(key)
}
// Also: Iter.HScan[V], Iter.SScan[T], Iter.ZScan[T]

// Stream consumer (requires dedicated Conn; also supports reader.ReceiveWithCtx(ctx))
reader := redix.Stream.ReadGroup(conn, "workers", "c1", 10, time.Second,
	redix.StreamCursor{Key: "orders", ID: ">"},
)
for batches, err := range reader.Batches(ctx) {
	if err != nil { return err }
	for _, b := range batches {
		for _, msg := range b.Msgs {
			uid, ok, err := msg.GetField[int64]("user_id") // or GetFieldJSON[T]
			_ = uid; _ = ok; _ = err
		}
		_ = reader.Ack(b).ExecWithCtx(ctx, conn).Err()
	}
}

// Pub/Sub (requires dedicated Conn; also supports sub.ReceiveWithCtx(ctx))
sub, err := redix.PubSub.SubscribeWithCtx(ctx, conn, "orders")
for event, err := range sub.Events(ctx) {
	if err != nil { return err }
	if msg, ok := event.(redix.PubSubMsg); ok {
		payload, err := msg.Get[string]() // or msg.GetJSON[T]() / (&msg).Take[string]()
		_ = payload; _ = err
	}
}
// Publish on a separate connection: redix.PubSub.Publish("orders", payload).Exec(pool)
```

---

## 6. Lua Scripts & Redis Functions

```go
script := redix.Script.Lua(`return {map = {name = "Lee", score = "99.5", vip = "1"}}`)
// Prefer EvalSHA(...).Fallback() for auto-retry with EVAL on NOSCRIPT:
user, ok, err := script.EvalSHA("user:1").Args("arg1").Fallback().ExecWithCtx(ctx, pool).GetStruct[User]()

// Redis Functions (Redis 7.0+)
fn := redix.Script.RegisterFunc("my_fn", `function(keys, args) return keys[1] end`)
val, _, err := fn.Call("k1").Args("a1").Fallback().ExecWithCtx(ctx, pool).Get[string]()
```

---

## 7. Sentinel Errors & Key Rules

- **Match errors with `errors.Is`**: `ErrClosed` (closed `Pool`, `Cluster`, or `Conn`), `ErrPoolExhausted`, `ErrNoConn`, `ErrNeedsConn`, `ErrNoNodeForSlot`, `ErrNoClusterConn`, `ErrResultRead`. Server errors have type `redix.Error`.
- **Arguments**: strictly validated and pre-encoded before writing; pass Go scalars (`string`, `[]byte`, `int*`, `uint*`, `float32`, `float64`, `bool`, `nil`) or `redix.JSON(v)` / `Argument`. Unsupported types (structs, pointers) return an error without closing the connection.
- **Cluster rules**:
  - Single multi-key commands and `Tx.Batch` require keys in the same hash slot (use `{tag}`). `Pipe.Batch(...).Exec(cluster)` automatically groups cross-slot commands by node in parallel.
  - On a borrowed cluster `Conn`, call `conn.Bind(keys...)` before a pipeline or manual transaction when keys determine the node.
  - Use `cluster.ReadOnly()` as an `Executor` for replica round-robin reads.
  - Keyless commands (`DBSIZE`, `FLUSHALL`, `SCRIPT LOAD`) on `*Cluster` run on one arbitrary node; `Iter.Scan` scans all masters automatically.
  - Redis Sentinel mode is not planned.
- **Blocking commands & Pub/Sub**: blocking commands (`BLPop`, `BRPop`, `BLMove`, `XREAD BLOCK`, etc.) automatically extend the client read timeout; for Pub/Sub pools, still use `WithReadTimeout(0)`.
- **Hooks**: `WithHook(h)` wraps execution; `HookInfo.Args` contains complete wire-order arguments for single commands (`nil` for `"PIPELINE"` / `"TX"`).

---

## 8. Repository Guide (for contributors)

| Area | Start here |
| --- | --- |
| Commands | `cmd_*.go` for builders by family, `cmd.go` for shared builders, execution, argument pre-encoding, typed results, and session/routing metadata |
| Connections | `dial.go` for options and dialing, `conn.go` for wire I/O, `conn_unix.go` / `conn_other.go` for idle liveness checks, `pool.go` for pooling |
| Cluster | `cluster.go` for node pools, lock-free topology state, and slot hashing; `cluster_topology.go` for discovery; `cluster_conn.go` for routing and binding; `cluster_retry.go` for retries |
| RESP and replies | `resp.go` for RESP2/RESP3 parsing and frame storage, `value.go` for reply views, `result.go` and `tuple.go` for typed conversion |
| Stateful APIs | `pipe.go`, `transaction.go`, `script.go`, `script_func.go`, `pubsub.go`, `stream.go`, `iter.go` |

### Implementation checks

- For builder changes, check argument order in direct execution and pipelines, the typed decoder, and cluster key positions where relevant. Builders copy argument slices shallowly; keep mutable arguments stable during execution.
- Keep string lists typed through encoding. Use `newKeyCmd` for a single key and `newKeyStrCmd` for a key plus string arguments. Check `TestPoolExecAllocs`, `TestHotCommandsNoRequestAllocs`, `BenchmarkHotCommands`, and `BenchmarkPipeBuild` for allocation regressions.
- For decoder changes, check RESP2 and RESP3 reply shapes and preserve the distinction between null replies and empty collections.
- `Value` shares read-only reply bytes. A standalone bulk value may contain only the payload. Use `Value.appendTo` to reconstruct its RESP frame. Keep pooled storage separate from returned views.
- Debug events and cleanup/background errors use per-client `WithLogger` / `WithErrHandler` (defaulting to `slog.Default()`). Check `_ClientLog.debugLogger(ctx)` before building fields, omit command data and credentials, and never report errors already returned to the caller.

### Verification

- Command builder tests use a mock server in `test/cmd_build_test.go`. Run `go test ./test -run '^TestCommandBuilder'`.
- White-box tests live in `test/redix/`. Run `go test ./test -run '^TestWhitebox$'` to compile them alongside the production package through a Go overlay.
- Run `go test -race ./...` with `redis-server` on `PATH` to match CI. See the [README test section](README.md#tests) for authenticated integration tests.
