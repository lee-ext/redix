# redix

redix is a modern Go 1.27+ Redis and Valkey client with zero third-party dependencies. Built around a uniform, composable API style (`Cmd` / `Pipe` / `Tx` / `PubSub` / `Stream` / `Script` / `Iter` with generic decoders and `encoding/json/v2` codecs), it is designed to be straightforward and predictable for both humans and AI coding agents.

The `redix` package supports standalone and cluster connections with connection pooling, pipelining, transactions, Pub/Sub, Streams, and Lua script / Redis Function helpers.

## Quick start

Use Go 1.27.0 or later. Install redix in your Go module with the following command.

```sh
go get -u github.com/lee-ext/redix
```

```go
package main

import (
	"fmt"
	"log"

	"github.com/lee-ext/redix"
)

func main() {
	pool, err := redix.DialPool("127.0.0.1:6379")
	if err != nil {
		log.Print(err)
		return
	}
	defer pool.Close()

	name, present, err := redix.Cmd.Get("user:42:name").Exec(pool).Get[string]()
	if err != nil {
		log.Print(err)
		return
	}
	if present {
		fmt.Println(name)
	}
}
```

Share a `*Pool` or `*Cluster` across goroutines. Both implement `redix.Executor`. Each `Exec(pool)` or `ExecWithCtx(ctx, cluster)` borrows and returns its own connection. Read-only decoders use value receivers, so you can chain `.Get[T]()`, `.MGet[T]()`, `.GetMap[K, V]()`, `.GetJSON[T]()`, or `.GetStruct[T]()` directly after `Exec` or `ExecWithCtx`.

`DialPool` and default cluster node pools keep up to `min(4 * GOMAXPROCS, 32)` idle connections per pool. Connections open on demand and expire after one minute of inactivity. Pass `redix.WithMaxIdle(n)` and `redix.WithIdleTimeout(d)` to customize retention.

Use `redix.Tx.Batch(...).Exec(pool)` for a transaction with a fixed list of commands. For `WATCH`, manual transactions, pipelines, Pub/Sub, Stream receivers, or commands that change connection state such as `SELECT`, borrow a `redix.Conn`. Both `Pool` and `Cluster` provide `GetConn()` and `GetConnWithCtx(ctx)`. After checking the error, close it with `defer conn.CloseQuiet()` (routes cleanup errors to `WithErrHandler` / logger) or check `conn.Close()` directly (`Conn` implements `io.Closer`). A borrowed connection also implements `Executor` and stays with its caller across commands.

Connections negotiate RESP3 with `HELLO 3` by default (Redis 6.0+ or Valkey). Pass `redix.WithProtocol(redix.RESP2)` to `DialPool` or `DialCluster` to use RESP2. The RESP3 handshake can also send authentication and the client name. [HELLO](https://redis.io/docs/latest/commands/hello/)

## Connection limits, TLS, and options

By default, each pool (including cluster node pools) uses safe defaults:

- `MaxActive`: `min(16 * GOMAXPROCS, 128)` (`WithWait(true)` by default, waiting up to `WithPoolWaitTime` / `ConnectTimeout` when no context deadline is set; pass `WithWait(false)` to fail fast with `ErrPoolExhausted`, or `WithMaxActive(0)` for unlimited)
- `MaxIdle`: `min(4 * GOMAXPROCS, 32)`
- `IdleTimeout`: `1m`
- `ConnectTimeout`: `5s`
- `ReadTimeout` / `WriteTimeout`: `3s` (blocking commands such as `BLPOP`/`BRPOP`/`BLMOVE`/`XREAD BLOCK` automatically extend the read timeout; pass `0` for Pub/Sub pools)
- `MaxRetries`: `1` (retries standalone `Pool` / `Cluster` commands on transient disconnects or stale idle connections; pass `WithMaxRetries(0)` to disable)

Customize pools and clusters with `redix.Option` values passed to `DialPool` / `DialPoolWithCtx` or `DialCluster` / `DialClusterWithCtx`.

```go
options := []redix.Option{
	redix.WithMaxActive(64),
	redix.WithWait(true),
	redix.WithMaxIdle(32),
	redix.WithIdleTimeout(2 * time.Minute),
	redix.WithConnectTimeout(2 * time.Second),
	redix.WithReadTimeout(time.Second),
	redix.WithWriteTimeout(time.Second),
	redix.WithMaxRetries(1),
	redix.WithAuth("default", "secret"),
	redix.WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}), // non-nil config enables TLS automatically
}
pool, err := redix.DialPool("127.0.0.1:6379", options...)
```

The limit counts idle and borrowed connections **per node**. With `WithWait(true)` (the default), a full pool waits for a slot until the caller's context expires or `WithPoolWaitTime` (defaulting to `ConnectTimeout`) elapses, returning `redix.ErrPoolExhausted` on pool-wait timeout. Pass `WithWait(false)` to return `redix.ErrPoolExhausted` immediately. On Unix, idle connections are checked non-blockingly before reuse. For Pub/Sub subscriptions, use a separate pool with `WithReadTimeout(0)`.

Additional pool and cluster options include `WithNetwork`, `WithBufferSize`, `WithPoolWaitTime`, `WithMaxRetries`, `WithRefreshInterval`, `WithMaxConnLifetime`, `WithTestOnBorrow`, `WithCreatePool`, `WithLayoutRefresh`, `WithDialFunc`, `WithDatabase`, `WithClientName`, and `WithTLSHandshakeTimeout`. On a `*Cluster`, call `cluster.ReadOnly()` to obtain a lightweight `Executor` view that round-robins reads across replicas.

## Command builders

Build commands with `redix.Cmd`. Options return a copy of the command. `Exec(ex)` sends it and returns methods for its reply shape. Use `ExecWithCtx(ctx, ex)` to set a deadline or cancellation for execution.

```go
conn, err := pool.GetConnWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer conn.Close()

status, written, err := redix.Cmd.Set("user:42:name", "Ada").NX().PX(10_000).Exec(conn).Get[string]()
names, present, err := redix.Cmd.MGet("user:42:name", "user:43:name").Exec(conn).MGet[string]()
fields, err := redix.Cmd.HGetAll("user:42").Exec(conn).GetMap[string, string]()
```

`written` is false when `SET NX` returns a null reply. `MGet` returns one presence flag per requested key. With `HGetAll`, use `GetMap` for a Go map or `MGetT2` for key-value pairs in reply order. Both methods support RESP2 and RESP3. Use `redix.Cmd.Raw(...).Exec(conn)` for a raw command with the full `BaseRes` API.

Execute `redix.Cmd.ZRange(key, 0, -1).WithScores()` and use `GetMap[string, float64]()` on the result to look up scores by member. Choose `MGetT2` to keep reply order. Both methods also work with `ZPopMin` and `ZPopMax` in either RESP version.

`ZAdd`, `GeoAdd`, and `XAdd` put chained options after the key and before the data arguments. Pass options in the order the server expects. [ZADD](https://valkey.io/commands/zadd/) · [GEOADD](https://valkey.io/commands/geoadd/) · [XADD](https://valkey.io/commands/xadd/)

```go
cmd := redix.Cmd
zadd := cmd.ZAdd("leaderboard", 42, "Ada").NX().CH()
geoadd := cmd.GeoAdd("places", 13.361389, 38.115556, "Palermo").NX()
xadd := cmd.XAdd("orders", "*", "name", "Ada").MaxLenApprox(1000).Limit(100)
```

For `Set`, `GetEx`, `MSetEx`, `HGetEx`, and `HSetEx`, only the last expiration option is sent. `EX(10).PX(5000)` sends `PX 5000`. Reversing the calls sends `EX 10`. `EXAT` takes a Unix timestamp in seconds and `PXAT` takes milliseconds.

The [`Cmd` documentation](cmd.go) lists replacements for deprecated commands.

`Cmd.MSetEx` writes multiple keys atomically with an optional shared expiration. It calculates the key count from alternating keys and values. It requires Valkey 9.1+ or Redis 8.4+. For writes conditional on all keys being absent on earlier servers, use `Cmd.MSetNX`. [Valkey MSETEX](https://valkey.io/commands/msetex/) · [Redis MSETEX](https://redis.io/docs/latest/commands/msetex/)

```go
written, present, err := redix.Cmd.MSetEx(firstKey, "Ada", secondKey, "Grace").NX().PX(60_000).Exec(conn).Get[int]()
```

## JSON (`encoding/json/v2`)

`redix` integrates `encoding/json/v2` across ordinary Redis commands, Pub/Sub messages, Stream entries, and RedisJSON commands:

- **Write JSON anywhere**: wrap any Go value with `redix.JSON(v, options...)` (implements `redix.Argument`) and pass it to `Cmd.Set`, `Cmd.HSet`, `Cmd.LPush`, `PubSub.Publish`, `Cmd.JSONSet`, and more.
- **Read JSON anywhere**: call `GetJSON[T](options...)` on any command result (`OneRes`, `BaseRes`, `Value`), `MGetJSON[T](options...)` on `MGetRes`/`BaseRes`/`Value`, `msg.GetJSON[T](options...)` on `PubSubMsg`, or `msg.GetFieldJSON[T](name, options...)` on `StreamMsg`. Any `encoding/json/v2` `json.Options` can be passed through.

```go
type User struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

if err := redix.Cmd.Set("user:42", redix.JSON(User{Name: "Ada", Age: 36})).Exec(pool).Err(); err != nil {
	return err
}

user, present, err := redix.Cmd.Get("user:42").Exec(pool).GetJSON[User]()
users, flags, err := redix.Cmd.MGet("user:42", "user:43").Exec(pool).MGetJSON[User]()
```

### JSON and Bloom commands

These commands require a server with the corresponding feature, such as Redis 8 or Valkey with the matching modules enabled.

- `JSONSet` accepts `[]byte`/`string` (raw JSON), `redix.JSON(...)`, or any Go value (marshaled with `encoding/json/v2`) and supports `NX()` and `XX()`. `JSONGet` and `JSONMGet` return JSON text through `Get[[]byte]()` / `MGet[[]byte]()` or decode it into Go values through `GetJSON[T](options...)` / `MGetJSON[T](options...)`. Match `T` to the reply shape (e.g., `[]Product` for `$` and `Product` for legacy `.`). Additional JSON commands include `JSONDel`, `JSONMerge`, `JSONNumIncrBy`, `JSONArrAppend`, `JSONArrInsert`, `JSONArrPop`, `JSONArrLen`, `JSONStrAppend`, `JSONToggle`, and `JSONObjLen`. [JSON commands](https://redis.io/docs/latest/commands/?group=json)
- `BFReserve` creates a Bloom filter. `BFAdd` and `BFExists` support `Get[bool]()`. Use `MGet[bool]()` with `BFMAdd`, `BFInsert`, and `BFMExists` to read replies in input order. `BFInfo` inspects filter metadata and `BFCard` returns the estimated cardinality. A positive membership result means the item may be present. [Bloom commands](https://redis.io/docs/latest/commands/?group=bf)

### Experimental Search and Time Series commands

The `Cmd.FT*` and `Cmd.TS*` APIs are experimental and may change. They require a server with Search or Time Series enabled.

- `FTCreate`, `FTAlter`, and `FTDropIndex` manage search indexes; `FTList`, `FTAliasAdd`, `FTAliasUpdate`, and `FTAliasDel` inspect or alias them. `FTSearch`, `FTAggregate`, and `FTInfo` return `BaseRes` from `Exec`. Use `Get[redix.Value]()` to inspect the reply kind when supporting both Redis and Valkey. On a cluster connection, the index name does not select a hash slot. [Search commands](https://redis.io/docs/latest/commands/?group=search)
- `TSAdd` writes a numeric sample at a millisecond timestamp, or at the server's current time with `"*"`. Decode `TSGet` with `GetT2[int64, float64]()` and ordinary `TSRange` replies with `MGetT2[int64, float64]()`. Use `Get[redix.Value]()` to inspect multi-series replies or rows with multiple aggregators. `TSRead`, `TSNRange`, `TSNRevRange`, and `TSQueryLabels` require Redis 8.10 or later. [Time Series commands](https://redis.io/docs/latest/commands/?group=timeseries)

## Logging

Debug events follow the client's logger (`WithLogger`, defaulting to `slog.Default()`) and its level. They cover connection creation and eviction, cluster refreshes, redirects, and retries. They omit keys, values, credentials, and script source.

By default, redix logs cleanup and background failures that cannot be returned to the caller via the client's logger (`slog.Error`). Pass `redix.WithErrHandler(fn)` to `DialPool` or `DialCluster` to replace per-client error reporting, or `redix.WithErrHandler(nil)` to disable it. Errors already returned by a command are never reported twice.

```go
pool, err := redix.DialPool("127.0.0.1:6379",
	redix.WithLogger(myLogger),
	redix.WithErrHandler(func(err error) {
		myLogger.Error("Redis client error", "err", err)
	}),
)
```

The handler runs synchronously and can be called concurrently. Keep it short and avoid reusing the same connection, pool, or cluster from inside it. Cluster background errors include their source and preserve the cause for `errors.Is`.

Common sentinel errors (`ErrClosed`, `ErrPoolExhausted`, `ErrNoConn`, `ErrNeedsConn`, `ErrNoNodeForSlot`, `ErrNoClusterConn`, `ErrResultRead`) can be matched with `errors.Is`.

## Reply conversion

`RedisType` supports `int`, `int32`, `int64`, `uint`, `uint32`, `uint64`, `float64`, `bool`, `string`, `[]byte`, `GeoPos`, and `Value`.

`Get[T]` returns a value and a presence flag. `MGet[T]` decodes an array of values with per-item presence flags. `GetT2` through `GetT8` decode one tuple. `MGetT2` through `MGetT8` decode nested rows into parallel slices `([]T2[...], [][2]bool, error)`; `MGetT2` also accepts RESP3 maps and flat arrays of alternating pairs. For `LMPOP`, use `result.GetKeyValues[T]()` to read the list key and the popped elements together.

You can decode the same result repeatedly, even after a conversion error. Each call reads the saved reply without contacting Redis again. Read-only decoders can run concurrently.

`result.Err()` reports command execution errors without decoding the reply. You can chain `.Err()` or any read-only decoder directly after `Exec` or `ExecWithCtx`, including on raw commands, transactions, and Lua scripts. Conversion errors are returned by the decoder. For a conditional write such as `SET NX`, check the presence flag to determine whether Redis applied it.

```go
if err := redix.Cmd.Set("count", "42").ExecWithCtx(ctx, pool).Err(); err != nil {
	return err
}
result := redix.Cmd.Get("count").ExecWithCtx(ctx, pool)
number, present, err := result.Get[int]()
if err != nil || !present {
	return err
}
text, _, err := result.Get[string]()
if err != nil {
	return err
}
fmt.Println(number, text)
```

- `Get[string]()` and `Get[[]byte]()` return independent data. You can modify the bytes and keep either result after the connection closes.
- `Get[redix.Value]()` returns a read-only view that keeps the reply alive. Use the same decoders on a `Value` as often as needed. `MGet[redix.Value]()` exposes individual elements, including embedded errors. Check the presence flags for nulls.
- `Take[string]()` and `Take[[]byte]()` require a pointer receiver (assign the result to a variable first), consume the result or `Value` even on error, and transfer a contiguous bulk string without copying. Further decoding on that receiver returns `redix.ErrResultRead`. `result.Err()` still reports the original command error. Before calling `Take`, stop using all other copies and views of the payload. A nested payload may keep the entire reply alive.

Use `GetMap[K, V]` for RESP3 maps, nested key-value pairs, or flat arrays of alternating keys and values (such as RESP2 `HGETALL`). `MGetT2[A, B]` accepts the same shapes and retains reply order (such as `ZRANGE ... WITHSCORES` or `ZSCAN`).

### Struct decoding (experimental, RESP3)

`GetStruct[T]()` decodes a RESP3 map or array reply (such as `HGETALL`, `Pipe.Batch` / `Tx.Batch` results, or Lua `{map = ...}` tables) directly into a Go struct or slice using `encoding/json/v2` struct tags. It requires a RESP3 connection and returns an error on RESP2. String values decode into numeric and boolean fields (`"true"`/`"false"`/`"1"`/`"0"`), while string fields keep their literal text.

```go
type User struct {
	Name  string  `json:"name"`
	Score float64 `json:"score"`
	VIP   bool    `json:"vip"`
}

user, present, err := redix.Cmd.HGetAll("user:42").Exec(pool).GetStruct[User]()
```

`ZSCAN` returns a cursor and a flat list of member-score pairs in both RESP versions. For `SCAN`, `HSCAN`, `SSCAN`, and `ZSCAN`, you can use Go's `range` loop directly via `redix.Iter`:

```go
for key, err := range redix.Iter.ScanWithCtx(ctx, pool, "user:*", 100) {
	if err != nil {
		return err
	}
	fmt.Println(key)
}

for member, err := range redix.Iter.ZScan[string](conn, "rank", "", 100) {
	if err != nil {
		return err
	}
	log.Print(member.V0, " ", member.V1)
}
```

Use `Iter.HScan[V](ex, key, match, count)` for typed hash values and `Iter.SScan[T](ex, key, match, count)` for typed set members (each also has a `WithCtx` variant). Pass `""` for `match` or `0` for `count` to omit those options. Breaking out of the loop stops scanning immediately.

## Streaming bulk strings

Use `WriteTo(ex, w)` or `WriteToWithCtx(ctx, ex, w)` to send a large value directly to an `io.Writer`. The connection stays in use until the transfer finishes. Cancellation interrupts Redis I/O and waits for an active `Write` to return.

```go
n, present, err := redix.Cmd.Get("file:42").WriteTo(pool, file)
if err != nil {
	return fmt.Errorf("wrote %d bytes: %w", n, err)
}
if !present {
	return os.ErrNotExist
}
```

An empty string returns `(0, true, nil)`. A missing value returns `(0, false, nil)`. Supported builders include `Get`, `GetRange`, `GetEx`, `GetDel`, `HGet` and `JSONGet`. Use `Cmd.Raw("DUMP", key).WriteTo(pool, w)` for other commands returning a single bulk string. A failed transfer can leave partial output in the writer.

## Pipelines

For simple pipelines, call `Exec(pool)` or `ExecWithCtx(ctx, pool)` directly on `Pipe.Batch` to borrow a connection, flush the batch, and collect all replies in order:

```go
cmd := redix.Cmd
results, err := redix.Pipe.Batch(
	cmd.Get("user:42:name"),
	cmd.Get("user:43:name"),
).ExecWithCtx(ctx, pool)
if err != nil {
	log.Print(err)
	return
}
for _, res := range results {
	name, present, err := res.Get[string]()
	if err != nil {
		log.Print(err)
		continue
	}
	if present {
		fmt.Println(name)
	}
}
```

For streaming large batches on a borrowed connection, use `Send(conn)` or `SendWithCtx(ctx, conn)`:

```go
conn, err := pool.GetConnWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer conn.Close()

cmd := redix.Cmd
recv, err := redix.Pipe.Batch(
	cmd.Get("user:42:name"),
	cmd.Get("user:43:name"),
).SendWithCtx(ctx, conn)
if err != nil {
	log.Print(err)
	return
}
for recv.Remaining() > 0 {
	name, present, err := recv.Receive().Get[string]()
	if err != nil {
		log.Print(err)
		continue
	}
	if present {
		fmt.Println(name)
	}
}
```

The batch validates and pre-encodes all arguments before writing any command, writes commands in order, and flushes once. Each reply is a `BaseRes` value; individual Redis errors stay in their own `BaseRes`, while a transport error ends the batch. When using `Send`, read all replies before reusing the connection, or close it. On a cluster, `Exec` automatically groups cross-slot commands by target node in parallel and reassembles replies in batch order (individual multi-key commands must still stay within one slot); with `Send`, call `conn.Bind(keys...)` before starting the pipeline.

## Transactions

`Tx.Batch` accepts the same command builders as `Pipe.Batch`. It sends `MULTI`, the commands and `EXEC` in one flush, checks the `OK` and `QUEUED` replies, and returns the final reply as a `redix.BaseRes`.

```go
tx := redix.Tx.Batch(
	redix.Cmd.Incr("count"),
	redix.Cmd.Expire("count", 60),
)
values, _, err := tx.ExecWithCtx(ctx, pool).MGet[int64]()
if err != nil {
	return err
}
fmt.Println(values[0], values[1]) // New count and EXPIRE status
```

Use `tx.Exec(pool)` without a context. Each execution on a pool or cluster borrows and returns one connection. A cluster selects a node using the first routable key. All keys must share one hash slot. The client never replays the transaction after a redirect, timeout or cancellation. Once sent, its outcome may be unknown.

- To use `WATCH`, run `redix.Tx.Watch(key).Exec(conn)` first, check its error, then call `tx.Exec(conn)` on that same borrowed connection. The caller retains the connection. On a conflict, `result.Get[redix.Value]()` returns `present=false` and a nil error.
- `result.Err()` reports failures to queue or execute the batch. Errors inside the `EXEC` array stay in their original positions. Use `result.MGet[redix.Value]()` to decode each reply separately. Redis does not roll back successful commands after a runtime error.
- The server must permit `MULTI`. If Redis rejects it, the commands already sent can execute outside the transaction. To verify acceptance before sending any writes, call `redix.Tx.Multi().Exec(conn).Err()` first and finish with `redix.Tx.Exec().Exec(conn)`.

## Pub/Sub

Keep a dedicated connection for subscriptions and publish on a separate connection. Start with `redix.PubSub.Subscribe(conn, channels...)` or `SubscribeWithCtx(ctx, conn, channels...)` (using `ctx` for the subscribe handshake). Call `sub.Receive()` / `sub.ReceiveWithCtx(ctx)`, or range over `sub.Events(ctx)` (`iter.Seq2[PubSubEvent, error]`), to read [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) events with per-call cancellation.

- `PubSubAck` confirms a subscription change. `Action` identifies the operation, `Channel` holds the channel or pattern, and `Count` reports the remaining subscription count.
- `PubSubMsg` carries a published message. Direct, pattern, and shard messages all report `"message"` from `PubSubKind()`.
- `PubSubPong` carries the reply to `Ping` in `Data`.

Use `msg.Get[T]()` or `msg.GetJSON[T](options...)` for repeated or concurrent reads. Strings, byte slices, and `Value` results are independent copies. For a single read, `msg.Take[string]()` or `msg.Take[[]byte]()` transfers the payload without copying. The returned bytes are writable. Stop using all other copies of the message before calling `Take`. Later calls to `Get`, `GetJSON`, or `Take` on that message return `redix.ErrResultRead`. The payload remains valid after the next `Receive` and after the connection closes.

```go
conn, err := pool.GetConnWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer conn.Close()

sub, err := redix.PubSub.SubscribeWithCtx(ctx, conn, "orders")
if err != nil {
	log.Print(err)
	return
}
for {
	event, err := sub.ReceiveWithCtx(ctx)
	if err != nil {
		log.Print(err)
		return
	}
	switch event := event.(type) {
	case redix.PubSubMsg:
		payload, err := event.Take[string]()
		if err != nil {
			log.Print(err)
			return
		}
		fmt.Println(event.Channel, payload)
	case redix.PubSubAck:
		fmt.Println(event.Action, event.Channel, event.Count)
	case redix.PubSubPong:
		fmt.Println(event.Data)
	}
}
```

For sharded Pub/Sub, start with `redix.PubSub.SSubscribe`, use `SUnsubscribe` on the receiver, and publish with `redix.PubSub.SPublish(channel, payload).Exec(conn)` on a separate query connection. In a cluster, call `SSubscribe` first on a fresh subscription connection to route it by channel slot. Pass channels from one slot per call and use separate connections for channels served by different nodes. [Redis sharded Pub/Sub](https://redis.io/docs/latest/develop/pubsub/#sharded-pubsub)

## Lua scripts & Redis Functions

This script increments several hash fields and returns a pair for each field and its new count, maintaining an explicit index `n` for fast array appends.

```go
script := redix.Script.Lua(`
local key = KEYS[1]
local rows, n = {}, 0
for i = 1, #ARGV, 2 do
    local field, delta = ARGV[i], ARGV[i + 1]
    local count = redis.call("HINCRBY", key, field, delta)
    n = n + 1
    rows[n] = {field, count}
end
return rows
`)

rows, _, err := script.Eval("orders:42:counts").
	Args("pending", 2, "shipped", 1).
	ExecWithCtx(ctx, pool).
	MGetT2[string, int64]()
if err != nil {
	log.Print(err)
	return
}
for _, row := range rows {
	fmt.Println(row.V0, row.V1)
}
```

| Redis command | Go call | Behavior |
| --- | --- | --- |
| [EVAL](https://redis.io/docs/latest/commands/eval/) / `EVAL_RO` | `script.Eval(keys...).Args(args...).Exec(pool)` | Runs the script source (`EvalRO` for read-only). |
| [SCRIPT LOAD](https://redis.io/docs/latest/commands/script-load/) | `script.Load().Exec(pool)` | Caches the script on the target server and returns its SHA1 hash. |
| [EVALSHA](https://redis.io/docs/latest/commands/evalsha/) / `EVALSHA_RO` | `script.EvalSHA(keys...).Args(args...).Exec(pool)` | Runs the cached script by hash (`EvalSHARO` for read-only). A cache miss returns `NOSCRIPT`. |

Each builder sends the same Redis command when used with `ExecWithCtx`, `redix.Pipe.Batch`, or `redix.Tx.Batch`. In a cluster, use a connection bound to the script's keys to load it on the correct node.

For direct execution, opt into a single retry with the script source on `NOSCRIPT`. Both commands share the caller's context and one pool borrow.

```go
call := script.EvalSHA("orders:42:counts").Args("pending", 2).Fallback()
if err := call.ExecWithCtx(ctx, pool).Err(); err != nil {
	return err
}
```

`Fallback()` exposes only `Exec` and `ExecWithCtx`. It needs the first reply to decide whether to run `EVAL`. Use `script.Eval(...)` in a pipeline or transaction when the cache may be cold. On a borrowed connection, read all pending replies first and stay outside `MULTI` and Pub/Sub. Reserve the `NOSCRIPT` error code for cache misses, since returning it from Lua can trigger a second execution.

### Redis Functions (Redis 7.0+)

For persistent server-side Lua libraries, register a standalone function with `Script.RegisterFunc` or load a raw multi-function Lua library (e.g. via `//go:embed`) with `Script.Lib`:

```go
doubleIncr := redix.Script.RegisterFunc("double_incr", `function(keys, args)
	return redis.call('INCRBY', keys[1], tonumber(args[1]) * 2)
end`)

// Load explicitly (or rely on Fallback() to auto-load on miss):
_, _, err := doubleIncr.Load().Replace().Exec(pool).Get[string]()
n, _, err := doubleIncr.Call("counter").Args(5).Fallback().Exec(pool).Get[int64]()

// Multi-function library from pure Lua source ("#!lua name=user_lib" is added automatically):
lib := redix.Script.Lib("user_lib", userLibLuaSrc)
_, _, err = lib.Load().Replace().Exec(pool).Get[string]()
val, _, err := lib.Func("peek").CallRO("counter").Exec(pool).Get[int64]()
```

## Streams

`redix.Stream` provides stateful long-lived consumer receivers built on `XREAD` / `XREADGROUP` (analogous to `redix.Iter` for `SCAN`). Call `stream.Receive()` / `stream.ReceiveWithCtx(ctx)`, or range over `stream.Batches(ctx)` (`iter.Seq2[[]StreamBatch, error]`). Because Streams are a core Redis data structure, other Stream commands (`XAdd`, `XRange`, `XAck`, `XTrim`, etc.) stay under `redix.Cmd.X*`, whereas protocol-level mechanisms (`Tx`, `PubSub`, `Script`) keep all of their commands under their own namespaces.

```go
conn, err := pool.GetConnWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer conn.Close()

stream := redix.Stream.Read(conn, 10, time.Second,
	redix.StreamCursor{Key: "orders", ID: "0"},
)
batches, err := stream.ReceiveWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
for _, batch := range batches {
	for _, msg := range batch.Msgs {
		for _, field := range msg.Fields {
			fmt.Println(batch.Key, msg.ID, field.V0, field.V1)
		}
	}
}
```

`Stream.Read` and `Stream.ReadGroup` create stateful consumer receivers. Call `Receive()` or `ReceiveWithCtx(ctx)` to issue one read with optional per-call cancellation; cursors advance only after a successful reply, and an empty or timed-out read returns a nil slice. Use `SetBlock` to change the wait time for the next read. Zero skips waiting and a negative duration waits indefinitely. For a consumer group, use cursor ID `>` to read new entries and call `stream.Ack(batch).ExecWithCtx(ctx, conn)` (or `redix.Cmd.XAck(key, group, ids...).ExecWithCtx(ctx, conn)`) after processing. In a cluster, streams read together must share a slot. [XREAD](https://redis.io/docs/latest/commands/xread/) · [XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)

Use `msg.GetField[int]("user_id")` or `msg.GetFieldJSON[Order]("payload")` to decode the first field with that name. A missing or null field returns the zero value, `false`, and a nil error.

Other stream commands (`XAdd`, `XRange`, `XRevRange`, `XAck`, `XDel`, `XTrim`, `XPending`, `XClaim`, `XAutoClaim`, `XGroup*`, `XInfo*`) live under `redix.Cmd.X*` (so they also work in `Pipe.Batch` and `Tx.Batch`) and expose structured decoders directly on their results:

- `Cmd.XRange(key, "-", "+").Count(10).Exec(pool).Msgs()` decodes `[]StreamMsg`.
- `Cmd.XPending(key, group).Exec(pool).Summary()` decodes `StreamPending`, and `Cmd.XPending(key, group).Range("-", "+", 10).Exec(pool).Entries()` decodes `[]StreamPendingEntry`. [XPENDING](https://redis.io/docs/latest/commands/xpending/)
- `Cmd.XAutoClaim(key, group, consumer, minIdleMs, "0-0").Exec(pool).AutoClaim()` decodes `StreamAutoClaim`, and chaining `.JustID()` with `.AutoClaimIDs()` decodes `StreamAutoClaimIDs`. [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)
- `Cmd.XInfoStream(key).Exec(pool).StreamInfo()`, `Cmd.XInfoGroups(key).Exec(pool).Groups()`, and `Cmd.XInfoConsumers(key, group).Exec(pool).Consumers()` decode stream, group, and consumer metadata. [XINFO STREAM](https://redis.io/docs/latest/commands/xinfo-stream/) · [XINFO GROUPS](https://redis.io/docs/latest/commands/xinfo-groups/) · [XINFO CONSUMERS](https://redis.io/docs/latest/commands/xinfo-consumers/)

## Cluster

```go
cluster, err := redix.DialCluster([]string{"127.0.0.1:7000", "127.0.0.1:7001"})
if err != nil {
	log.Print(err)
	return
}
defer cluster.Close()

value, present, err := redix.Cmd.Get("user:42:name").ExecWithCtx(ctx, cluster).Get[string]()
if err != nil {
	log.Print(err)
	return
}
if present {
	fmt.Println(value)
}
```

`DialCluster` discovers hash slots and creates per-node pools on demand. Each `Exec(cluster)` routes independently. Use `conn.Bind(keys...)` before a manual cluster transaction or pipeline. The first command executed on an unbound cluster connection can follow `MOVED` and `ASK` redirects and retry `TRYAGAIN`. Session commands such as `WATCH` return `ASK` to the caller because the temporary connection cannot retain the session. After binding, the connection stays on that node for subsequent commands. Multi-key commands require their keys to share a hash slot. Use a common hash tag such as `{user:42}`.

Keyless commands (`DBSIZE`, `FLUSHALL`, `SCRIPT LOAD`, etc.) executed directly on a `*Cluster` run on a single arbitrary node rather than broadcasting to all masters. `Iter.Scan` / `Iter.ScanWithCtx` handle `*Cluster` automatically by scanning each known master independently with a per-node cursor.

> **Note:** Redis Sentinel mode is not currently planned, as Sentinel deployments have relatively limited use cases compared to standalone and Redis Cluster setups.

## Tests

Run `go test -race ./...` with `redis-server` available. Integration tests live in `test`, the white-box suite lives in `test/redix`, and the mock Redis server and its RESP codecs live in `test/fixture`. `TestWhitebox` compiles `test/redix` alongside the production package using a Go overlay. Run the PING benchmark with `go test -v ./test -run '^TestWhitebox$' -whitebox.bench '^BenchmarkDoPing$'`.

The data type, Stream, Pub/Sub, and white-box tests connect to Redis or Valkey at `REDIX_TEST_ADDR` (default `127.0.0.1:6379`) and require RESP3 support. Set `REDIX_TEST_USERNAME` and `REDIX_TEST_PASSWORD` (and `REDIX_TEST_ADDR` if mapped to another port) for the `go test ./...` process. Integration tests skip when no credentials are set and delete any keys they create. [Test source](test)

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md).

## License

[MIT](LICENSE) (see [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES) for third-party license notices)
