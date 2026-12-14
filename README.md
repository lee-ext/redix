# redix

redix is a Go 1.27+ Redis and Valkey client. The `redix` package provides generic query methods for standalone and cluster connections.

The `redix` package also provides connection pooling, pipelining, transactions, Pub/Sub, and Lua script helpers.

## Quick start

Use Go 1.27.0 or later. Install redix in your Go module with the following command.

```sh
go get github.com/lee-ext/redix@v0.1.7
```

```go
package main

import (
	"fmt"
	"log"

	"github.com/lee-ext/redix"
)

func main() {
	pool, err := redix.DialPool("tcp", "127.0.0.1:6379")
	if err != nil {
		log.Print(err)
		return
	}
	defer pool.Close()

	result := redix.Cmd.Get("user:42:name").Exec(pool)
	name, present, err := result.Get[string]()
	if err != nil {
		log.Print(err)
		return
	}
	if present {
		fmt.Println(name)
	}
}
```

Share a `*Pool` or `*Cluster` across goroutines. Both implement `redix.Executor`. Each `Exec(pool)` or `ExecWithCtx(ctx, cluster)` borrows and returns its own connection. Decode the reply after the call returns.

`DialPool` and default cluster node pools keep up to `min(4 * GOMAXPROCS, 32)` idle connections per pool. Connections open on demand. For recurring bursts, set `pool.MaxIdle` to the number of connections you want to retain between bursts.

Use `redix.Tx.Batch(...).Exec(pool)` for a transaction with a fixed list of commands. For `WATCH`, manual transactions, pipelines, Pub/Sub, Stream receivers, or commands that change connection state such as `SELECT`, borrow a `redix.Conn`. Both `Pool` and `Cluster` provide `GetConn()` and `GetConnWithCtx(ctx)`. After checking the error, defer `conn.Close()`. A borrowed connection also implements `Executor` and stays with its caller across commands.

Connections negotiate RESP3 with `HELLO 3` by default. Pass `redix.DialProtocol(redix.RESP2)` to `DialPool` or `DialCluster` to use RESP2. The RESP3 handshake can also send authentication and the client name. [HELLO](https://redis.io/docs/latest/commands/hello/)

## Connection limits and timeouts

By default, pools have no active connection limit and reads and writes have no timeout. For short requests, choose limits based on your Redis connection budget and latency requirements. For example, pass these options to `DialPool` or `DialCluster` with `opts...`.

```go
opts := []redix.DialOption{
	redix.DialPoolLimit(64, false),
	redix.DialConnectTimeout(2 * time.Second),
	redix.DialReadTimeout(time.Second),
	redix.DialWriteTimeout(time.Second),
}
```

The limit counts idle and borrowed connections **per node**. With `wait=false`, a full pool returns `redix.ErrPoolExhausted`. With `wait=true`, use a context deadline when borrowing or executing commands. Set `Cluster.PoolWaitTime` to bound each node acquisition, including background refreshes. For blocking reads and subscriptions, use a separate pool with a read timeout that accommodates the expected wait.

## Command builders

Build commands with `redix.Cmd`. Options return a copy of the command. `Exec(ex)` sends it and returns methods for its reply shape. Use `ExecWithCtx(ctx, ex)` to set a deadline or cancellation for execution.

```go
conn, err := pool.GetConnWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer conn.Close()

setResult := redix.Cmd.Set("user:42:name", "Ada").NX().PX(10_000).Exec(conn)
status, written, err := setResult.Get[string]()

namesResult := redix.Cmd.MGet("user:42:name", "user:43:name").Exec(conn)
names, present, err := namesResult.MGet[string]()

fieldsResult := redix.Cmd.HGetAll("user:42").Exec(conn)
fields, err := fieldsResult.GetMap[string, string]()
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

For `Set`, `MSetEx`, `HGetEx`, and `HSetEx`, only the last expiration option is sent. `EX(10).PX(5000)` sends `PX 5000`. Reversing the calls sends `EX 10`. `EXAT` takes a Unix timestamp in seconds and `PXAT` takes milliseconds.

The [`Cmd` documentation](cmd.go) lists replacements for deprecated commands.

`Cmd.MSetEx` writes multiple keys atomically with an optional shared expiration. It calculates the key count from alternating keys and values. It requires Valkey 9.1+ or Redis 8.4+. For writes conditional on all keys being absent on earlier servers, use `Cmd.MSetNX`. [Valkey MSETEX](https://valkey.io/commands/msetex/) · [Redis MSETEX](https://redis.io/docs/latest/commands/msetex/)

```go
result := redix.Cmd.MSetEx(firstKey, "Ada", secondKey, "Grace").NX().PX(60_000).Exec(conn)
written, present, err := result.Get[int64]() // 1 when written, 0 when the condition failed
```

### Experimental JSON, Bloom, and Search commands

These `Cmd` APIs are experimental and may change. They require a server with the corresponding feature, such as Redis 8 or Valkey with the matching modules enabled.

- `JSONSet` takes encoded JSON bytes and supports `NX()` and `XX()`. `JSONGet` returns JSON text through `Get[[]byte]()` or decodes it into a Go value through `GetJSON[T]()`, using `encoding/json/v2`. Match `T` to the reply shape. For example, read `$` into `[]Product` and a legacy root path `.` into `Product`. `JSONDel` returns the number of deleted values. [JSON commands](https://redis.io/docs/latest/commands/?group=json)
- `BFReserve` creates a Bloom filter. `BFAdd` and `BFExists` support `Get[bool]()`. Use `MGet[bool]()` with `BFMAdd` and `BFMExists` to read replies in input order. A positive membership result means the item may be present. [Bloom commands](https://redis.io/docs/latest/commands/?group=bf)
- `FTCreate` creates a search index. `FTSearch` and `FTInfo` return `BaseRes` from `Exec`. Use `Get[redix.Value]()` to inspect the reply kind when supporting both Redis and Valkey. On a cluster connection, the index name does not select a hash slot. [Search commands](https://redis.io/docs/latest/commands/?group=search)

### Experimental Time Series commands

The `Cmd.TS*` APIs are experimental and may change. They require a server with Time Series enabled. `TSAdd` writes a numeric sample at a millisecond timestamp, or at the server's current time with `"*"`. Decode `TSGet` with `GetT2[int64, float64]()` and ordinary `TSRange` replies with `MGetT2[int64, float64]()`. Use `Get[redix.Value]()` to inspect multi-series replies or rows with multiple aggregators. `TSRead`, `TSNRange`, `TSNRevRange`, and `TSQueryLabels` require Redis 8.10 or later. [Time Series commands](https://redis.io/docs/latest/commands/?group=timeseries)

## Logging

Debug events follow `slog.Default()` and its level. They cover connection creation and eviction, cluster refreshes, redirects, and retries. They omit keys, values, credentials, and script source.

By default, redix calls `slog.Error` for cleanup and background failures that cannot be returned to the caller. Use `SetErrHandler` to handle these errors yourself. Errors already returned by a command are never reported twice.

```go
redix.SetErrHandler(func(err error) {
	slog.Error("Redis client error", "err", err)
})
```

The handler runs synchronously and can be called concurrently. Keep it short and avoid reusing the same connection, pool, or cluster from inside it. Cluster background errors include their source and preserve the cause for `errors.Is`.

`SetErrHandler(nil)` disables global error reporting. Debug events still follow `slog.Default()`. If set, `Cluster.BgError` takes precedence for that cluster's background errors.

## Reply conversion

`Get[T]` returns a value and a presence flag. `MGet[T]` decodes an array of values with per-item presence flags. `GetT2` through `GetT8` decode one tuple. `MGetT2` through `MGetT8` decode nested rows, while `MGetT2Flat` through `MGetT8Flat` group a flat array into rows. Each tuple has per-field presence flags. For `LMPOP`, use `result.GetKeyValues[T]()` to read the list key and the popped elements together.

You can decode the same result repeatedly, even after a conversion error. Each call reads the saved reply without contacting Redis again. Read-only decoders can run concurrently.

`result.Err()` reports command execution errors without decoding the reply. You can chain `.Err()` directly after `Exec` or `ExecWithCtx`, including on raw commands and Lua scripts. Conversion errors are returned by the decoder. For a conditional write such as `SET NX`, check the presence flag to determine whether Redis applied it.

```go
if err := redix.Cmd.Set("count", "42").ExecWithCtx(ctx, pool).Err(); err != nil {
	return err
}
result := redix.Cmd.Get("count").ExecWithCtx(ctx, pool)
number, present, err := result.Get[int64]()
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
- `Take[string]()` and `Take[[]byte]()` consume a result or `Value` even on error and transfer a contiguous bulk string without copying. Further decoding on that receiver returns `redix.ErrResultRead`. `result.Err()` still reports the original command error. Before calling `Take`, stop using all other copies and views of the payload. A nested payload may keep the entire reply alive.

Use `GetMap[K, V]` for RESP3 maps or nested key-value pairs. `MGetT2[A, B]` also accepts a RESP3 map and returns its pairs in reply order. Use `GetMapFlat[K, V]` for flat arrays of alternating keys and values, such as RESP2 `HGETALL`. `MGetT2Flat` retains the order of flat replies such as RESP2 `ZRANGE ... WITHSCORES`.

`ZSCAN` returns a cursor and a flat list of member-score pairs in both RESP versions. Decode the list through the second field of the tuple.

```go
var cursor uint64
for {
	result := redix.Cmd.ZScan("rank", cursor).Exec(conn)
	page, _, err := result.GetT2[uint64, redix.Value]()
	if err != nil {
		return err
	}
	members, err := page.V1.MGetT2Flat[string, float64]()
	if err != nil {
		return err
	}
	for _, member := range members {
		log.Print(member.V0.V0, " ", member.V0.V1)
	}
	cursor = page.V0
	if cursor == 0 {
		break
	}
}
```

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

The batch writes commands in order and flushes once. Each `Receive` reads one reply. A Redis error consumes one reply, and a transport error ends the batch. A send error can leave earlier commands already executed. Use the connection for the batch until all replies are read, or close it. Call `conn.Bind(keys...)` to select the node before starting a cluster pipeline or manual transaction.

## Transactions

`Tx.Batch` accepts the same command builders as `Pipe.Batch`. It sends `MULTI`, the commands and `EXEC` in one flush, checks the `OK` and `QUEUED` replies, and returns the final reply as a `*redix.BaseRes`.

```go
tx := redix.Tx.Batch(
	redix.Cmd.Incr("count"),
	redix.Cmd.Expire("count", 60),
)
result := tx.ExecWithCtx(ctx, pool)
values, _, err := result.MGet[int64]()
if err != nil {
	return err
}
fmt.Println(values[0], values[1]) // New count and EXPIRE status
```

Use `tx.Exec(pool)` without a context. Each execution on a pool or cluster borrows and returns one connection. A cluster selects a node using the first routable key. All keys must share one hash slot. The client never replays the transaction after a redirect, timeout or cancellation. Once sent, its outcome may be unknown.

- To use `WATCH`, run `redix.Cmd.Watch(key).Exec(conn)` first, check its error, then call `tx.Exec(conn)` on that same borrowed connection. The caller retains the connection. On a conflict, `result.Get[redix.Value]()` returns `present=false` and a nil error.
- `result.Err()` reports failures to queue or execute the batch. Errors inside the `EXEC` array stay in their original positions. Use `result.MGet[redix.Value]()` to decode each reply separately. Redis does not roll back successful commands after a runtime error.
- The server must permit `MULTI`. If Redis rejects it, the commands already sent can execute outside the transaction. To verify acceptance before sending any writes, call `redix.Cmd.Multi().Exec(conn).Err()` first and finish with `redix.Cmd.TxExec().Exec(conn)`.

## Pub/Sub

Keep a dedicated connection for subscriptions and publish on a separate connection. Start with `redix.PubSub.Subscribe(conn, channels...)` or use `SubscribeWithCtx(ctx, conn, channels...)` to add cancellation. Call `sub.Receive()` to read [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) events.

- `PubSubAck` confirms a subscription change. `Action` identifies the operation, `Channel` holds the channel or pattern, and `Count` reports the remaining subscription count.
- `PubSubMsg` carries a published message. Direct, pattern, and shard messages all report `"message"` from `PubSubKind()`.
- `PubSubPong` carries the reply to `Ping` in `Data`.

Use `msg.Get[T]()` for repeated or concurrent reads. Strings, byte slices, and `Value` results are independent copies. For a single read, `msg.Take[string]()` or `msg.Take[[]byte]()` transfers the payload without copying. The returned bytes are writable. Stop using all other copies of the message before calling `Take`. Later calls to `Get` or `Take` on that message return `redix.ErrResultRead`. The payload remains valid after the next `Receive` and after the connection closes.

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
	event, err := sub.Receive()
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

For sharded Pub/Sub, start with `redix.PubSub.SSubscribe`, use `SUnsubscribe` on the receiver, and publish with `redix.Cmd.SPublish(channel, payload).Exec(conn)` on a separate query connection. In a cluster, call `SSubscribe` first on a fresh subscription connection to route it by channel slot. Pass channels from one slot per call and use separate connections for channels served by different nodes. [Redis sharded Pub/Sub](https://redis.io/docs/latest/develop/pubsub/#sharded-pubsub)

## Lua scripts

This script increments several hash fields and appends a pair for each field and its new count. The local `insert` alias appends to the reply array when called with two arguments. [Lua 5.1 table library](https://www.lua.org/manual/5.1/manual.html#5.5)

```go
script := redix.Script.Lua(`
local insert = table.insert
local rows = {}
for i = 1, #ARGV, 2 do
    local field = ARGV[i]
    local count = redis.call("HINCRBY", KEYS[1], field, ARGV[i + 1])
    insert(rows, {field, count})
end
return rows
`, 1)

result := script.Eval("orders:42:counts", "pending", 2, "shipped", 1).ExecWithCtx(ctx, pool)
rows, err := result.MGetT2[string, int64]()
if err != nil {
	log.Print(err)
	return
}
for _, row := range rows {
	item := row.V0
	fmt.Println(item.V0, item.V1)
}
```

| Redis command | Go call | Behavior |
| --- | --- | --- |
| [EVAL](https://redis.io/docs/latest/commands/eval/) | `script.Eval(keysAndArgs...).Exec(pool)` | Runs the script source. |
| [SCRIPT LOAD](https://redis.io/docs/latest/commands/script-load/) | `script.Load().Exec(pool)` | Caches the script on the target server and returns its SHA1 hash. |
| [EVALSHA](https://redis.io/docs/latest/commands/evalsha/) | `script.EvalSHA(keysAndArgs...).Exec(pool)` | Runs the cached script by hash. A cache miss returns `NOSCRIPT`. |

Each builder sends the same Redis command when used with `ExecWithCtx`, `Send`, `redix.Pipe.Batch`, or `redix.Tx.Batch`. In a cluster, use a connection bound to the script's keys to load it on the correct node.

For direct execution, opt into a single retry with the script source on `NOSCRIPT`. Both commands share the caller's context and one pool borrow.

```go
call := script.EvalSHA("orders:42:counts", "pending", 2).Fallback()
if err := call.ExecWithCtx(ctx, pool).Err(); err != nil {
	return err
}
```

`Fallback()` exposes only `Exec` and `ExecWithCtx`. It needs the first reply to decide whether to run `EVAL`. Use `script.Eval(...)` in a pipeline or transaction when the cache may be cold. On a borrowed connection, read all pending replies first and stay outside `MULTI` and Pub/Sub. Reserve the `NOSCRIPT` error code for cache misses, since returning it from Lua can trigger a second execution.

## Streams

```go
conn, err := pool.GetConnWithCtx(ctx)
if err != nil {
	log.Print(err)
	return
}
defer conn.Close()

stream := redix.Stream.ReadWithCtx(ctx, conn, 10, time.Second,
	redix.StreamCursor{Key: "orders", ID: "0"},
)
batches, err := stream.Receive()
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

`Stream.Read` and `Stream.ReadGroup` create receivers. Their `WithCtx` variants apply the supplied context to each read. Each `Receive` issues one read, updates the cursors after a successful reply, and returns a nil slice when the server returns no entries. Use `SetBlock` to change the wait time for the next read. Zero skips waiting and a negative duration waits indefinitely. For a consumer group, use cursor ID `>` to read new entries and call `Stream.AckWithCtx(ctx, conn, key, group, ids...)` after processing. In a cluster, streams read together must share a slot. [XREAD](https://redis.io/docs/latest/commands/xread/) · [XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)

Use `msg.GetField[int64]("user_id")` to decode the first field with that name. A missing or null field returns the zero value, `false`, and a nil error.

- Use `Stream.PendingWithCtx(ctx, conn, key, group)` for a summary and `Stream.PendingEntriesWithCtx(ctx, conn, key, group, start, end, count, minIdle, consumer)` for individual entries. Use `"-"` and `"+"` for the full ID range, and pass `0` and `""` to omit idle and consumer filters. [XPENDING](https://redis.io/docs/latest/commands/xpending/)
- Use `AutoClaim` to take ownership of idle messages or `AutoClaimIDs` to retrieve IDs without increasing delivery counts. Start at `"0-0"` and use `NextID` to continue until it returns `"0-0"`. `DeletedIDs` contains IDs removed from the pending list by the server. [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)
- Use `Stream.InfoWithCtx(ctx, conn, key)`, `Stream.GroupsWithCtx(ctx, conn, key)`, and `Stream.ConsumersWithCtx(ctx, conn, key, group)` for stream and consumer metadata. Optional pointer fields are nil when their values are unavailable. [XINFO STREAM](https://redis.io/docs/latest/commands/xinfo-stream/) · [XINFO GROUPS](https://redis.io/docs/latest/commands/xinfo-groups/) · [XINFO CONSUMERS](https://redis.io/docs/latest/commands/xinfo-consumers/)

## Cluster

```go
cluster, err := redix.DialCluster([]string{"127.0.0.1:7000", "127.0.0.1:7001"})
if err != nil {
	log.Print(err)
	return
}
defer cluster.Close()

result := redix.Cmd.Get("user:42:name").ExecWithCtx(ctx, cluster)
value, present, err := result.Get[string]()
if err != nil {
	log.Print(err)
	return
}
if present {
	fmt.Println(value)
}
```

`DialCluster` discovers hash slots and creates per-node pools on demand. Each `Exec(cluster)` routes independently. Use `conn.Bind(keys...)` before a manual cluster transaction or pipeline. The first command executed on an unbound cluster connection can follow `MOVED` and `ASK` redirects and retry `TRYAGAIN`. Session commands such as `WATCH` return `ASK` to the caller because the temporary connection cannot retain the session. After binding, the connection stays on that node for subsequent commands. Multi-key commands require their keys to share a hash slot. Use a common hash tag such as `{user:42}`.

## Tests

Run `go test -race ./...` with `redis-server` available. Integration tests live in `test`, the white-box suite lives in `test/redix`, and the mock Redis server and its RESP codecs live in `test/fixture`. `TestWhitebox` compiles `test/redix` alongside the production package using a Go overlay. Run the PING benchmark with `go test -v ./test -run '^TestWhitebox$' -whitebox.bench '^BenchmarkDoPing$'`.

The data type, Stream, and Pub/Sub integration tests connect to Redis or Valkey at `127.0.0.1:6379` and require RESP3 support. Set `REDIX_TEST_USERNAME` and `REDIX_TEST_PASSWORD` for the `go test ./test` process. If both are empty, the tests fall back to `REDIGOX_TEST_USERNAME` and `REDIGOX_TEST_PASSWORD`. Tests skip when no credentials are set and delete any keys they create. [Test source](test)

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md).

## License

[Apache-2.0](LICENSE)
