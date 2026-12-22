# redix AI guide

`github.com/lee-ext/redix` is a Go 1.27+ Redis and Valkey client for standalone and cluster deployments. See [README.md](README.md) for examples.

## Connections and commands

- Create a shared `*Pool` with `redix.DialPool(addr, options...)` (or `DialPoolWithCtx`) or a shared `*Cluster` with `redix.DialCluster(addrs, options...)` (or `DialClusterWithCtx`). Close the client on shutdown.
- `Executor` accepts a pool, cluster, `cluster.ReadOnly()`, or borrowed `Conn`. Use `Exec(pool)` or `ExecWithCtx(ctx, cluster)` for independent commands. The client borrows and returns a connection per execution.
- Use `redix.Tx.Batch(cmds...).Exec(pool)` or `ExecWithCtx(ctx, cluster)` for a fixed transaction. The batch adds MULTI and EXEC and returns the EXEC reply as a `BaseRes`. For WATCH, use the same borrowed connection for WATCH and the batch.
- Borrow a `Conn` for manual transactions, pipelines, subscriptions, Stream receivers, or session state. Use `GetConn()` or `GetConnWithCtx(ctx)` on either a pool or a cluster. Check the error and close with `defer conn.CloseQuiet()` (or check `conn.Close()`, which implements `io.Closer`).
- Connections default to RESP3. Use `redix.WithProtocol(redix.RESP2)` to select RESP2.
- Configure pools and clusters via `redix.Option` values (`WithMaxActive`, `WithWait`, `WithMaxIdle`, `WithIdleTimeout`, `WithReadTimeout`, `WithWriteTimeout`, `WithMaxRetries`, `WithTLSConfig`, `WithPoolWaitTime`, `WithRefreshInterval`, `WithBufferSize`, `WithLogger`, `WithErrHandler`, `WithHook`, etc.). `WithWait` defaults to `true` (bounded by `WithPoolWaitTime` / `ConnectTimeout` when ctx has no deadline), and `WithMaxRetries` defaults to `1`. Blocking commands automatically extend client read timeouts.
- Arguments are validated and pre-encoded before writing to a socket: only Go scalars (`string`, `[]byte`, `int*`, `uint*`, `float32`, `float64`, `bool`, `nil`) and `Argument` (such as `redix.JSON`) are accepted. Unsupported types (structs, pointers) return an error without closing the connection.
- Build a command with `redix.Cmd`, then call `Exec(conn)` or `ExecWithCtx(ctx, conn)`. Read-only decoders use value receivers, so you can chain `.Get[T]()`, `.GetJSON[T](options...)`, `.MGet[T]()`, `.GetMap[K, V]()`, or `.Err()` directly. Assign the result to a variable only when calling `Take[T]()` or decoding multiple times.
- `RedisType` includes `int`, `int32`, `int64`, `uint`, `uint32`, `uint64`, `float64`, `bool`, `string`, `[]byte`, `GeoPos`, and `Value`.
- Use `redix.JSON(v, options...)` to marshal Go values with `encoding/json/v2` for any command argument, and `GetJSON[T](options...)` / `MGetJSON[T](options...)` / `PubSubMsg.GetJSON[T](options...)` / `StreamMsg.GetFieldJSON[T](name, options...)` to decode JSON replies.
- Use `result.Err()` for execution errors. Read-only decoders can be called repeatedly, including after conversion errors. Check the presence flag from `Get[T]()` for null. Use `MGet[T]()` for arrays, `GetT2` through `GetT8` for tuples, `MGetT2` through `MGetT8` for nested rows (returning parallel slices `([]T*, [][N]bool, error)`), and `GetMap` or `MGetT2` for maps and flat alternating pairs.
- Use `redix.Value` for a nested field and reuse the same decoders on it. For `ZSCAN`, call `page, _, err := redix.Cmd.ZScan("rank", cursor).Exec(conn).GetT2[uint64, redix.Value]()`, then `members, _, err := page.V1.MGetT2[string, float64]()`. Continue with `page.V0` until it is zero.
- `Get[string]()` and `Get[[]byte]()` copy. `Take[string]()` and `Take[[]byte]()` consume the result or value even on error and can transfer bulk data without copying. Take requires exclusive ownership, including all parent views and aliases.
- Stream a single bulk string with `n, present, err := redix.Cmd.Get(key).WriteTo(ex, w)` or `WriteToWithCtx(ctx, ex, w)`. Check `err` first, as `n` includes partial writes.
- Use `redix.Iter.Scan` / `HScan[V]` / `SScan[T]` / `ZScan[T]` (and their `WithCtx` variants) for `iter.Seq2` range iteration over `SCAN`-family commands.
- Use `redix.Pipe.Batch(cmds...).Exec(pool)` (or `ExecWithCtx`) to run a pipeline and collect `[]BaseRes`, or `.Send(conn)` to stream replies on a borrowed connection. On `*Cluster` / `cluster.ReadOnly()`, `Pipe.Batch(...).Exec` automatically groups cross-slot commands by node in parallel while preserving reply order.
- Create a Lua script with `script := redix.Script.Lua(source)`. Use `script.Eval(keys...).Args(args...)` for EVAL, `script.Load()` for SCRIPT LOAD, and `script.EvalSHA(keys...).Args(args...)` for EVALSHA. Each supports `Exec(pool)`, `redix.Pipe.Batch`, and `redix.Tx.Batch`. For direct execution, `script.EvalSHA(keys...).Args(args...).Fallback().Exec(pool)` retries with EVAL once on NOSCRIPT.
- A cluster connection selects a node on first use. Call `conn.Bind(keys...)` before a pipeline or manual transaction when the keys determine the node. `Tx.Batch` selects a node from the queued commands. All transaction keys must share a slot.
- Debug events and cleanup/background errors use per-client `WithLogger` / `WithErrHandler` (defaulting to `slog.Default()`). Check `_ClientLog.debugLogger(ctx)` before building fields and omit command data and credentials. Never report errors already returned to the caller.

## Pub/Sub and Streams

- Use `redix.PubSub.SubscribeWithCtx(ctx, conn, channels...)` on a dedicated connection, then `sub.Receive()` / `sub.ReceiveWithCtx(ctx)` or `for ev, err := range sub.Events(ctx)`. The receiver returns `PubSubMsg`, `PubSubAck`, or `PubSubPong`. Use `msg.Get[T]()` for repeated reads or `msg.Take[string]()` and `msg.Take[[]byte]()` for exclusive ownership. Publish from a separate connection.
- Use `redix.Stream.Read(conn, count, block, cursors...)` or `Stream.ReadGroup` to create a stateful consumer receiver. Call `Receive()` / `ReceiveWithCtx(ctx)` or `for batches, err := range reader.Batches(ctx)` to read and advance its cursors. `SetBlock` controls the server wait time for the next read.
- Other stream commands (`XAdd`, `XRange`, `XRevRange`, `XAck`, `XDel`, `XTrim`, `XPending`, `XClaim`, `XAutoClaim`, `XGroup*`, `XInfo*`) live under `redix.Cmd.X*` (supporting `Pipe.Batch` and `Tx.Batch`), with structured decoders on their results (`Msgs`, `Summary`, `Entries`, `AutoClaim`, `AutoClaimIDs`, `StreamInfo`, `Groups`, `Consumers`). Decode entry fields with `msg.GetField[T](name)` or `msg.GetFieldJSON[T](name)`.

## Source map

| Area | Start here |
| --- | --- |
| Commands | `cmd_*.go` for builders by family, `cmd.go` for shared builders, execution, typed results, and session/routing metadata |
| Connections | `conn.go` for dialing and wire I/O, `pool.go` for borrowing and returning connections |
| Cluster | `cluster.go` for node pools and slot hashing, `cluster_topology.go` for discovery, `cluster_conn.go` for routing and binding, `cluster_retry.go` for retries |
| RESP and replies | `resp.go` for RESP2/RESP3 parsing and frame storage, `value.go` for reply views, `result.go` and `tuple.go` for typed conversion |
| Stateful APIs | `pipe.go`, `transaction.go`, `script.go`, `pubsub.go`, and `stream.go` |

## Implementation checks

- For builder changes, check argument order in direct execution and pipelines, the typed decoder, and cluster key positions where relevant. Builders copy argument slices shallowly. Keep mutable arguments stable during execution.
- Keep string lists typed through encoding. Use `newKeyCmd` for a single key and `newKeyStrCmd` for a key plus string arguments. Check `BenchmarkHotCommands` and `BenchmarkPipeBuild` for allocation changes.
- For decoder changes, check RESP2 and RESP3 reply shapes and preserve the distinction between null replies and empty collections.
- `Value` shares read-only reply bytes. A standalone bulk value may contain only the payload. Use `Value.appendTo` to reconstruct its RESP frame. Keep pooled storage separate from returned views.

## Verification

- Command builder tests use a mock server in `test/cmd_build_test.go`. Run `go test ./test -run '^TestCommandBuilder'`.
- White-box tests live in `test/redix/`. Run `go test ./test -run '^TestWhitebox$'` to compile them alongside the production package through a Go overlay.
- Use Redis for local verification. Run `go test -race ./...` with `redis-server` on `PATH` to match CI. See the [README test section](README.md#tests) for integration tests that use an authenticated server.
