# redix AI guide

`github.com/lee-ext/redix` is a Go 1.27+ Redis and Valkey client for standalone and cluster deployments. See [README.md](README.md) for examples.

## Connections and commands

- Create a shared `*Pool` with `redix.DialPool(addr, opts...)` (or `DialPoolWithCtx`) or a shared `*Cluster` with `redix.DialCluster(addrs, opts...)` (or `DialClusterWithCtx`). Close the client on shutdown.
- `Executor` accepts a pool, cluster, or borrowed `Conn`. Use `Exec(pool)` or `ExecWithCtx(ctx, cluster)` for independent commands. The client borrows and returns a connection per execution.
- Use `redix.Tx.Batch(cmds...).Exec(pool)` or `ExecWithCtx(ctx, cluster)` for a fixed transaction. The batch adds MULTI and EXEC and returns the EXEC reply as a `BaseRes`. For WATCH, use the same borrowed connection for WATCH and the batch.
- Borrow a `Conn` for manual transactions, pipelines, subscriptions, Stream receivers, or session state. Use `GetConn()` or `GetConnWithCtx(ctx)` on either a pool or a cluster. Check the error and close with `defer conn.CloseQuiet()` (or check `conn.Close()`, which implements `io.Closer`).
- Connections default to RESP3. Use `redix.WithProtocol(redix.RESP2)` to select RESP2.
- Configure pools and clusters via `redix.Option` values (`WithMaxActive`, `WithMaxIdle`, `WithIdleTimeout`, `WithReadTimeout`, `WithWriteTimeout`, `WithTLSConfig`, `WithPoolWaitTime`, `WithRefreshInterval`, `WithBufferSize`, etc.). Bound waiting with context deadlines.
- Build a command with `redix.Cmd`, then call `Exec(conn)` or `ExecWithCtx(ctx, conn)`. Read-only decoders use value receivers, so you can chain `.Get[T]()`, `.GetJSON[T](opts...)`, `.MGet[T]()`, `.GetMap[K, V]()`, or `.Err()` directly. Assign the result to a variable only when calling `Take[T]()` or decoding multiple times.
- `RedisType` includes `int`, `int32`, `int64`, `uint`, `uint32`, `uint64`, `float64`, `bool`, `string`, `[]byte`, `GeoPos`, and `Value`.
- Use `redix.JSON(v, opts...)` to marshal Go values with `encoding/json/v2` for any command argument, and `GetJSON[T](opts...)` / `MGetJSON[T](opts...)` / `PubSubMsg.GetJSON[T](opts...)` / `StreamMsg.GetFieldJSON[T](name, opts...)` to decode JSON replies.
- Use `result.Err()` for execution errors. Read-only decoders can be called repeatedly, including after conversion errors. Check the presence flag from `Get[T]()` for null. Use `MGet[T]()` for arrays, `GetT2` through `GetT8` for tuples, `MGetT2` through `MGetT8` for nested rows (returning parallel slices `([]T*, [][N]bool, error)`), `MGetT2Flat` through `MGetT8Flat` for flat rows, and `GetMap` or `GetMapFlat` for maps.
- Use `redix.Value` for a nested field and reuse the same decoders on it. For `ZSCAN`, call `page, _, err := redix.Cmd.ZScan("rank", cursor).Exec(conn).GetT2[uint64, redix.Value]()`, then `members, _, err := page.V1.MGetT2Flat[string, float64]()`. Continue with `page.V0` until it is zero.
- `Get[string]()` and `Get[[]byte]()` copy. `Take[string]()` and `Take[[]byte]()` consume the result or value even on error and can transfer bulk data without copying. Take requires exclusive ownership, including all parent views and aliases.
- Stream a single bulk string with `n, present, err := redix.Cmd.Get(key).WriteTo(ex, w)` or `WriteToWithCtx(ctx, ex, w)`. Check `err` first, as `n` includes partial writes.
- Use `redix.Iter.Scan` / `HScan[V]` / `SScan[T]` / `ZScan[T]` (and their `WithCtx` variants) for `iter.Seq2` range iteration over `SCAN`-family commands.
- Use `redix.Pipe.Batch(cmds...).Exec(pool)` (or `ExecWithCtx`) to run a pipeline and collect `[]BaseRes`, or `.Send(conn)` to stream replies on a borrowed connection.
- Create a Lua script with `script := redix.Script.Lua(source, keyCount)`. Use `script.Eval(keysAndArgs...)` for EVAL, `script.Load()` for SCRIPT LOAD, and `script.EvalSHA(keysAndArgs...)` for EVALSHA. Each supports `Exec(pool)`, `redix.Pipe.Batch`, and `redix.Tx.Batch`. For direct execution, `script.EvalSHA(keysAndArgs...).Fallback().Exec(pool)` retries with EVAL once on NOSCRIPT.
- A cluster connection selects a node on first use. Call `conn.Bind(keys...)` before a pipeline or manual transaction when the keys determine the node. `Tx.Batch` selects a node from the queued commands. All transaction keys must share a slot.
- Debug events follow `slog.Default()`. Check `debugLogger(ctx)` before building fields and omit command data and credentials.
- Cleanup and background errors default to `slog.Error`. Use `redix.SetErrHandler(fn)` to replace global reporting or pass `nil` to disable it. Never report errors already returned to the caller.

## Pub/Sub and Streams

- Use `redix.PubSub.SubscribeWithCtx(ctx, conn, channels...)` on a dedicated connection. The receiver returns `PubSubMsg`, `PubSubAck`, or `PubSubPong`. Use `msg.Get[T]()` for repeated reads or `msg.Take[string]()` and `msg.Take[[]byte]()` for exclusive ownership. Publish from a separate connection.
- Use `redix.Stream.ReadWithCtx(ctx, conn, count, block, cursors...)` or `Stream.ReadGroup` to create a stateful consumer receiver. Call `Receive()` to read and advance its cursors. `SetBlock` controls the server wait time for the next read.
- All stateless stream commands live under `redix.Cmd.X*` (supporting `Pipe.Batch` and `Tx.Batch`), with structured decoders on their results (`Msgs`, `Batches`, `Summary`, `Entries`, `AutoClaim`, `AutoClaimIDs`, `StreamInfo`, `Groups`, `Consumers`). Decode entry fields with `msg.GetField[T](name)` or `msg.GetFieldJSON[T](name)`.

## Source map

| Area | Start here |
| --- | --- |
| Commands | `cmd_*.go` for builders by family, `cmd_base.go` for shared builders and typed results, `cmd.go` for command encoding inputs, `cmd_info.go` for session and routing metadata |
| Connections | `conn.go` for dialing and wire I/O, `pool.go` for borrowing and returning connections |
| Cluster | `cluster.go` for node pools, `cluster_topology.go` for discovery, `cluster_slot.go` for hashing, `cluster_conn.go` for routing and binding, `cluster_retry.go` for retries |
| RESP and replies | `resp2.go` and `resp3.go` for parsing, `resp_frame.go` for frame storage, `value.go` for reply views, `result.go` and `tuple.go` for typed conversion |
| Stateful APIs | `pipe.go`, `tx.go`, `script.go`, `pubsub.go`, and `stream.go` |

## Implementation checks

- For builder changes, check argument order in direct execution and pipelines, the typed decoder, and cluster key positions where relevant. Builders copy argument slices shallowly. Keep mutable arguments stable during execution.
- Keep string lists typed through encoding. Use `newKeyCmd` for a single key and `newKeyStrCmd` for a key plus string arguments. Check `BenchmarkHotCommands` and `BenchmarkPipeBuild` for allocation changes.
- For decoder changes, check RESP2 and RESP3 reply shapes and preserve the distinction between null replies and empty collections.
- `Value` shares read-only reply bytes. A standalone bulk value may contain only the payload. Use `Value.appendTo` to reconstruct its RESP frame. Keep pooled storage separate from returned views.

## Verification

- Command builder tests use a mock server in `test/cmd_build_test.go`. Run `go test ./test -run '^TestCommandBuilder'`.
- White-box tests live in `test/redix/`. Run `go test ./test -run '^TestWhitebox$'` to compile them alongside the production package through a Go overlay.
- Use Redis for local verification. Run `go test -race ./...` with `redis-server` on `PATH` to match CI. See the [README test section](README.md#tests) for integration tests that use an authenticated server.
