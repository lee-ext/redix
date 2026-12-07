# redix

Go 1.27+ Redis and Valkey client for standalone and cluster deployments. Applications import `github.com/lee-ext/redix`.

## Connections and commands

- Use `redix.DialPool("tcp", addr, opts...)` for standalone pooling and `redix.DialCluster(addrs, opts...)` for a cluster. Use `pool.GetConn()` or `pool.GetConnWithCtx(ctx)` to borrow from a pool and `cluster.GetConn(ctx)` to acquire a cluster connection. Close the returned `Conn` after use.
- Connections default to RESP3. Use `redix.DialProtocol(redix.RESP2)` to select RESP2.
- Build a command with `redix.Cmd`, then call `Exec(conn)` or `ExecWithCtx(ctx, conn)` and assign the returned value to a variable. For example, `redix.Cmd.Set(key, value).NX().PX(10_000).Exec(conn)` returns a `OneRes`. Use `redix.Cmd.Raw(cmd, args...).Exec(conn)` for the full `BaseRes` API.
- Keep a single variable for each command result and pass its address if needed. Use each result from one goroutine at a time. A subsequent decode returns `ErrResultRead`. Check the presence flag from `Get[T]()` for a null reply. Use `MGet[T]()` for arrays, `GetT2` through `GetT8` for tuples, `MGetTN` or `MGetTNFlat` for rows, and `GetMap` or `GetMapFlat` for maps.
- Use `redix.Pipe.Batch(cmds...).Send(conn)` and read each reply with the returned receiver. Create Lua scripts with `redix.Script.Lua(source, keyCount)` and execute them with `redix.Cmd.Eval(script, keysAndArgs...).Exec(conn)`.
- A cluster connection selects a node on first use. Call `conn.Bind(keys...)` before a pipeline or transaction when the keys determine the node. Multi-key commands require keys in the same slot.

## Pub/Sub and Streams

- Use `redix.PubSub.SubscribeWithCtx(ctx, conn, channels...)` on a dedicated connection. The receiver returns `PubSubMsg`, `Subscribe`, or `PubSubPong`. Publish from a separate connection.
- Use `redix.Stream.ReadWithCtx(ctx, conn, count, block, cursors...)` or `Stream.ReadGroup` to create a receiver. Call `Receive()` to read and advance its cursors. `SetBlock` controls the server wait time for the next read. Acknowledge group messages with `Stream.Ack`.
- Stream metadata and management methods accept the connection and context directly. Decode entry fields with `msg.GetField[T](name)`.

See [README.md](README.md) for examples and [ROADMAP.md](ROADMAP.md) for pending work. Run local tests in Docker with Valkey. Make `valkey-server` available as `redis-server` for the test fixtures and run `go test -race ./...`.
