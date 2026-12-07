# redix repository guide

`github.com/lee-ext/redix` is a Go 1.27+ Redis and Valkey client for standalone and cluster deployments. See [AGENT.md](AGENT.md) for a compact API guide and [README.md](README.md) for examples.

## Source map

| Area | Start here |
| --- | --- |
| Command builders and execution | `cmd_*.go` for builders by command family, `cmd_base.go` for shared builders and typed results, `cmd.go` for `Cmd.Raw` |
| Connections and pooling | `conn.go` for dialing and wire I/O, `pool.go` for borrowing and returning connections |
| Cluster | `cluster.go` for node pools, `cluster_topology.go` for discovery, `cluster_slot.go` for hashing, `cluster_conn.go` for routing and binding, `cluster_retry.go` for retries |
| RESP and reply conversion | `resp2.go`, `resp3.go`, and `resp_frame.go` for wire parsing, `value.go` for reply views, `result.go` and `tuple.go` for typed conversion |
| Stateful features | `pipe.go`, `script.go`, `pubsub.go`, and `stream.go` |

## Behavior to preserve

- Builders support direct execution and pipelines. When changing a builder, check argument order, the typed decoder, and cluster key positions where relevant. Argument slices are shallow copies. Keep mutable arguments stable during execution.
- RESP3 is the default. Check RESP2 and RESP3 reply shapes when changing decoders. Preserve the distinction between null replies and empty collections.
- Decode a result once and use it from one goroutine at a time. `Value` and `ArrayView` share read-only reply bytes. Keep pooled frame storage separate from returned views.
- Cluster connections bind to a node on first use. Use `Conn.Bind(keys...)` before a pipeline or transaction whose keys determine routing. Multi-key commands require a common slot.

## Verification

- Command builder tests using a mock server live in `test/cmd_build_test.go`. Run `go test ./test -run '^TestCommandBuilder'`.
- White-box tests live in `test/redix/`. Run `go test ./test -run '^TestWhitebox$'` to compile them with the production package through a Go overlay.
- Run `go test -race ./...` with `redis-server` on `PATH` for the CI test command. For integration tests that use an authenticated server at `127.0.0.1:6379`, set `REDIGOX_TEST_USERNAME` and `REDIGOX_TEST_PASSWORD` as described in the [README test section](README.md#tests).
