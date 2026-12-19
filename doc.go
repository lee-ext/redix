// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

// Package redix provides typed Redis and Valkey queries, encoding/json/v2
// codecs, pooling, and cluster support. Create a shared client with DialPool
// or DialCluster using redix.Option values. Pass it to Exec or ExecWithCtx for
// independent commands. Borrow a Conn with GetConn or GetConnWithCtx for WATCH,
// a manual transaction, a pipeline or a subscription and close it after use.
//
// # Commands and pipelines
//
// Cmd.Raw prepares a command whose Exec method returns a BaseRes. Convert its
// reply with Get, MGet, GetJSON, MGetJSON, GetStruct (experimental, RESP3),
// GetMap, or a tuple method. All read-only decoders use value receivers and can
// be chained directly after Exec or ExecWithCtx.
//
//	value, present, err := Cmd.Get("user:42:name").Exec(pool).Get[string]()
//
// Read-only decoders can run repeatedly and concurrently, even after a conversion
// error. Get[string] and Get[[]byte] copy the data. Get[Value] returns a read-only
// view for nested decoding. Take[string] and Take[[]byte] require exclusive
// ownership on an addressable variable and consume the result even on error.
//
// Use Pipe.Batch to send and flush a batch, then receive each reply in order.
// Use Tx.Batch for a MULTI/EXEC transaction on one connection.
//
//	values, present, err := Tx.Batch(Cmd.Incr("count"), Cmd.Expire("count", 60)).Exec(pool).MGet[int64]()
//
// # Pub/Sub and Streams
//
// Acquire a Conn with GetConn and pass it to PubSub.Subscribe or Stream.Read.
// The returned receiver borrows the connection. Publish from a separate Conn.
//
// # Errors and metrics
//
// Redis errors are returned as Error. Conn.Err reports connection failures,
// and Pool.Stats and Cluster.Stats report pool usage.
package redix
