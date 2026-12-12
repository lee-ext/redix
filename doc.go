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

// Package redix provides typed Redis and Valkey queries, pooling, and cluster
// support. Use Dial for a direct query connection, DialPool for standalone
// pooling, or DialCluster to discover cluster nodes. Close borrowed connections
// after use. Use one connection per goroutine for concurrent queries.
//
// # Commands and pipelines
//
// Cmd.Raw prepares a command whose Exec method returns a BaseRes. Convert its reply with
// Get, MGet, GetMap, GetMapFlat, or a tuple method. Use BaseRes.Err to check a
// write command's error.
//
//	result := Cmd.Get("user:42:name").Exec(conn)
//	value, present, err := result.Get[string]()
//
// Each result can be decoded once. Get[string] and Get[[]byte] copy the data.
// Take[string] and Take[[]byte] transfer a bulk string when possible.
// Use Get[Value] for a read-only view that supports repeated, nested decoding.
//
// Use Pipe.Batch to send and flush a batch, then receive each reply in order.
//
// # Pub/Sub and Streams
//
// Acquire a Conn with GetConn and pass it to PubSub.Subscribe or Stream.Read.
// The returned receiver borrows the connection. Publish from a separate Conn.
//
// // # Errors and metrics
//
// Redis errors are returned as Error. Conn.Err reports connection failures,
// and Pool.Stats and Cluster.Stats report pool usage.
package redix
