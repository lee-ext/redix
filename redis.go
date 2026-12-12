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

package redix

import (
	"context"
	"errors"
	"time"
)

// Error represents an error returned in a command reply.
type Error string

func (err Error) Error() string { return string(err) }

func isServerError(err error) bool {
	var serverErr Error
	return errors.As(err, &serverErr)
}

// connWithCtx represents a physical connection held by a pool.
type connWithCtx interface {
	// Close closes the connection.
	Close() error

	// Err returns a non-nil value when the connection is not usable.
	Err() error

	// Do sends a command to the server and returns the received reply.
	// This function will use the timeout which was set when the connection is created
	Do(cmd string, args ...any) (reply Value, err error)

	// Send writes the command to the client's output buffer.
	Send(cmd string, args ...any) error

	// Flush flushes the output buffer to the Redis server.
	Flush() error

	// Receive receives a single reply from the Redis server
	Receive() (reply Value, err error)

	// DoCtx executes a command with cancellation.
	DoCtx(ctx context.Context, cmd string, args ...any) (reply Value, err error)

	// ReceiveCtx reads a reply with cancellation.
	ReceiveCtx(ctx context.Context) (reply Value, err error)
}

var _ErrNoConn = errors.New("redix: no connection")

type connWriterWithCtx interface {
	sendWithCtx(context.Context, string, ...any) error
	flushWithCtx(context.Context) error
}

func sendConn(c connWithCtx, ctx context.Context, cmd string, args ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if writer, ok := c.(connWriterWithCtx); ok && ctx.Done() != nil {
		return writer.sendWithCtx(ctx, cmd, args...)
	}
	return c.Send(cmd, args...)
}

func flushConn(c connWithCtx, ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if writer, ok := c.(connWriterWithCtx); ok && ctx.Done() != nil {
		return writer.flushWithCtx(ctx)
	}
	return c.Flush()
}

func baseCtx() context.Context {
	return context.Background()
}

func receiveConn(c connWithCtx, ctx context.Context) (Value, error) {
	if ctx == nil || ctx == baseCtx() {
		return c.Receive()
	}
	if err := ctx.Err(); err != nil {
		return Value{}, err
	}
	return c.ReceiveCtx(ctx)
}

// Argument is the interface implemented by an object which wants to control how
// the object is converted to Redis bulk strings.
type Argument interface {
	// RedisArg returns a value to be encoded as a bulk string per the
	// conversions listed in the section 'Executing Commands'.
	// Implementations should typically return a []byte or string.
	RedisArg() any
}

// SlowLog represents a redis SlowLog
type SlowLog struct {
	// ID is a unique progressive identifier for every slow log entry.
	ID int64

	// Time is the unix timestamp at which the logged command was processed.
	Time time.Time

	// ExecutationTime is the amount of time needed for the command execution.
	ExecutionTime time.Duration

	// Args is the command name and arguments
	Args []string

	// ClientAddr is the client IP address (4.0 only).
	ClientAddr string

	// ClientName is the name set via the CLIENT SETNAME command (4.0 only).
	ClientName string
}

// Latency represents a redis LATENCY LATEST.
type Latency struct {
	// Name of the latest latency spike event.
	Name string

	// Time of the latest latency spike for the event.
	Time time.Time

	// Latest is the latest recorded latency for the named event.
	Latest time.Duration

	// Max is the maximum latency for the named event.
	Max time.Duration
}

// LatencyHistory represents a redis LATENCY HISTORY.
type LatencyHistory struct {
	// Time is the unix timestamp at which the event was processed.
	Time time.Time

	// ExecutationTime is the amount of time needed for the command execution.
	ExecutionTime time.Duration
}
