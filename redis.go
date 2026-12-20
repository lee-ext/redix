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
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
)

// Error represents an error returned in a command reply.
type Error string

func (err Error) Error() string { return string(err) }

func isServerError(err error) bool {
	var serverErr Error
	return errors.As(err, &serverErr)
}

// _ConnWithCtx represents a physical connection held by a pool.
type _ConnWithCtx interface {
	doCommand(context.Context, _Command) (Value, error)
	sendWithCtx(context.Context, _Command) error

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

	// DoWithCtx executes a command with cancellation.
	DoWithCtx(ctx context.Context, cmd string, args ...any) (reply Value, err error)

	// ReceiveWithCtx reads a reply with cancellation.
	ReceiveWithCtx(ctx context.Context) (reply Value, err error)
}

var (
	// ErrClosed reports that a Pool, Cluster, or Conn has been closed.
	ErrClosed = errors.New("redix: closed")
	// ErrNoConn reports a nil Executor or Conn.
	ErrNoConn = errors.New("redix: no connection")
	// ErrNeedsConn reports that a session-state command requires a borrowed Conn.
	ErrNeedsConn = errors.New("redix: command requires a borrowed connection")
	// ErrNoNodeForSlot reports that no cluster node is mapped to the target slot.
	ErrNoNodeForSlot = errors.New("redix: cluster no node for slot")
	// ErrNoClusterConn reports that no candidate cluster node could provide a connection.
	ErrNoClusterConn = errors.New("redix: cluster failed to get a connection")
)

type _ConnWriterWithCtx interface {
	sendWithCtx(context.Context, _Command) error
	flushWithCtx(context.Context) error
}

func flushConn(ctx context.Context, c _ConnWithCtx) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if writer, ok := c.(_ConnWriterWithCtx); ok && ctx.Done() != nil {
		return writer.flushWithCtx(ctx)
	}
	return c.Flush()
}

func baseCtx() context.Context {
	return context.Background()
}

func receiveConn(ctx context.Context, c _ConnWithCtx) (Value, error) {
	if ctx == nil || ctx == baseCtx() {
		return c.Receive()
	}
	if err := ctx.Err(); err != nil {
		return Value{}, err
	}
	return c.ReceiveWithCtx(ctx)
}

// Argument is implemented by values that customize how they are encoded as a
// Redis bulk string argument.
type Argument interface {
	// AppendRedisArg appends the bulk string bytes to dst and returns the
	// extended slice, or an error if encoding fails.
	AppendRedisArg(dst []byte) ([]byte, error)
}

type _JSONArg struct {
	value   any
	options []json.Options
}

func (a _JSONArg) AppendRedisArg(dst []byte) ([]byte, error) {
	buf := bytes.NewBuffer(dst)
	if err := json.MarshalWrite(buf, a.value, a.options...); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// JSON wraps a Go value for encoding as a JSON bulk string using encoding/json/v2.
// Pass it anywhere a command accepts a value argument, such as Cmd.Set, Cmd.HSet,
// PubSub.Publish, or Cmd.JSONSet.
func JSON(value any, options ...json.Options) Argument {
	return _JSONArg{value: value, options: options}
}

// _ClientLog holds per-client logger and error handler configuration.
type _ClientLog struct {
	logger        *slog.Logger
	errHandler    func(error)
	errHandlerSet bool
}

// Check before building fields. The handler can change levels at runtime.
func (l _ClientLog) debugLogger(ctx context.Context) *slog.Logger {
	logger := l.logger
	if logger == nil {
		logger = slog.Default()
	}
	if logger.Enabled(ctx, slog.LevelDebug) {
		return logger
	}
	return nil
}

func (l _ClientLog) debugDiscard(ctx context.Context, addr, reason string) {
	if log := l.debugLogger(ctx); log != nil {
		if addr != "" {
			log.DebugContext(ctx, "redix: conn discarded", "addr", addr, "reason", reason)
		} else {
			log.DebugContext(ctx, "redix: conn discarded", "reason", reason)
		}
	}
}

func (l _ClientLog) reportErr(err error) {
	if err == nil {
		return
	}
	if l.errHandlerSet {
		if l.errHandler != nil {
			l.errHandler(err)
		}
		return
	}
	logger := l.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error("redix: error", "err", err)
}
