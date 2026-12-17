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
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"time"
)

// Option configures a Pool or Cluster created by DialPool or DialCluster.
type Option struct {
	f func(*_Options)
}

// Protocol is the Redis wire protocol version.
type Protocol uint8

const (
	RESP2 Protocol = 2
	RESP3 Protocol = 3
)

type _Options struct {
	network             string
	protocol            Protocol
	readTimeout         time.Duration
	writeTimeout        time.Duration
	readBufferSize      int
	writeBufferSize     int
	tlsHandshakeTimeout time.Duration
	dialer              *net.Dialer
	dialFunc            func(ctx context.Context, network, addr string) (net.Conn, error)
	db                  int
	username            string
	password            string
	clientName          string
	tlsConfig           *tls.Config

	// Pool options
	maxIdle         int
	maxIdleSet      bool
	maxActive       int
	maxActiveSet    bool
	wait            bool
	idleTimeout     time.Duration
	idleTimeoutSet  bool
	maxConnLifetime time.Duration
	testOnBorrow    func(ctx context.Context, c Conn, lastUsed time.Time) error
	hooks           []Hook

	// Cluster options
	createPool      func(address string, options ...Option) (*Pool, error)
	poolWaitTime    time.Duration
	refreshInterval time.Duration
	layoutRefresh   func(old, new [HashSlots][]string)
}

// WithNetwork sets the network type for DialPool (default "tcp").
func WithNetwork(network string) Option {
	return Option{func(o *_Options) {
		o.network = network
	}}
}

// WithMaxActive sets the active connection limit and wait behavior on each pool,
// including cluster node pools. Defaults to min(16 * GOMAXPROCS, 128) with
// wait=false. Pass 0 for unlimited connections. Negative limits are invalid.
// When the pool is full, wait=false returns ErrPoolExhausted. With wait=true,
// use a context deadline to bound the wait time.
func WithMaxActive(maxActive int, wait bool) Option {
	return Option{func(o *_Options) {
		o.maxActive, o.maxActiveSet, o.wait = maxActive, true, wait
	}}
}

// WithMaxIdle sets the maximum number of idle connections retained per pool.
// Defaults to min(4 * GOMAXPROCS, 32).
func WithMaxIdle(n int) Option {
	return Option{func(o *_Options) {
		o.maxIdle, o.maxIdleSet = n, true
	}}
}

// WithIdleTimeout closes connections after remaining idle for d. Zero disables
// idle expiration. Defaults to 1 minute.
func WithIdleTimeout(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.idleTimeout, o.idleTimeoutSet = d, true
	}}
}

// WithMaxConnLifetime closes connections older than d. Zero disables age-based
// expiration.
func WithMaxConnLifetime(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.maxConnLifetime = d
	}}
}

// WithTestOnBorrow checks the health of an idle connection before reuse.
// Returning a non-nil error discards the connection. Do not retain or close c.
func WithTestOnBorrow(fn func(ctx context.Context, c Conn, lastUsed time.Time) error) Option {
	return Option{func(o *_Options) {
		o.testOnBorrow = fn
	}}
}

// WithCreatePool customizes per-node pool creation in a Cluster.
func WithCreatePool(fn func(address string, options ...Option) (*Pool, error)) Option {
	return Option{func(o *_Options) {
		o.createPool = fn
	}}
}

// WithPoolWaitTime bounds each node pool acquisition in a Cluster, including
// background topology refreshes.
func WithPoolWaitTime(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.poolWaitTime = d
	}}
}

// WithRefreshInterval enables periodic background cluster topology refreshes
// every d. Zero disables periodic refreshes. Negative values are invalid.
func WithRefreshInterval(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.refreshInterval = d
	}}
}

// WithLayoutRefresh is called after each successful Cluster topology refresh.
func WithLayoutRefresh(fn func(old, new [HashSlots][]string)) Option {
	return Option{func(o *_Options) {
		o.layoutRefresh = fn
	}}
}

// WithProtocol selects the protocol version. The default is RESP3.
// RESP3 is negotiated with HELLO 3 when the connection opens.
func WithProtocol(protocol Protocol) Option {
	return Option{func(o *_Options) {
		o.protocol = protocol
	}}
}

// WithTLSHandshakeTimeout limits a TLS handshake to d. Zero uses only the
// caller's context. The default is 10 seconds.
func WithTLSHandshakeTimeout(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.tlsHandshakeTimeout = d
	}}
}

// WithReadTimeout specifies the timeout for reading a single command reply.
// Defaults to 3 seconds. Pass 0 to disable read timeouts (e.g. for Pub/Sub or blocking reads).
func WithReadTimeout(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.readTimeout = d
	}}
}

// WithWriteTimeout specifies the timeout for writing a single command.
// Defaults to 3 seconds. Pass 0 to disable write timeouts.
func WithWriteTimeout(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.writeTimeout = d
	}}
}

// WithBufferSize sets the per-connection bufio reader and writer buffer sizes
// in bytes. Zero keeps Go's default (4 KiB). Negative values are invalid.
func WithBufferSize(readSize, writeSize int) Option {
	return Option{func(o *_Options) {
		o.readBufferSize, o.writeBufferSize = readSize, writeSize
	}}
}

// WithConnectTimeout sets the default dialer's connection timeout.
// The default is 5 seconds.
func WithConnectTimeout(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.dialer.Timeout = d
	}}
}

// WithKeepAlive sets the default dialer's TCP keep-alive period.
// The default is 5 minutes.
func WithKeepAlive(d time.Duration) Option {
	return Option{func(o *_Options) {
		o.dialer.KeepAlive = d
	}}
}

// WithDialFunc passes the caller's context to dial when opening connections.
// It overrides WithConnectTimeout and WithKeepAlive.
func WithDialFunc(dial func(ctx context.Context, network, addr string) (net.Conn, error)) Option {
	return Option{func(o *_Options) {
		o.dialFunc = dial
	}}
}

// WithDatabase specifies the database to select when dialing a connection.
func WithDatabase(db int) Option {
	return Option{func(o *_Options) {
		o.db = db
	}}
}

// WithPassword specifies the password to use when connecting to the server.
func WithPassword(password string) Option {
	return Option{func(o *_Options) {
		o.password = password
	}}
}

// WithUsername specifies the ACL username. WithPassword must also be set.
func WithUsername(username string) Option {
	return Option{func(o *_Options) {
		o.username = username
	}}
}

// WithAuth specifies the ACL username and password.
func WithAuth(username, password string) Option {
	return Option{func(o *_Options) {
		o.username, o.password = username, password
	}}
}

// WithClientName specifies the client name set on new connections.
func WithClientName(name string) Option {
	return Option{func(o *_Options) {
		o.clientName = name
	}}
}

// WithTLSConfig enables TLS using c. Passing a non-nil config automatically
// enables TLS; pass &tls.Config{} for default system roots.
func WithTLSConfig(c *tls.Config) Option {
	return Option{func(o *_Options) {
		o.tlsConfig = c
	}}
}

type _TLSHandshakeTimeoutError struct{}

func (_TLSHandshakeTimeoutError) Timeout() bool { return true }
func (_TLSHandshakeTimeoutError) Error() string { return "TLS handshake timeout" }

func buildOptions(options []Option) _Options {
	o := _Options{
		network:      "tcp",
		protocol:     RESP3,
		readTimeout:  3 * time.Second,
		writeTimeout: 3 * time.Second,
		dialer: &net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: time.Minute * 5,
		},
		tlsHandshakeTimeout: time.Second * 10,
	}
	for _, option := range options {
		if option.f != nil {
			option.f(&o)
		}
	}
	return o
}

func (do _Options) dial(ctx context.Context, address string) (_ConnWithCtx, error) {
	if do.maxActive < 0 {
		return nil, errors.New("redix: negative pool limit")
	}
	if do.readBufferSize < 0 || do.writeBufferSize < 0 {
		return nil, errors.New("redix: negative buffer size")
	}
	if do.protocol != RESP2 && do.protocol != RESP3 {
		return nil, fmt.Errorf("redix: invalid RESP version %d", do.protocol)
	}
	if do.dialFunc == nil {
		do.dialFunc = do.dialer.DialContext
	}

	netConn, err := do.dialFunc(ctx, do.network, address)
	if err != nil {
		return nil, err
	}

	if do.tlsConfig != nil {
		tlsConfig := do.tlsConfig.Clone()
		if tlsConfig.ServerName == "" {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				reportErr(netConn.Close())
				return nil, err
			}
			tlsConfig.ServerName = host
		}

		tlsConn := tls.Client(netConn, tlsConfig)
		handshakeCtx := ctx
		if d := do.tlsHandshakeTimeout; d != 0 {
			var cancel context.CancelFunc
			handshakeCtx, cancel = context.WithTimeoutCause(ctx, d, _TLSHandshakeTimeoutError{})
			defer cancel()
		}
		if err := tlsConn.HandshakeContext(handshakeCtx); err != nil {
			reportErr(netConn.Close())
			if context.Cause(handshakeCtx) == (_TLSHandshakeTimeoutError{}) {
				return nil, _TLSHandshakeTimeoutError{}
			}
			return nil, err
		}

		netConn = tlsConn
	}

	c := newConnWithBuffers(netConn, do.protocol, do.readTimeout, do.writeTimeout, do.readBufferSize, do.writeBufferSize)

	if do.protocol == RESP3 {
		if err := c.hello(ctx, do.username, do.password, do.clientName); err != nil {
			return nil, c.fatal(err)
		}
	} else {
		if do.password != "" {
			authArgs := make([]any, 0, 2)
			if do.username != "" {
				authArgs = append(authArgs, do.username)
			}
			authArgs = append(authArgs, do.password)
			if _, err := c.DoWithCtx(ctx, "AUTH", authArgs...); err != nil {
				return nil, c.fatal(err)
			}
		}
		if do.clientName != "" {
			if _, err := c.DoWithCtx(ctx, "CLIENT", "SETNAME", do.clientName); err != nil {
				return nil, c.fatal(err)
			}
		}
	}

	if do.db != 0 {
		if _, err := c.DoWithCtx(ctx, "SELECT", do.db); err != nil {
			return nil, c.fatal(err)
		}
	}

	if log := debugLogger(ctx); log != nil {
		log.DebugContext(ctx, "redix: connection opened", "addr", address)
	}
	return c, nil
}

func (c *_Conn) hello(ctx context.Context, username, password, clientName string) error {
	args := []any{3}
	if password != "" {
		if username == "" {
			username = "default"
		}
		args = append(args, "AUTH", username, password)
	}
	if clientName != "" {
		args = append(args, "SETNAME", clientName)
	}
	reply, err := c.DoWithCtx(ctx, "HELLO", args...)
	if err != nil {
		return err
	}
	if reply.Kind() != KindMap {
		return _ProtocolError("HELLO 3 did not return a map")
	}
	fields, err := reply.GetMap[string, Value]()
	if err != nil {
		return fmt.Errorf("redix: invalid HELLO 3 reply: %w", err)
	}
	version, err := fields["proto"].toInt64()
	if err != nil || version != int64(RESP3) {
		return _ProtocolError("HELLO did not negotiate RESP3")
	}
	return nil
}
