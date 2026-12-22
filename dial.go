package redix

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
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
	waitSet         bool
	idleTimeout     time.Duration
	idleTimeoutSet  bool
	maxConnLifetime time.Duration
	maxRetries      int
	maxRetriesSet   bool
	testOnBorrow    func(ctx context.Context, c Conn, lastUsed time.Time) error
	hooks           []Hook
	log             _ClientLog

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

// WithMaxActive sets the active connection limit on each pool, including cluster
// node pools. Defaults to min(16 * GOMAXPROCS, 128). Pass 0 for unlimited
// connections. Negative limits are invalid.
func WithMaxActive(n int) Option {
	return Option{func(o *_Options) {
		o.maxActive, o.maxActiveSet = n, true
	}}
}

// WithWait controls whether pool acquisition waits when MaxActive is reached.
// Defaults to true, waiting up to WithPoolWaitTime (default: ConnectTimeout)
// when the caller's context has no deadline. Pass false to return
// ErrPoolExhausted immediately.
func WithWait(wait bool) Option {
	return Option{func(o *_Options) {
		o.wait, o.waitSet = wait, true
	}}
}

// WithMaxRetries sets how many times a Pool or Cluster retries a standalone
// command after a transient network or stale-connection error. Defaults to 1.
// Pass 0 to disable retries. Negative values are invalid.
func WithMaxRetries(n int) Option {
	return Option{func(o *_Options) {
		o.maxRetries, o.maxRetriesSet = n, true
	}}
}

// WithErrHandler sets a client-level handler for cleanup and background errors
// that cannot be returned to the caller. By default, errors are logged with the
// client's logger (or slog.Default()). Pass nil to disable error reporting.
//
// The handler runs synchronously and may be called concurrently. Return promptly
// and avoid calling back into the same connection, pool, or cluster.
func WithErrHandler(handler func(error)) Option {
	return Option{func(o *_Options) {
		o.log.errHandler, o.log.errHandlerSet = handler, true
	}}
}

// WithLogger sets the slog.Logger used for debug events and default background
// error logging on this Pool or Cluster. A nil logger falls back to slog.Default().
func WithLogger(logger *slog.Logger) Option {
	return Option{func(o *_Options) {
		o.log.logger = logger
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

// WithPoolWaitTime bounds each pool acquisition in a Pool or Cluster when
// waiting for an active connection slot. In a Pool, when zero and WithWait is
// true, it defaults to ConnectTimeout if the caller's context has no deadline.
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

// WithAuth specifies the authentication username and password.
// Pass an empty username for password-only authentication.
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

type _TLSTimeoutErr struct{}

func (_TLSTimeoutErr) Timeout() bool { return true }
func (_TLSTimeoutErr) Error() string { return "TLS handshake timeout" }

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

func (o _Options) dial(ctx context.Context, address string) (_ConnWithCtx, error) {
	if o.maxActive < 0 {
		return nil, errors.New("redix: negative pool limit")
	}
	if o.maxRetries < 0 {
		return nil, errors.New("redix: negative max retries")
	}
	if o.readBufferSize < 0 || o.writeBufferSize < 0 {
		return nil, errors.New("redix: negative buffer size")
	}
	if o.protocol != RESP2 && o.protocol != RESP3 {
		return nil, fmt.Errorf("redix: invalid RESP version %d", o.protocol)
	}
	if o.dialFunc == nil {
		o.dialFunc = o.dialer.DialContext
	}

	netConn, err := o.dialFunc(ctx, o.network, address)
	if err != nil {
		return nil, err
	}

	if o.tlsConfig != nil {
		tlsConfig := o.tlsConfig.Clone()
		if tlsConfig.ServerName == "" {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				o.log.reportErr(netConn.Close())
				return nil, err
			}
			tlsConfig.ServerName = host
		}

		tlsConn := tls.Client(netConn, tlsConfig)
		handshakeCtx := ctx
		if d := o.tlsHandshakeTimeout; d != 0 {
			var cancel context.CancelFunc
			handshakeCtx, cancel = context.WithTimeoutCause(ctx, d, _TLSTimeoutErr{})
			defer cancel()
		}
		if err := tlsConn.HandshakeContext(handshakeCtx); err != nil {
			o.log.reportErr(netConn.Close())
			if context.Cause(handshakeCtx) == (_TLSTimeoutErr{}) {
				return nil, _TLSTimeoutErr{}
			}
			return nil, err
		}

		netConn = tlsConn
	}

	c := newConnWithBuffers(netConn, o.protocol, o.readTimeout, o.writeTimeout, o.readBufferSize, o.writeBufferSize)
	c.log = o.log

	if o.protocol == RESP3 {
		if err := c.hello(ctx, o.username, o.password, o.clientName); err != nil {
			return nil, c.fatal(err)
		}
	} else {
		if o.password != "" {
			authArgs := make([]any, 0, 2)
			if o.username != "" {
				authArgs = append(authArgs, o.username)
			}
			authArgs = append(authArgs, o.password)
			if _, err := c.DoWithCtx(ctx, "AUTH", authArgs...); err != nil {
				return nil, c.fatal(err)
			}
		}
		if o.clientName != "" {
			if _, err := c.DoWithCtx(ctx, "CLIENT", "SETNAME", o.clientName); err != nil {
				return nil, c.fatal(err)
			}
		}
	}

	if o.db != 0 {
		if _, err := c.DoWithCtx(ctx, "SELECT", o.db); err != nil {
			return nil, c.fatal(err)
		}
	}

	if log := o.log.debugLogger(ctx); log != nil {
		log.DebugContext(ctx, "redix: conn opened", "addr", address)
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
