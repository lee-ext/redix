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
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Conn is a connection obtained from Dial, Pool, or Cluster.
// Close it after use. Use a dedicated connection for Pub/Sub or an active pipeline.
type Conn struct {
	conn connWithCtx
}

// Close closes or returns the underlying connection. A pooled connection
// may flush buffered commands and drain their replies before it is returned.
// Errors are logged through the handler configured by SetErrLog.
func (c Conn) Close() {
	closeConn(c.conn)
}

// Err reports why the underlying connection is unusable, or nil if it is healthy.
func (c Conn) Err() error {
	if c.conn == nil {
		return errNoConn
	}
	return c.conn.Err()
}

var errPubSubCmd = errors.New("redix: use PubSub for subscription commands")

func (c Conn) checkCmd(cmd string) error {
	if c.conn == nil {
		return errNoConn
	}
	// One subscription command can produce multiple replies and misalign the pipeline.
	switch strings.ToUpper(cmd) {
	case "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE":
		return errPubSubCmd
	}
	return nil
}

func (c Conn) exec(ctx context.Context, cmd string, args ...any) (Value, error) {
	if err := c.checkCmd(cmd); err != nil {
		return Value{}, err
	}
	if clustered, ok := c.conn.(*clusterConn); ok {
		return clustered.doQueryWithCtx(ctx, cmd, args...)
	}
	return doConn(c.conn, ctx, cmd, args...)
}

var errNotClusterConn = errors.New("redix: not a cluster connection")

// Bind selects the cluster node for keys in a pipeline or transaction.
func (c Conn) Bind(keys ...string) error {
	return c.BindWithCtx(baseCtx(), keys...)
}

// BindWithCtx selects the cluster node for keys using ctx while acquiring it.
func (c Conn) BindWithCtx(ctx context.Context, keys ...string) error {
	if clustered, ok := c.conn.(*clusterConn); ok {
		return clustered.bindKeys(ctx, keys...)
	}
	return errNotClusterConn
}

// ReadOnly opts into reading from a replica before binding a cluster connection.
func (c Conn) ReadOnly() error {
	if clustered, ok := c.conn.(*clusterConn); ok {
		return clustered.setReadOnly()
	}
	return errNotClusterConn
}

// Send writes a command to the connection's output buffer.
func (c Conn) Send(cmd string, args ...any) error {
	if err := c.checkCmd(cmd); err != nil {
		return err
	}
	return c.sendWithCtx(baseCtx(), cmd, args...)
}

func (c Conn) sendWithCtx(ctx context.Context, cmd string, args ...any) error {
	if c.conn == nil {
		return errNoConn
	}
	return sendConn(c.conn, ctx, cmd, args...)
}

// Flush sends buffered commands to the server.
func (c Conn) Flush() error {
	return c.flushWithCtx(baseCtx())
}

func (c Conn) flushWithCtx(ctx context.Context) error {
	if c.conn == nil {
		return errNoConn
	}
	return flushConn(c.conn, ctx)
}

// Receive reads the next reply and returns it for typed decoding.
func (c Conn) Receive() *BaseRes {
	return c.ReceiveWithCtx(baseCtx())
}

// ReceiveWithCtx reads one reply with cancellation.
func (c Conn) ReceiveWithCtx(ctx context.Context) *BaseRes {
	return receivedRes(c.receiveWithCtx(ctx))
}

func (c Conn) receiveWithCtx(ctx context.Context) (Value, error) {
	if c.conn == nil {
		return Value{}, errNoConn
	}
	return receiveConn(c.conn, ctx)
}

// conn is the low-level implementation of connection
type conn struct {
	protocol Protocol

	// Shared
	mu      sync.Mutex
	pending int
	err     error
	conn    net.Conn

	// Read
	readTimeout time.Duration
	br          *bufio.Reader

	// Write
	writeTimeout time.Duration
	bw           *bufio.Writer

	// Scratch space for formatting argument length.
	// '*' or '$', length, "\r\n"
	lenScratch [32]byte

	// Scratch space for formatting integers and floats.
	numScratch [40]byte
}

// DialOption specifies an option for dialing a Redis server.
type DialOption struct {
	f func(*dialOptions)
}

// Protocol is the Redis wire protocol version.
type Protocol uint8

const (
	RESP2 Protocol = 2
	RESP3 Protocol = 3
)

type dialOptions struct {
	protocol            Protocol
	readTimeout         time.Duration
	writeTimeout        time.Duration
	tlsHandshakeTimeout time.Duration
	dialer              *net.Dialer
	dialCtx             func(ctx context.Context, network, addr string) (net.Conn, error)
	db                  int
	username            string
	password            string
	clientName          string
	useTLS              bool
	skipVerify          bool
	tlsConfig           *tls.Config
}

// DialProtocol selects the protocol version. The default is RESP3.
// RESP3 is negotiated with HELLO 3 when the connection opens.
func DialProtocol(protocol Protocol) DialOption {
	return DialOption{func(do *dialOptions) {
		do.protocol = protocol
	}}
}

// DialTLSHandshakeTimeout limits a TLS handshake to d. Zero uses only the
// caller's context. The default is 10 seconds.
func DialTLSHandshakeTimeout(d time.Duration) DialOption {
	return DialOption{func(do *dialOptions) {
		do.tlsHandshakeTimeout = d
	}}
}

// DialReadTimeout specifies the timeout for reading a single command reply.
func DialReadTimeout(d time.Duration) DialOption {
	return DialOption{func(do *dialOptions) {
		do.readTimeout = d
	}}
}

// DialWriteTimeout specifies the timeout for writing a single command.
func DialWriteTimeout(d time.Duration) DialOption {
	return DialOption{func(do *dialOptions) {
		do.writeTimeout = d
	}}
}

// DialConnectTimeout specifies the timeout for connecting to the Redis server when
// no DialNetDial option is specified.
// If no DialConnectTimeout option is specified then the default is 30 seconds.
func DialConnectTimeout(d time.Duration) DialOption {
	return DialOption{func(do *dialOptions) {
		do.dialer.Timeout = d
	}}
}

// DialKeepAlive specifies the keep-alive period for TCP connections to the Redis server
// when no DialNetDial option is specified.
// If zero, keep-alives are not enabled. If no DialKeepAlive option is specified then
// the default of 5 minutes is used to ensure that half-closed TCP sessions are detected.
func DialKeepAlive(d time.Duration) DialOption {
	return DialOption{func(do *dialOptions) {
		do.dialer.KeepAlive = d
	}}
}

// DialNetDial specifies a custom dial function for creating TCP
// connections, otherwise a net.Dialer customized via the other options is used.
// DialNetDial overrides DialConnectTimeout and DialKeepAlive.
func DialNetDial(dial func(network, addr string) (net.Conn, error)) DialOption {
	return DialOption{func(do *dialOptions) {
		do.dialCtx = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dial(network, addr)
		}
	}}
}

// DialCtxFunc specifies a custom dial function with context for creating TCP
// connections, otherwise a net.Dialer customized via the other options is used.
// DialCtxFunc overrides DialConnectTimeout and DialKeepAlive.
func DialCtxFunc(f func(ctx context.Context, network, addr string) (net.Conn, error)) DialOption {
	return DialOption{func(do *dialOptions) {
		do.dialCtx = f
	}}
}

// DialDatabase specifies the database to select when dialing a connection.
func DialDatabase(db int) DialOption {
	return DialOption{func(do *dialOptions) {
		do.db = db
	}}
}

// DialPassword specifies the password to use when connecting to
// the Redis server.
func DialPassword(password string) DialOption {
	return DialOption{func(do *dialOptions) {
		do.password = password
	}}
}

// DialUsername specifies the username to use when connecting to
// the Redis server when Redis ACLs are used.
// A DialPassword must also be passed otherwise this option will have no effect.
func DialUsername(username string) DialOption {
	return DialOption{func(do *dialOptions) {
		do.username = username
	}}
}

// DialClientName specifies a client name to be used
// by the Redis server connection.
func DialClientName(name string) DialOption {
	return DialOption{func(do *dialOptions) {
		do.clientName = name
	}}
}

// DialTLSConfig specifies the config to use when a TLS connection is dialed.
// Has no effect when not dialing a TLS connection.
func DialTLSConfig(c *tls.Config) DialOption {
	return DialOption{func(do *dialOptions) {
		do.tlsConfig = c
	}}
}

// DialTLSSkipVerify disables server name verification when connecting over
// TLS. Has no effect when not dialing a TLS connection.
func DialTLSSkipVerify(skip bool) DialOption {
	return DialOption{func(do *dialOptions) {
		do.skipVerify = skip
	}}
}

// DialUseTLS specifies whether TLS should be used when connecting to the
// server. This option is ignore by DialURL.
func DialUseTLS(useTLS bool) DialOption {
	return DialOption{func(do *dialOptions) {
		do.useTLS = useTLS
	}}
}

// Dial connects to the Redis server at the given network and
// address using the specified options.
func Dial(network, address string, options ...DialOption) (Conn, error) {
	return DialCtx(baseCtx(), network, address, options...)
}

type tlsHandshakeTimeoutError struct{}

func (tlsHandshakeTimeoutError) Timeout() bool   { return true }
func (tlsHandshakeTimeoutError) Temporary() bool { return true }
func (tlsHandshakeTimeoutError) Error() string   { return "TLS handshake timeout" }

// DialCtx uses ctx while dialing.
func DialCtx(ctx context.Context, network, address string, options ...DialOption) (Conn, error) {
	c, err := dialCtx(ctx, network, address, options...)
	return Conn{conn: c}, err
}

func dialCtx(ctx context.Context, network, address string, options ...DialOption) (connWithCtx, error) {
	do := dialOptions{
		protocol: RESP3,
		dialer: &net.Dialer{
			Timeout:   time.Second * 30,
			KeepAlive: time.Minute * 5,
		},
		tlsHandshakeTimeout: time.Second * 10,
	}
	for _, option := range options {
		option.f(&do)
	}
	if do.protocol != RESP2 && do.protocol != RESP3 {
		return nil, fmt.Errorf("redix: invalid RESP version %d", do.protocol)
	}
	if do.dialCtx == nil {
		do.dialCtx = do.dialer.DialContext
	}

	netConn, err := do.dialCtx(ctx, network, address)
	if err != nil {
		return nil, err
	}

	if do.useTLS {
		var tlsConfig *tls.Config
		if do.tlsConfig == nil {
			tlsConfig = &tls.Config{InsecureSkipVerify: do.skipVerify}
		} else {
			tlsConfig = do.tlsConfig.Clone()
		}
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
			handshakeCtx, cancel = context.WithTimeoutCause(ctx, d, tlsHandshakeTimeoutError{})
			defer cancel()
		}
		if err := tlsConn.HandshakeContext(handshakeCtx); err != nil {
			reportErr(netConn.Close())
			if context.Cause(handshakeCtx) == (tlsHandshakeTimeoutError{}) {
				return nil, tlsHandshakeTimeoutError{}
			}
			return nil, err
		}

		netConn = tlsConn
	}

	c := newConn(netConn, do.protocol, do.readTimeout, do.writeTimeout)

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
			if _, err := c.DoCtx(ctx, "AUTH", authArgs...); err != nil {
				return nil, c.fatal(err)
			}
		}
		if do.clientName != "" {
			if _, err := c.DoCtx(ctx, "CLIENT", "SETNAME", do.clientName); err != nil {
				return nil, c.fatal(err)
			}
		}
	}

	if do.db != 0 {
		if _, err := c.DoCtx(ctx, "SELECT", do.db); err != nil {
			return nil, c.fatal(err)
		}
	}

	return c, nil
}

func (c *conn) hello(ctx context.Context, username, password, clientName string) error {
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
	reply, err := c.DoCtx(ctx, "HELLO", args...)
	if err != nil {
		return err
	}
	if reply.Kind() != KindMap {
		return protocolError("HELLO 3 did not return a map")
	}
	fields, err := receivedRes(reply, nil).GetMap[string, Value]()
	if err != nil {
		return fmt.Errorf("redix: invalid HELLO 3 reply: %w", err)
	}
	version, err := fields["proto"].toInt64()
	if err != nil || version != int64(RESP3) {
		return protocolError("HELLO did not negotiate RESP3")
	}
	return nil
}

var pathDBRegexp = regexp.MustCompile(`/(\d*)\z`)

// DialURL wraps DialURLCtx using context.Background.
func DialURL(rawurl string, options ...DialOption) (Conn, error) {
	return DialURLCtx(baseCtx(), rawurl, options...)
}

// DialURLCtx connects to a Redis server at the given URL using the Redis
// URI scheme. It uses ctx while dialing.
// URLs should follow the draft IANA specification for the
// scheme (https://www.iana.org/assignments/uri-schemes/prov/redis).
func DialURLCtx(ctx context.Context, rawurl string, options ...DialOption) (Conn, error) {
	c, err := dialURLCtx(ctx, rawurl, options...)
	return Conn{conn: c}, err
}

func dialURLCtx(ctx context.Context, rawurl string, options ...DialOption) (connWithCtx, error) {
	u, err := url.Parse(rawurl)
	if err != nil {
		return nil, err
	}

	switch u.Scheme {
	case "redis", "rediss", "valkey", "valkeys":
		// valid scheme
	default:
		return nil, fmt.Errorf("invalid redis URL scheme: %s", u.Scheme)
	}

	if u.Opaque != "" {
		return nil, fmt.Errorf("invalid redis URL, url is opaque: %s", rawurl)
	}

	// As per the IANA draft spec, the host defaults to localhost and
	// the port defaults to 6379.
	host, port := u.Hostname(), u.Port()
	if port == "" {
		port = "6379"
	}
	if host == "" {
		host = "localhost"
	}
	address := net.JoinHostPort(host, port)

	if u.User != nil {
		username := u.User.Username()
		if password, ok := u.User.Password(); ok {
			if username != "" {
				options = append(options, DialUsername(username))
			}
			options = append(options, DialPassword(password))
		} else if username != "" {
			// Match redis-cli when the URL supplies only a password.
			options = append(options, DialPassword(username))
		}
	}

	match := pathDBRegexp.FindStringSubmatch(u.Path)
	if len(match) == 2 {
		db := 0
		if len(match[1]) > 0 {
			db, err = strconv.Atoi(match[1])
			if err != nil {
				return nil, fmt.Errorf("invalid database: %s", u.Path[1:])
			}
		}
		if db != 0 {
			options = append(options, DialDatabase(db))
		}
	} else if u.Path != "" {
		return nil, fmt.Errorf("invalid database: %s", u.Path[1:])
	}

	options = append(options, DialUseTLS(u.Scheme == "rediss" || u.Scheme == "valkeys"))

	return dialCtx(ctx, "tcp", address, options...)
}

func newConn(netConn net.Conn, protocol Protocol, readTimeout, writeTimeout time.Duration) *conn {
	return &conn{
		protocol:     protocol,
		conn:         netConn,
		bw:           bufio.NewWriter(netConn),
		br:           bufio.NewReader(netConn),
		readTimeout:  readTimeout,
		writeTimeout: writeTimeout,
	}
}

func (c *conn) Close() error {
	c.mu.Lock()
	err := c.err
	if c.err == nil {
		c.err = errors.New("redix: closed")
		err = c.conn.Close()
	}
	c.mu.Unlock()
	return err
}

func (c *conn) fatal(err error) error {
	var closeErr error
	c.mu.Lock()
	if c.err == nil {
		c.err = err
		// Close connection to force errors on subsequent calls and to unblock
		// other reader or writer.
		closeErr = c.conn.Close()
	}
	c.mu.Unlock()
	reportErr(closeErr)
	return err
}

func (c *conn) Err() error {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	return err
}

func (c *conn) writeLen(prefix byte, n int) error {
	c.lenScratch[len(c.lenScratch)-1] = '\n'
	c.lenScratch[len(c.lenScratch)-2] = '\r'
	i := len(c.lenScratch) - 3
	for {
		c.lenScratch[i] = byte('0' + n%10)
		i -= 1
		n = n / 10
		if n == 0 {
			break
		}
	}
	c.lenScratch[i] = prefix
	_, err := c.bw.Write(c.lenScratch[i:])
	return err
}

func (c *conn) writeString(s string) error {
	if err := c.writeLen('$', len(s)); err != nil {
		return err
	}
	if _, err := c.bw.WriteString(s); err != nil {
		return err
	}
	_, err := c.bw.WriteString("\r\n")
	return err
}

func (c *conn) writeBytes(p []byte) error {
	if err := c.writeLen('$', len(p)); err != nil {
		return err
	}
	if _, err := c.bw.Write(p); err != nil {
		return err
	}
	_, err := c.bw.WriteString("\r\n")
	return err
}

func (c *conn) writeInt64(n int64) error {
	return c.writeBytes(strconv.AppendInt(c.numScratch[:0], n, 10))
}

func (c *conn) writeFloat64(n float64) error {
	return c.writeBytes(strconv.AppendFloat(c.numScratch[:0], n, 'g', -1, 64))
}

func (c *conn) writeCmd(cmd string, args []any) error {
	if err := c.writeLen('*', 1+len(args)); err != nil {
		return err
	}
	if err := c.writeString(cmd); err != nil {
		return err
	}
	for _, arg := range args {
		if err := c.writeArg(arg, true); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) writeArg(arg any, argumentTypeOK bool) (err error) {
	switch arg := arg.(type) {
	case string:
		return c.writeString(arg)
	case []byte:
		return c.writeBytes(arg)
	case int:
		return c.writeInt64(int64(arg))
	case int64:
		return c.writeInt64(arg)
	case uint64:
		return c.writeBytes(strconv.AppendUint(c.numScratch[:0], arg, 10))
	case float64:
		return c.writeFloat64(arg)
	case bool:
		if arg {
			return c.writeString("1")
		} else {
			return c.writeString("0")
		}
	case nil:
		return c.writeString("")
	case Argument:
		if argumentTypeOK {
			return c.writeArg(arg.RedisArg(), false)
		}
	}
	return c.writeBytes(fmt.Append(nil, arg))
}

func (c *conn) Send(cmd string, args ...any) error {
	c.mu.Lock()
	c.pending += 1
	c.mu.Unlock()
	if c.writeTimeout != 0 {
		if err := c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
			return c.fatal(err)
		}
	}
	if err := c.writeCmd(cmd, args); err != nil {
		return c.fatal(err)
	}
	return nil
}

func (c *conn) Flush() error {
	if c.writeTimeout != 0 {
		if err := c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
			return c.fatal(err)
		}
	}
	if err := c.bw.Flush(); err != nil {
		return c.fatal(err)
	}
	return nil
}

func (c *conn) sendWithCtx(ctx context.Context, cmd string, args ...any) error {
	return c.withCancel(ctx, func() error { return c.Send(cmd, args...) })
}

func (c *conn) flushWithCtx(ctx context.Context) error {
	return c.withCancel(ctx, c.Flush)
}

// withCancel interrupts socket I/O while keeping the operation in the
// caller's goroutine so it finishes using caller-owned data before returning.
func (c *conn) withCancel(ctx context.Context, run func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stopped := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(stopped)
		_ = c.fatal(ctx.Err())
	})
	err := run()
	if !stop() {
		<-stopped
		return ctx.Err()
	}
	return err
}

func (c *conn) Receive() (Value, error) {
	return c.receiveWithReadTimeout(c.readTimeout)
}

func (c *conn) readTimeoutFor(ctx context.Context) (time.Duration, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return c.readTimeout, nil
	}
	timeout := time.Until(deadline)
	if c.readTimeout != 0 && timeout >= c.readTimeout {
		return c.readTimeout, nil
	}
	if timeout <= 0 {
		return 0, context.DeadlineExceeded
	}
	return timeout, nil
}

func (c *conn) ReceiveCtx(ctx context.Context) (Value, error) {
	timeout, err := c.readTimeoutFor(ctx)
	if err != nil {
		return Value{}, c.fatal(err)
	}
	done := ctx.Done()
	if done == nil {
		return c.receiveWithReadTimeout(timeout)
	}
	endch := make(chan struct{})
	var r Value
	var e error
	go func() {
		defer close(endch)

		r, e = c.receiveWithReadTimeout(timeout)
	}()
	select {
	case <-done:
		return Value{}, c.fatal(ctx.Err())
	case <-endch:
		return r, e
	}
}

func (c *conn) setReadTimeout(timeout time.Duration) error {
	var deadline time.Time
	if timeout != 0 {
		deadline = time.Now().Add(timeout)
	}
	if err := c.conn.SetReadDeadline(deadline); err != nil {
		return c.fatal(err)
	}
	return nil
}

func (c *conn) receiveWithReadTimeout(timeout time.Duration) (reply Value, err error) {
	if err := c.setReadTimeout(timeout); err != nil {
		return Value{}, err
	}
	if reply, err = c.readValue(); err != nil {
		return Value{}, c.fatal(err)
	}
	// When using pub/sub, the number of receives can be greater than the
	// number of sends. To enable normal use of the connection after
	// unsubscribing from all channels, we do not decrement pending to a
	// negative value.
	//
	// The pending field is decremented after the reply is read to handle the
	// case where Receive is called before Send.
	c.mu.Lock()
	if c.pending > 0 && (c.protocol != RESP3 || reply.isCmdReply()) {
		c.pending -= 1
	}
	c.mu.Unlock()
	if err := reply.serverError(); err != nil {
		return Value{}, err
	}
	return
}

func (c *conn) Do(cmd string, args ...any) (Value, error) {
	return c.do(c.readTimeout, cmd, args...)
}

func (c *conn) DoCtx(ctx context.Context, cmd string, args ...any) (Value, error) {
	timeout, err := c.readTimeoutFor(ctx)
	if err != nil {
		return Value{}, c.fatal(err)
	}
	if ctx.Done() == nil {
		return c.do(timeout, cmd, args...)
	}
	var reply Value
	err = c.withCancel(ctx, func() error {
		var err error
		reply, err = c.do(timeout, cmd, args...)
		return err
	})
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		return Value{}, err
	}
	return reply, err
}

func (c *conn) takePending() int {
	c.mu.Lock()
	pending := c.pending
	c.pending = 0
	c.mu.Unlock()
	return pending
}

func (c *conn) do(readTimeout time.Duration, cmd string, args ...any) (Value, error) {
	pending := c.takePending()
	if cmd == "" && pending == 0 {
		return nullData, nil
	}

	if c.writeTimeout != 0 {
		if err := c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
			return Value{}, c.fatal(err)
		}
	}

	if cmd != "" {
		if err := c.writeCmd(cmd, args); err != nil {
			return Value{}, c.fatal(err)
		}
	}

	if err := c.bw.Flush(); err != nil {
		return Value{}, c.fatal(err)
	}

	if err := c.setReadTimeout(readTimeout); err != nil {
		return Value{}, err
	}

	if cmd == "" {
		var frame respFrame
		defer frame.release()
		var scratch [24]byte
		scratch[0] = '*'
		header := strconv.AppendInt(scratch[:1], int64(pending), 10)
		frame.append(append(header, respCRLF...))
		for range pending {
			if c.protocol == RESP3 {
				reply, err := c.readCmdReply()
				if err != nil {
					return Value{}, c.fatal(err)
				}
				frame.append(reply.raw)
			} else if err := readRESPFrame(c.br, &frame, false, 0); err != nil {
				return Value{}, c.fatal(err)
			}
		}
		return Value{raw: frame.copyBytes(0, frame.size)}, nil
	}

	var err error
	var reply Value
	for i := 0; i <= pending; i++ {
		var e error
		if reply, e = c.readCmdReply(); e != nil {
			return Value{}, c.fatal(e)
		}
		if e := reply.serverError(); e != nil && err == nil {
			err = e
		}
	}
	return reply, err
}

// drainReplies runs on a connection being returned to its pool. Earlier Redis
// errors are discarded. If checkLast is set, the last reply belongs to a reset
// command and its server error must be reported to the pool.
func (c *conn) drainReplies(checkLast bool) error {
	pending := c.takePending()
	if pending == 0 {
		return nil
	}
	if err := c.Flush(); err != nil {
		return err
	}
	if err := c.setReadTimeout(c.readTimeout); err != nil {
		return err
	}
	if checkLast {
		pending--
	}

	var frame respFrame
	defer frame.release()
	for range pending {
		if err := c.discardCmdReply(&frame); err != nil {
			return c.fatal(err)
		}
		frame.size = 0
	}
	if checkLast {
		reply, err := c.readCmdReply()
		if err != nil {
			return c.fatal(err)
		}
		return reply.serverError()
	}
	return nil
}

func (c *conn) discardCmdReply(frame *respFrame) error {
	resp3 := c.protocol == RESP3
	if resp3 {
		prefix, err := c.br.Peek(1)
		if err != nil {
			return err
		}
		switch DataKind(prefix[0]) {
		case KindPush, KindAttributes:
			// Attributes can decorate pushes. Use the ordinary reply reader
			// to identify and skip out-of-band frames in either case.
			_, err := c.readCmdReply()
			return err
		}
	}
	return readRESPFrame(c.br, frame, resp3, 0)
}

func (c *conn) readValue() (Value, error) {
	if c.protocol != RESP3 {
		return readRESP2(c.br)
	}
	reply, err := readRESP3(c.br)
	if err != nil {
		return Value{}, err
	}
	return reply.withoutAttributes()
}

func (c *conn) readCmdReply() (Value, error) {
	if c.protocol != RESP3 {
		return readRESP2(c.br)
	}
	for {
		reply, err := c.readValue()
		if err != nil || reply.isCmdReply() {
			return reply, err
		}
	}
}
