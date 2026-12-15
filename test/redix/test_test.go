//go:build redix_whitebox

package redix

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

func newConn(netConn net.Conn, protocol Protocol, readTimeout, writeTimeout time.Duration) *_Conn {
	return newConnWithBuffers(netConn, protocol, readTimeout, writeTimeout, 0, 0)
}

func SetNowFunc(f func() time.Time) {
	_NowFunc = f
}

func defaultServerAddr() string {
	if addr := os.Getenv("REDIX_TEST_ADDR"); addr != "" {
		return addr
	}
	return "127.0.0.1:6379"
}

func defaultServerOptions(options ...Option) []Option {
	base := make([]Option, 0, len(options)+2)
	if username := os.Getenv("REDIX_TEST_USERNAME"); username != "" {
		base = append(base, WithUsername(username))
	}
	if password := os.Getenv("REDIX_TEST_PASSWORD"); password != "" {
		base = append(base, WithPassword(password))
	}
	return append(base, options...)
}

type _Version struct {
	major int
	minor int
	patch int
}

func redisServerVersion() (*_Version, error) {
	c, err := DialDefaultServer()
	if err != nil {
		return nil, err
	}
	defer c.Close()
	reply, err := c.Do("INFO", "server")
	if err != nil {
		return nil, err
	}
	info, err := reply.toString()
	if err != nil {
		return nil, err
	}
	for line := range strings.SplitSeq(info, "\n") {
		line = strings.TrimSpace(line)
		ver, ok := strings.CutPrefix(line, "redis_version:")
		if !ok {
			continue
		}
		parts := strings.Split(ver, ".")
		if len(parts) < 2 {
			return nil, fmt.Errorf("invalid redis_version %q", ver)
		}
		var v _Version
		if v.major, err = strconv.Atoi(parts[0]); err != nil {
			return nil, fmt.Errorf("invalid major version %q", parts[0])
		}
		if v.minor, err = strconv.Atoi(parts[1]); err != nil {
			return nil, fmt.Errorf("invalid minor version %q", parts[1])
		}
		if len(parts) >= 3 {
			patchStr := parts[2]
			if idx := strings.IndexAny(patchStr, "-+"); idx >= 0 {
				patchStr = patchStr[:idx]
			}
			v.patch, _ = strconv.Atoi(patchStr)
		}
		return &v, nil
	}
	return nil, fmt.Errorf("redis_version not found in INFO server")
}

// DefaultServerAddr returns the address of the local test Redis server.
func DefaultServerAddr() (string, error) {
	return defaultServerAddr(), nil
}

// DialDefaultServer dials a connection to the local test Redis server.
func DialDefaultServer(options ...Option) (_ConnWithCtx, error) {
	return DialDefaultServerWithCtx(baseCtx(), options...)
}

// DialDefaultServerWithCtx dials a connection to the local test Redis server
// with the given context.
func DialDefaultServerWithCtx(ctx context.Context, options ...Option) (_ConnWithCtx, error) {
	addr, err := DefaultServerAddr()
	if err != nil {
		return nil, err
	}
	opts := defaultServerOptions(append([]Option{
		WithReadTimeout(1 * time.Second),
		WithWriteTimeout(1 * time.Second),
	}, options...)...)
	return dialWithCtx(ctx, "tcp", addr, opts...)
}

func dial(network, address string, options ...Option) (_ConnWithCtx, error) {
	return dialWithCtx(baseCtx(), network, address, options...)
}

func dialWithCtx(ctx context.Context, network, address string, options ...Option) (_ConnWithCtx, error) {
	if network != "" {
		options = append([]Option{WithNetwork(network)}, options...)
	}
	return buildOptions(options).dial(ctx, address)
}

func borrowTestConn(ctx context.Context, network, address string, options ...Option) (Conn, error) {
	p := newDialPool(address, append([]Option{WithNetwork(network)}, options...)...)
	p.maxIdle = 0
	return p.GetConnWithCtx(ctx)
}

func pooledTestConn(raw _ConnWithCtx) *_ActiveConn {
	p := &Pool{dialFunc: func(context.Context) (_ConnWithCtx, error) { return raw, nil }}
	return getPoolConn(p).(*_ActiveConn)
}

func dialTimeout(network, address string, connectTimeout, readTimeout, writeTimeout time.Duration) (_ConnWithCtx, error) {
	return dial(network, address, WithConnectTimeout(connectTimeout), WithReadTimeout(readTimeout), WithWriteTimeout(writeTimeout))
}

func getConn(cluster *Cluster) Conn {
	conn, _ := cluster.GetConn()
	return conn
}

func getPoolConn(pool *Pool) Conn {
	conn, _ := pool.GetConn()
	return conn
}

func cmdOnBorrowed(conn Conn, cmd string, args ...any) (any, error) {
	defer conn.Close()
	rawRes := Cmd.Raw(cmd, args...).Exec(conn)
	return decodedTestReply(rawRes.reply())
}

// doOnce exercises MOVED and ASK replies before the retry policy handles them.
func (c *_ClusterConn) doOnce(cmd string, args ...any) (Value, error) {
	q := rawCommand(cmd, args...)
	return c.doWithCtx(baseCtx(), q.slot(), &q)
}

// _RetryTestConn lets older low-level tests select a custom retry budget.
type _RetryTestConn struct {
	*_ClusterConn
	retry _RetryConn
}

func (c _RetryTestConn) Do(cmd string, args ...any) (Value, error) {
	q := rawCommand(cmd, args...)
	return c.retry.doWithCtx(baseCtx(), q.slot(), &q)
}

func newRetryConn(cluster *_ClusterConn, attempts int, delay time.Duration) _RetryTestConn {
	return _RetryTestConn{cluster, _RetryConn{c: cluster, maxAttempts: attempts, tryAgainDelay: delay}}
}
