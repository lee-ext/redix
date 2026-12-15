//go:build redix_whitebox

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
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func SetNowFunc(f func() time.Time) {
	_NowFunc = f
}

var (
	_ServerPath     = flag.String("redis-server", "redis-server", "Path to redis server binary")
	_ServerAddress  = flag.String("redis-address", "127.0.0.1", "The address of the server")
	_ServerBasePort = flag.Int("redis-port", 16379, "Beginning of port range for test servers")
	_ServerLogName  = flag.String("redis-log", "", "Write Redis server logs to `filename`")
	_ServerLog      = io.Discard

	_DefaultServerMu  sync.Mutex
	_DefaultServer    *Server
	_DefaultServerErr error
)

type Server struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
}

type _Version struct {
	major int
	minor int
	patch int
}

func redisServerVersion() (*_Version, error) {
	out, err := exec.Command(*_ServerPath, "--version").Output()
	if err != nil {
		return nil, fmt.Errorf("server version: %w", err)
	}

	ver := string(out)
	re := regexp.MustCompile(`v=(\d+)\.(\d+)\.(\d+)`)
	match := re.FindStringSubmatch(ver)
	if len(match) != 4 {
		return nil, fmt.Errorf("no server version found in %q", ver)
	}

	var v _Version
	if v.major, err = strconv.Atoi(match[1]); err != nil {
		return nil, fmt.Errorf("invalid major version %q", match[1])
	}

	if v.minor, err = strconv.Atoi(match[2]); err != nil {
		return nil, fmt.Errorf("invalid minor version %q", match[2])
	}

	if v.patch, err = strconv.Atoi(match[3]); err != nil {
		return nil, fmt.Errorf("invalid patch version %q", match[3])
	}

	return &v, nil
}

func NewServer(name string, args ...string) (*Server, error) {
	version, err := redisServerVersion()
	if err != nil {
		return nil, err
	}

	if version.major >= 7 {
		args = append(args, "--enable-debug-command", "local")
	}

	s := &Server{
		name: name,
		cmd:  exec.Command(*_ServerPath, args...),
		done: make(chan struct{}),
	}

	r, err := s.cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}

	err = s.cmd.Start()
	if err != nil {
		return nil, err
	}

	ready := make(chan error, 1)
	go s.watch(r, ready)

	select {
	case err = <-ready:
	case <-time.After(time.Second * 10):
		err = errors.New("timeout waiting for server to start")
	}

	if err != nil {
		s.Stop()
		return nil, err
	}

	return s, nil
}

func (s *Server) watch(r io.Reader, ready chan error) {
	fmt.Fprintf(_ServerLog, "%d START %s \n", s.cmd.Process.Pid, s.name)
	var listening bool
	var text string
	scn := bufio.NewScanner(r)
	for scn.Scan() {
		text = scn.Text()
		fmt.Fprintf(_ServerLog, "%s\n", text)
		if !listening {
			if strings.Contains(text, " * Ready to accept connections") ||
				strings.Contains(text, " * The server is now ready to accept connections on port") {
				listening = true
				ready <- nil
			}
		}
	}
	if err := scn.Err(); err != nil {
		err = fmt.Errorf("read Redis server output: %w", err)
		if !listening {
			ready <- err
		} else {
			_, _ = fmt.Fprintln(_ServerLog, err)
		}
		// Keep stdout draining until the server exits.
		_, _ = io.Copy(io.Discard, r)
	} else if !listening {
		ready <- fmt.Errorf("server exited: %s", text)
	}
	if err := s.cmd.Wait(); err != nil {
		if listening {
			ready <- err
		}
	}
	fmt.Fprintf(_ServerLog, "%d STOP %s \n", s.cmd.Process.Pid, s.name)
	close(s.done)
}

func (s *Server) Stop() {
	s.cmd.Process.Signal(os.Interrupt) // nolint: errcheck
	<-s.done
}

// stopDefaultServer stops the server created by DialDefaultServer.
func stopDefaultServer() {
	_DefaultServerMu.Lock()
	defer _DefaultServerMu.Unlock()
	if _DefaultServer != nil {
		_DefaultServer.Stop()
		_DefaultServer = nil
	}
}

// DefaultServerAddr starts the test server if not already started and returns
// the address of that server.
func DefaultServerAddr() (string, error) {
	_DefaultServerMu.Lock()
	defer _DefaultServerMu.Unlock()
	addr := fmt.Sprintf("%v:%d", *_ServerAddress, *_ServerBasePort)
	if _DefaultServer != nil || _DefaultServerErr != nil {
		return addr, _DefaultServerErr
	}
	_DefaultServer, _DefaultServerErr = NewServer(
		"default",
		"--port", strconv.Itoa(*_ServerBasePort),
		"--bind", *_ServerAddress,
		"--save", "",
		"--appendonly", "no")
	return addr, _DefaultServerErr
}

// DialDefaultServer starts the test server if not already started and dials a
// connection to the server.
func DialDefaultServer(options ...Option) (_ConnWithCtx, error) {
	return DialDefaultServerWithCtx(baseCtx(), options...)
}

// DialDefaultServerWithCtx starts the test server if not already started and
// dials a connection to the server with the given context.
func DialDefaultServerWithCtx(ctx context.Context, options ...Option) (_ConnWithCtx, error) {
	addr, err := DefaultServerAddr()
	if err != nil {
		return nil, err
	}
	c, err := dialWithCtx(ctx, "tcp", addr, append([]Option{WithReadTimeout(1 * time.Second), WithWriteTimeout(1 * time.Second)}, options...)...)
	if err != nil {
		return nil, err
	}
	if _, err = c.DoWithCtx(ctx, "FLUSHDB"); err != nil {
		return nil, err
	}
	return c, nil
}

func TestMain(m *testing.M) {
	os.Exit(func() int {
		flag.Parse()

		var f *os.File
		if *_ServerLogName != "" {
			var err error
			f, err = os.OpenFile(*_ServerLogName, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error opening redis-log: %v\n", err)
				return 1
			}
			defer f.Close()
			_ServerLog = f
		}

		defer stopDefaultServer()

		return m.Run()
	}())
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
