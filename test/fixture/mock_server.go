// Package fixture provides a mock Redis server for tests.
package fixture

import (
	"bufio"
	"net"
	"sync"
	"testing"
	"time"
)

// MockServer is a mock redis server.
type MockServer struct {
	Addr string

	done chan struct{}
	wg   sync.WaitGroup
	h    func(string, ...string) any
	t    *testing.T
	l    net.Listener
}

// StartMockServer creates and starts a mock redis server. The handler is
// called for each command received by the server. The returned value is
// encoded in the redis protocol and sent to the client. The caller should close
// the server after use.
func StartMockServer(t *testing.T, handler func(cmd string, args ...string) any) *MockServer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}

	_, port, _ := net.SplitHostPort(l.Addr().String())
	s := &MockServer{
		Addr: ":" + port,
		done: make(chan struct{}),
		h:    handler,
		t:    t,
		l:    l,
	}
	go s.serve()
	return s
}

// Close closes the mock redis server.
func (s *MockServer) Close() {
	select {
	case <-s.done:
		return
	default:
	}

	if err := s.l.Close(); err != nil {
		s.t.Fatalf("close listener: %v", err)
	}
	<-s.done
	exit := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(exit)
	}()

	// wait for a few seconds for connections to finish, otherwise fail
	select {
	case <-exit:
		return
	case <-time.After(5 * time.Second):
		s.t.Fatal("failed to cleanly stop the mock server")
	}
}

func (s *MockServer) serve() {
	defer close(s.done)
	for {
		conn, err := s.l.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.serveConn(conn)
	}
}

func (s *MockServer) serveConn(c net.Conn) {
	defer s.wg.Done()
	defer func() { _ = c.Close() }()

	finished := make(chan struct{})
	defer close(finished)
	go func() {
		select {
		case <-s.done:
			_ = c.Close()
		case <-finished:
		}
	}()

	reader := bufio.NewReader(c)
	writer := bufio.NewWriter(c)
	for {
		args, err := readRequest(reader)
		if err != nil {
			return
		}
		if err := writeReply(writer, s.h(args[0], args[1:]...)); err != nil {
			s.t.Errorf("write mock reply: %v", err)
			return
		}
		if err := writer.Flush(); err != nil {
			return
		}
	}
}
