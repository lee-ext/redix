package test

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

const _IntegrationTimeout = 3 * time.Second

func integrationKey(scope string) string {
	return "redix:test:" + scope + ":" + rand.Text()
}

func integrationPool(t testing.TB, protocol redix.Protocol) *redix.Pool {
	t.Helper()
	username := os.Getenv("REDIX_TEST_USERNAME")
	password := os.Getenv("REDIX_TEST_PASSWORD")
	if username == "" && password == "" {
		t.Skip("set REDIX_TEST_USERNAME and REDIX_TEST_PASSWORD to run integration tests")
	}
	check.Require.True(t, username != "", "REDIX_TEST_USERNAME")
	check.Require.True(t, password != "", "REDIX_TEST_PASSWORD")

	options := []redix.Option{
		redix.WithUsername(username),
		redix.WithPassword(password),
		redix.WithConnectTimeout(_IntegrationTimeout),
		redix.WithReadTimeout(_IntegrationTimeout),
		redix.WithWriteTimeout(_IntegrationTimeout),
	}
	if protocol == redix.RESP2 {
		options = append(options, redix.WithProtocol(redix.RESP2))
	}
	addr := os.Getenv("REDIX_TEST_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	pool, err := redix.DialPool(addr, options...)
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	return pool
}

func getConn(pool *redix.Pool) redix.Conn {
	conn, _ := pool.GetConn()
	return conn
}

// A single flush amortizes network latency across 64 cancelable reads.
func BenchmarkReceiveWithCtx64(b *testing.B) {
	pool := integrationPool(b, redix.RESP3)
	conn, err := pool.GetConn()
	if err != nil {
		b.Fatal(err)
	}
	defer conn.CloseQuiet()
	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()
	b.ReportAllocs()
	for b.Loop() {
		for range 64 {
			if err := conn.Send("PING"); err != nil {
				b.Fatal(err)
			}
		}
		if err := conn.Flush(); err != nil {
			b.Fatal(err)
		}
		for range 64 {
			if err := conn.ReceiveWithCtx(ctx).Err(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
