package test

import (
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

func integrationPool(t *testing.T, protocol redix.Protocol) *redix.Pool {
	t.Helper()
	username := os.Getenv("REDIGOX_TEST_USERNAME")
	password := os.Getenv("REDIGOX_TEST_PASSWORD")
	if username == "" && password == "" {
		t.Skip("set REDIGOX_TEST_USERNAME and REDIGOX_TEST_PASSWORD to run integration tests")
	}
	check.Require.True(t, len(username) > 0, "REDIGOX_TEST_USERNAME")
	check.Require.True(t, len(password) > 0, "REDIGOX_TEST_PASSWORD")

	options := []redix.DialOption{
		redix.DialUsername(username),
		redix.DialPassword(password),
		redix.DialConnectTimeout(_IntegrationTimeout),
		redix.DialReadTimeout(_IntegrationTimeout),
		redix.DialWriteTimeout(_IntegrationTimeout),
	}
	if protocol == redix.RESP2 {
		options = append(options, redix.DialProtocol(redix.RESP2))
	}
	pool, err := redix.DialPool("tcp", "127.0.0.1:6379", options...)
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	return pool
}

func getConn(pool *redix.Pool) redix.Conn {
	conn, _ := pool.GetConn()
	return conn
}
