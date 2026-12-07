package test

import (
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/fixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMockServer(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return cmd
	})
	defer s.Close()

	c, err := redix.Dial("tcp", s.Addr, redix.DialProtocol(redix.RESP2))
	require.NoError(t, err, "Dial")

	defer c.Close()
	echoRes := redix.Cmd.Raw("ECHO", "a").Exec(c)
	v, present, err := echoRes.Get[string]()
	require.True(t, present)
	require.NoError(t, err, "ECHO")
	assert.Equal(t, "ECHO", v, "Should return the command name")
}
