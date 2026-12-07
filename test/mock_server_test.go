package test

import (
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
	"github.com/lee-ext/redix/test/fixture"
)

func TestMockServer(t *testing.T) {
	s := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return cmd
	})
	defer s.Close()

	c, err := redix.Dial("tcp", s.Addr, redix.DialProtocol(redix.RESP2))
	check.Require.NoError(t, err, "Dial")

	defer c.Close()
	echoRes := redix.Cmd.Raw("ECHO", "a").Exec(c)
	v, present, err := echoRes.Get[string]()
	check.Require.True(t, present)
	check.Require.NoError(t, err, "ECHO")
	check.Assert.Equal(t, "ECHO", v, "Should return the command name")
}
