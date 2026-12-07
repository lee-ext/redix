package fixture

import (
	"bufio"
	"bytes"
	"strings"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func TestReadRequest(t *testing.T) {
	wire := "*3\r\n$4\r\nECHO\r\n$4\r\na\r\n\x00\r\n$0\r\n\r\n" +
		"*1\r\n$4\r\nPING\r\n"
	r := bufio.NewReader(strings.NewReader(wire))
	args, err := readRequest(r)
	check.Require.NoError(t, err)
	check.Require.Equal(t, []string{"ECHO", "a\r\n\x00", ""}, args)
	args, err = readRequest(r)
	check.Require.NoError(t, err)
	check.Require.Equal(t, []string{"PING"}, args)
}

func TestReadInvalidRequest(t *testing.T) {
	for name, wire := range map[string]string{
		"empty":         "*0\r\n",
		"wrong prefix":  "+PING\r\n",
		"non-bulk item": "*1\r\n:4\r\n",
		"null item":     "*1\r\n$-1\r\n",
		"truncated":     "*1\r\n$4\r\nPI",
		"missing CRLF":  "*1\r\n$4\r\nPING\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readRequest(bufio.NewReader(strings.NewReader(wire)))
			check.Require.Error(t, err)
		})
	}
}

func TestWriteReply(t *testing.T) {
	var wire bytes.Buffer
	err := writeReply(&wire, []any{[]any{int64(0), "ok"}, nil, Error("TRYAGAIN")})
	check.Require.NoError(t, err)
	check.Require.Equal(t, "*3\r\n*2\r\n:0\r\n$2\r\nok\r\n$-1\r\n-TRYAGAIN\r\n", wire.String())
}
