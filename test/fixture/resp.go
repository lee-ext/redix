package fixture

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
)

// Error is a Redis error reply to return from the mock handler.
type Error string

// readRequest reads the array of bulk strings sent by a Redis client.
func readRequest(r *bufio.Reader) ([]string, error) {
	count, err := readCount(r, '*')
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, fmt.Errorf("fixture: empty request")
	}

	args := make([]string, count)
	for i := range args {
		size, err := readCount(r, '$')
		if err != nil {
			return nil, err
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
		end, err := r.ReadSlice('\n')
		if err != nil {
			return nil, err
		}
		if string(end) != "\r\n" {
			return nil, fmt.Errorf("fixture: bad bulk string terminator")
		}
		args[i] = string(payload)
	}
	return args, nil
}

func readCount(r *bufio.Reader, prefix byte) (int, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		return 0, err
	}
	if len(line) < 4 || line[0] != prefix || line[len(line)-2] != '\r' {
		return 0, fmt.Errorf("fixture: expected %q header, got %q", prefix, line)
	}
	count, err := strconv.Atoi(string(line[1 : len(line)-2]))
	if err != nil || count < 0 {
		return 0, fmt.Errorf("fixture: invalid count in %q", line)
	}
	return count, nil
}

func writeReply(w io.Writer, reply any) error {
	var err error
	switch v := reply.(type) {
	case nil:
		_, err = io.WriteString(w, "$-1\r\n")
	case string:
		_, err = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(v), v)
	case Error:
		_, err = fmt.Fprintf(w, "-%s\r\n", v)
	case int64:
		_, err = fmt.Fprintf(w, ":%d\r\n", v)
	case []any:
		if _, err := fmt.Fprintf(w, "*%d\r\n", len(v)); err != nil {
			return err
		}
		for _, item := range v {
			if err := writeReply(w, item); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("fixture: unsupported reply type %T", v)
	}
	return err
}
