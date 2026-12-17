package redix

import (
	"bufio"
	"context"
	"errors"
	"io"
)

// _BulkStream belongs to one execution, including any redirects before the reply.
type _BulkStream struct {
	ctx     context.Context
	w       io.Writer
	n       int64
	present bool
}

// Stream only the command's top-level payload. Attributes can precede either
// the reply or an unrelated push, so read their metadata separately.
func (c *_Conn) streamReply(dst *_BulkStream, discard bool) (Value, error) {
	if discard {
		// An earlier command failed. Drain this reply without writing to the caller.
		dst = &_BulkStream{ctx: dst.ctx, w: io.Discard}
	}
	defer func() {
		if v := recover(); v != nil {
			// A panicking writer leaves the connection mid-reply.
			_ = c.fatal(errors.New("redix: interrupted bulk write"))
			panic(v)
		}
	}()
	var frame _RESPFrame
	defer frame.release()
	resp3 := c.protocol == RESP3
	depth := 0
	for {
		prefix, err := c.br.Peek(1)
		if err != nil {
			return Value{}, err
		}
		switch ValueKind(prefix[0]) {
		case KindBulkStr:
			return dst.readBulk(c.br, resp3, &frame)
		case KindAttributes:
			if !resp3 {
				return Value{}, _ProtocolError("unexpected response line")
			}
			if depth >= _MaxRESPDepth {
				return Value{}, _ProtocolError("reply nesting is too deep")
			}
			frame.size = 0
			line, err := c.br.ReadSlice('\n')
			line, err = readRESPLine(c.br, &frame, line, err)
			if err != nil {
				return Value{}, err
			}
			count, err := dataItemCount(KindAttributes, line[1:])
			if err != nil {
				return Value{}, err
			}
			if err := readRESPItems(c.br, &frame, KindAttributes, count-1, true, depth); err != nil {
				return Value{}, err
			}
			depth++
		default:
			reply, err := c.readValue()
			if err != nil || reply.isCmdReply() {
				return reply, err
			}
			depth = 0
		}
	}
}

func (dst *_BulkStream) readBulk(reader *bufio.Reader, resp3 bool, frame *_RESPFrame) (Value, error) {
	line, err := reader.ReadSlice('\n')
	if err != nil {
		return Value{}, err
	}
	if len(line) < 4 || line[len(line)-2] != '\r' {
		return Value{}, _ProtocolError("bad bulk string header")
	}
	header := line[1 : len(line)-2]
	if stringView(header) == "-1" {
		return _NullValue, nil
	}
	if resp3 && stringView(header) == "?" {
		dst.present = true
		return Value{}, readRESP3Chunks(reader, frame, dst)
	}
	length, err := parseRESPLength(header)
	if err != nil {
		return Value{}, err
	}
	dst.present = true
	return Value{}, dst.writeBlob(reader, length)
}

// Borrow buffered bytes only for the duration of Write. Never include the
// trailing CRLF or bytes from the next reply.
func (dst *_BulkStream) writeBlob(reader *bufio.Reader, length int) error {
	for length > 0 {
		if _, err := reader.Peek(1); err != nil {
			if err == io.EOF && dst.n > 0 {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		size := min(length, reader.Buffered())
		p, _ := reader.Peek(size)
		if err := dst.ctx.Err(); err != nil {
			return err
		}
		n, err := dst.w.Write(p[:size:size])
		if n < 0 || n > size {
			return io.ErrShortWrite
		}
		dst.n += int64(n)
		if err != nil {
			return err
		}
		if n != size {
			return io.ErrShortWrite
		}
		_, _ = reader.Discard(size)
		length -= size
	}
	return readRESPBlobEnd(reader)
}
