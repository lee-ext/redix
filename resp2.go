// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package redix

import (
	"bufio"
	"bytes"
	"io"
	"strconv"
)

const (
	_MaxRESPDepth          = 512
	_MaxDirectBulkPrealloc = 16 * 1024 * 1024
)

type _ProtocolError string

func (e _ProtocolError) Error() string {
	return "redix: " + string(e) + " (possible server error or unsupported concurrent read by application)"
}

var (
	_OkData        = Value{raw: []byte("+OK\r\n")}
	_QueuedData    = Value{raw: []byte("+QUEUED\r\n")}
	_PongData      = Value{raw: []byte("+PONG\r\n")}
	_NullValue     = Value{raw: []byte("$-1\r\n")}
	_RESP3NullData = Value{raw: []byte("_\r\n")}
	_TrueData      = Value{raw: []byte("#t\r\n")}
	_FalseData     = Value{raw: []byte("#f\r\n")}
	_ZeroIntData   = Value{raw: []byte(":0\r\n")}
	_OneIntData    = Value{raw: []byte(":1\r\n")}
	_NegOneIntData = Value{raw: []byte(":-1\r\n")}
)

func readRESP2(reader *bufio.Reader) (Value, error) {
	return readRESPReply(reader, false)
}

func readRESPReply(reader *bufio.Reader, resp3 bool) (Value, error) {
	line, err := reader.ReadSlice('\n')
	if err == nil {
		switch stringView(line) {
		case "+OK\r\n":
			return _OkData, nil
		case "+QUEUED\r\n":
			return _QueuedData, nil
		case "+PONG\r\n":
			return _PongData, nil
		case "$-1\r\n":
			return _NullValue, nil
		case ":0\r\n":
			return _ZeroIntData, nil
		case ":1\r\n":
			return _OneIntData, nil
		case ":-1\r\n":
			return _NegOneIntData, nil
		case "_\r\n":
			if resp3 {
				return _RESP3NullData, nil
			}
		case "#t\r\n":
			if resp3 {
				return _TrueData, nil
			}
		case "#f\r\n":
			if resp3 {
				return _FalseData, nil
			}
		}
		if len(line) >= 3 && line[0] == ':' && line[len(line)-2] == '\r' {
			return Value{raw: bytes.Clone(line)}, nil
		}
		if len(line) >= 4 && line[0] == '$' && line[1] != '?' && line[len(line)-2] == '\r' {
			length, err := parseRESPLength(line[1 : len(line)-2])
			if err != nil {
				return Value{}, err
			}
			// Keep noncanonical headers intact when a pipeline is reassembled.
			if len(line) == 4 || line[1] != '0' {
				return readBulkReply(reader, length)
			}
		}
	}

	var frame _RESPFrame
	defer frame.release()
	if err := readRESPValue(reader, &frame, line, err, resp3, 0); err != nil {
		return Value{}, err
	}
	return Value{raw: frame.copyBytes(0, frame.size)}, nil
}

// readRESPFrame reads one value into frame, preserving its wire encoding.
func readRESPFrame(reader *bufio.Reader, frame *_RESPFrame, resp3 bool, depth int) error {
	if depth > _MaxRESPDepth {
		return _ProtocolError("reply nesting is too deep")
	}
	line, err := reader.ReadSlice('\n')
	return readRESPValue(reader, frame, line, err, resp3, depth)
}

func readRESPValue(reader *bufio.Reader, frame *_RESPFrame, line []byte, readErr error, resp3 bool, depth int) error {
	line, err := readRESPLine(reader, frame, line, readErr)
	if err != nil {
		return err
	}

	kind, payload := ValueKind(line[0]), line[1:]
	switch kind {
	case KindSimpleStr, KindSimpleErr, KindInt64:
		return nil
	case KindBulkStr, KindArray:
		switch stringView(payload) {
		case "-1":
			return nil
		case "?":
			if resp3 {
				if kind == KindBulkStr {
					return readRESP3Chunks(reader, frame, nil)
				}
				return readRESPItems(reader, frame, kind, _RESP3Streamed, true, depth)
			}
		}
		length, err := parseRESPLength(payload)
		if err != nil {
			return err
		}
		if kind == KindBulkStr {
			return readRESPBlob(reader, frame, length)
		}
		return readRESPItems(reader, frame, kind, length, resp3, depth)
	default:
		if !resp3 {
			return _ProtocolError("unexpected response line")
		}
		return readRESP3Extra(reader, frame, kind, payload, depth)
	}
}

// readRESPLine preserves the wire bytes. The returned header is for immediate
// parsing and may refer to the reader's buffer.
func readRESPLine(reader *bufio.Reader, frame *_RESPFrame, line []byte, err error) ([]byte, error) {
	if err == nil {
		end := len(line) - 2
		if end < 1 || line[end] != '\r' {
			return nil, _ProtocolError("bad response line terminator")
		}
		frame.append(line)
		return line[:end], nil
	}

	start := frame.size
	for err == bufio.ErrBufferFull {
		frame.append(line)
		line, err = reader.ReadSlice('\n')
	}
	if err != nil {
		return nil, err
	}
	frame.append(line)
	end := frame.size - 2
	if end <= start || frame.byteAt(end) != '\r' {
		return nil, _ProtocolError("bad response line terminator")
	}
	switch ValueKind(frame.byteAt(start)) {
	case KindSimpleStr, KindSimpleErr, KindInt64:
		// These types need only the prefix while framing the reply.
		end = start + 1
	}
	return frame.copyBytes(start, end), nil
}

func readRESPItems(reader *bufio.Reader, frame *_RESPFrame, kind ValueKind, count int, resp3 bool, depth int) error {
	for i := 0; i < count || count == _RESP3Streamed; i++ {
		if count == _RESP3Streamed {
			prefix, err := reader.Peek(1)
			if err != nil {
				return err
			}
			if prefix[0] == '.' {
				line, err := reader.ReadSlice('\n')
				line, err = readRESPLine(reader, frame, line, err)
				if err != nil {
					return err
				}
				if stringView(line) != "." || (kind == KindMap && i%2 != 0) {
					return _ProtocolError("invalid RESP aggregate terminator")
				}
				return nil
			}
		}
		if err := readRESPFrame(reader, frame, resp3, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func parseRESPLength(payload []byte) (int, error) {
	length, err := strconv.ParseUint(stringView(payload), 10, strconv.IntSize-1)
	if err != nil {
		return 0, _ProtocolError("invalid length")
	}
	return int(length), nil
}

// readBulkReply owns just the payload. A large advertised length must be
// backed by received bytes before we allocate the full result.
func readBulkReply(reader *bufio.Reader, length int) (Value, error) {
	if length > _MaxDirectBulkPrealloc {
		var frame _RESPFrame
		defer frame.release()
		if err := readRESPBlob(reader, &frame, length); err != nil {
			return Value{}, err
		}
		return bulkValue(frame.copyBytes(0, length)), nil
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return Value{}, err
	}
	if err := readRESPBlobEnd(reader); err != nil {
		return Value{}, err
	}
	return bulkValue(payload), nil
}

func readRESPBlob(reader *bufio.Reader, frame *_RESPFrame, length int) error {
	if length >= _MinRESPBlobReserve {
		frame.reserveBlob(length)
	}
	// Borrow one block at a time, regardless of the advertised length.
	for remaining := length; remaining > 0; {
		space := frame.space()
		n := min(remaining, len(space))
		if _, err := io.ReadFull(reader, space[:n]); err != nil {
			if err == io.EOF && remaining != length {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		frame.size += n
		remaining -= n
	}
	if err := readRESPBlobEnd(reader); err != nil {
		return err
	}
	frame.append(_RESPCRLF)
	return nil
}

func readRESPBlobEnd(reader *bufio.Reader) error {
	ending, err := reader.Peek(2)
	if err != nil {
		return err
	}
	if stringView(ending) != "\r\n" {
		return _ProtocolError("bad bulk string format")
	}
	_, err = reader.Discard(2)
	return err
}
