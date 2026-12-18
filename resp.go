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
	"slices"
	"strconv"
	"sync"
)

const (
	_MaxRESPDepth          = 512
	_MaxDirectBulkPrealloc = 16 * 1024 * 1024
	_RESP3Streamed         = -1

	_RESPBlockSize      = 2 * 1024
	_MinRESPBlobReserve = 16 * 1024
	_MaxRESPBlobReserve = 256 * 1024
	_MaxPooledBlockPtrs = 256 // 2 KiB of pointers on 64-bit systems.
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

// readRESP3 reads one value or push.
func readRESP3(reader *bufio.Reader) (Value, error) {
	return readRESPReply(reader, true)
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

// withoutAttributes exposes the reply that follows RESP3 attribute metadata.
func (v Value) withoutAttributes() (Value, error) {
	for v.Kind() == KindAttributes {
		items, count, ok := v.aggregate(KindAttributes)
		if !ok {
			return Value{}, _ProtocolError("invalid RESP3 attributes")
		}
		raw, _, err := skipDataItems(items, KindAttributes, count-1, 1)
		if err != nil {
			return Value{}, err
		}
		v = Value{raw: raw}
	}
	return v, nil
}

// isCmdReply includes Pub/Sub acknowledgments, which replace normal
// command replies. Other push frames arrive independently of commands.
func (v Value) isCmdReply() bool {
	if v.Kind() != KindPush {
		return true
	}
	items, count, ok := v.aggregate(KindPush)
	if !ok || count == 0 {
		return false
	}
	tail, err := skipDataValue(items, 1)
	if err != nil {
		return false
	}
	event := Value{raw: items[:len(items)-len(tail)]}
	payload, err := event.toBytesView()
	if err != nil {
		return false
	}
	switch stringView(payload) {
	case "subscribe", "psubscribe", "ssubscribe", "unsubscribe", "punsubscribe", "sunsubscribe", "pong":
		return true
	}
	return false
}

func readRESP3Extra(reader *bufio.Reader, frame *_RESPFrame, kind ValueKind, payload []byte, depth int) error {
	switch kind {
	case KindNull:
		if len(payload) != 0 {
			return _ProtocolError("invalid RESP3 null")
		}
	case KindBool:
		switch stringView(payload) {
		case "t", "f":
		default:
			return _ProtocolError("invalid RESP3 boolean")
		}
	case KindFloat64:
		if _, err := strconv.ParseFloat(stringView(payload), 64); err != nil {
			return _ProtocolError("invalid RESP3 double")
		}
	case KindBigNum:
		if len(payload) != 0 && (payload[0] == '+' || payload[0] == '-') {
			payload = payload[1:]
		}
		if len(payload) == 0 {
			return _ProtocolError("invalid RESP3 big number")
		}
		for _, digit := range payload {
			if digit < '0' || digit > '9' {
				return _ProtocolError("invalid RESP3 big number")
			}
		}
	case KindBulkErr, KindVerbatimStr:
		length, err := parseRESPLength(payload)
		if err != nil {
			return err
		}
		start := frame.size
		if err := readRESPBlob(reader, frame, length); err != nil {
			return err
		}
		if kind == KindVerbatimStr && (length < 4 || frame.byteAt(start+3) != ':') {
			return _ProtocolError("invalid RESP3 verbatim string")
		}
	case KindSet, KindMap, KindPush, KindAttributes:
		count, err := dataItemCount(kind, payload)
		if err != nil {
			return err
		}
		return readRESPItems(reader, frame, kind, count, true, depth)
	default:
		return _ProtocolError("unexpected RESP3 type")
	}
	return nil
}

func readRESP3Chunks(reader *bufio.Reader, frame *_RESPFrame, dst *_BulkStream) error {
	for {
		if dst != nil {
			frame.size = 0
		}
		line, err := reader.ReadSlice('\n')
		line, err = readRESPLine(reader, frame, line, err)
		if err != nil {
			return err
		}
		if line[0] != ';' {
			return _ProtocolError("invalid RESP3 blob chunk")
		}
		length, err := parseRESPLength(line[1:])
		if err != nil || length == 0 {
			return err
		}
		if dst != nil {
			err = dst.writeBlob(reader, length)
		} else {
			err = readRESPBlob(reader, frame, length)
		}
		if err != nil {
			return err
		}
	}
}

type _RESPBlock [_RESPBlockSize]byte

type _RESPBlockList struct {
	more []*_RESPBlock
}

var (
	_RESPBlocks     = sync.Pool{New: func() any { return new(_RESPBlock) }}
	_RESPBlockLists = sync.Pool{New: func() any { return new(_RESPBlockList) }}
)

// _RESPFrame accumulates wire bytes in pooled blocks. Resetting size lets a
// reader reuse the blocks for another frame before releasing them.
type _RESPFrame struct {
	*_RESPBlockList // Borrowed only when the first block is insufficient.
	first           *_RESPBlock
	current         *_RESPBlock
	size            int
}

func (f *_RESPFrame) space() []byte {
	offset := f.size % _RESPBlockSize
	if offset != 0 {
		return f.current[offset:]
	}
	index := f.size / _RESPBlockSize
	if index == 0 {
		if f.first == nil {
			f.first = _RESPBlocks.Get().(*_RESPBlock)
		}
		f.current = f.first
	} else {
		f.initMore()
		if index > len(f.more) {
			f.more = append(f.more, _RESPBlocks.Get().(*_RESPBlock))
		}
		f.current = f.more[index-1]
	}
	return f.current[:]
}

func (f *_RESPFrame) initMore() {
	if f._RESPBlockList == nil {
		f._RESPBlockList = _RESPBlockLists.Get().(*_RESPBlockList)
	}
}

// reserveBlob reserves only block pointers for large, known-length bodies.
// Bound the reservation before adding the current block offset.
func (f *_RESPFrame) reserveBlob(length int) {
	last := f.size%_RESPBlockSize + min(length, _MaxRESPBlobReserve) + len(_RESPCRLF) - 1
	more := f.size/_RESPBlockSize + last/_RESPBlockSize
	f.initMore()
	if more > cap(f.more) {
		f.more = slices.Grow(f.more, more-len(f.more))
	}
}

func (f *_RESPFrame) append(data []byte) {
	for len(data) > 0 {
		n := copy(f.space(), data)
		f.size += n
		data = data[n:]
	}
}

func (f *_RESPFrame) blockAt(offset int) *_RESPBlock {
	index := offset / _RESPBlockSize
	if index == 0 {
		return f.first
	}
	return f.more[index-1]
}

func (f *_RESPFrame) byteAt(offset int) byte {
	return f.blockAt(offset)[offset%_RESPBlockSize]
}

// copyBytes returns owned bytes that remain valid after the blocks are released.
func (f *_RESPFrame) copyBytes(start, end int) []byte {
	raw := make([]byte, end-start)
	for remaining := raw; len(remaining) > 0; {
		n := copy(remaining, f.blockAt(start)[start%_RESPBlockSize:])
		remaining = remaining[n:]
		start += n
	}
	return raw
}

func (f *_RESPFrame) release() {
	if f.first != nil {
		_RESPBlocks.Put(f.first)
	}
	if f._RESPBlockList == nil {
		return
	}
	for _, block := range f.more {
		_RESPBlocks.Put(block)
	}
	if cap(f.more) > _MaxPooledBlockPtrs {
		f.more = nil
	} else {
		clear(f.more)
		f.more = f.more[:0]
	}
	_RESPBlockLists.Put(f._RESPBlockList)
}
