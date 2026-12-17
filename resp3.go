package redix

import (
	"bufio"
	"strconv"
)

const _RESP3Streamed = -1

// readRESP3 reads one value or push.
func readRESP3(reader *bufio.Reader) (Value, error) {
	return readRESPReply(reader, true)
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
