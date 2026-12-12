//go:build redix_whitebox

package redix

import (
	"fmt"
	"strconv"
)

func testData(reply any) Value {
	return Value{raw: appendTestData(nil, reply)}
}

func appendTestData(raw []byte, reply any) []byte {
	switch value := reply.(type) {
	case Value:
		if value.arrayOffsets == &_BulkPayload {
			return appendTestData(raw, value.raw)
		}
		return append(raw, value.raw...)
	case nil:
		return append(raw, _NullData.raw...)
	case string:
		return fmt.Appendf(raw, "+%s\r\n", value)
	case []byte:
		return fmt.Appendf(raw, "$%d\r\n%s\r\n", len(value), value)
	case Error:
		return fmt.Appendf(raw, "-%s\r\n", value)
	case int64:
		return fmt.Appendf(raw, ":%d\r\n", value)
	case float64:
		raw = strconv.AppendFloat(append(raw, ','), value, 'g', -1, 64)
		return append(raw, _RespCRLF...)
	case bool:
		if value {
			return append(raw, "#t\r\n"...)
		}
		return append(raw, "#f\r\n"...)
	case []any:
		raw = fmt.Appendf(raw, "*%d\r\n", len(value))
		for _, item := range value {
			raw = appendTestData(raw, item)
		}
		return raw
	default:
		panic(fmt.Sprintf("unsupported test reply type %T", reply))
	}
}

func resultFromTestReply(reply any, err error) *BaseRes {
	if err != nil {
		return receivedRes(Value{}, err)
	}
	return receivedRes(testData(reply), nil)
}

func decodedTestReply(reply Value, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	return decodeTestValue(reply)
}

func testReplyValue(reply Value) any {
	value, err := decodeTestValue(reply)
	if err != nil {
		return err
	}
	return value
}

func valuesReply(reply any) ([]any, error) {
	if data, ok := reply.(Value); ok {
		var err error
		reply, err = decodeTestValue(data)
		if err != nil {
			return nil, err
		}
	}
	switch value := reply.(type) {
	case []any:
		return value, nil
	case nil:
		return nil, ErrNil
	case Error:
		return nil, value
	default:
		return nil, fmt.Errorf("expected reply array, got %T", reply)
	}
}

func int64Reply(reply any) (int64, error)     { return testData(reply).toInt64() }
func float64Reply(reply any) (float64, error) { return testData(reply).toFloat64() }
func stringReply(reply any) (string, error)   { return testData(reply).toString() }
func bytesReply(reply any) ([]byte, error)    { return testData(reply).toBytes() }
func boolReply(reply any) (bool, error)       { return testData(reply).toBool() }

// decodeTestValue decodes replies for tests that compare Redis wire types.
func decodeTestValue(value Value) (any, error) {
	kind := value.Kind()
	switch kind {
	case KindNull:
		return nil, nil
	case KindSimpleStr, KindVerbatimStr, KindBigNum:
		payload, err := value.payload(kind)
		return string(payload), err
	case KindBulkStr:
		payload, err := value.payload(kind)
		if err != nil {
			return nil, err
		}
		return value.ownedPayload(payload), nil
	case KindInt64:
		return value.parseInt64(kind)
	case KindFloat64:
		return value.parseFloat64(kind)
	case KindBool:
		number, err := value.boolNumber()
		return number != 0, err
	case KindSimpleErr, KindBulkErr:
		return value.convErr(kind, "scan value"), nil
	case KindArray, KindMap, KindSet, KindPush, KindAttributes:
		items, err := value.indexItems(kind)
		if err != nil {
			return nil, err
		}
		if kind == KindAttributes {
			return decodeTestValue(items.at(items.Len() - 1))
		}
		values := make([]any, items.Len())
		for i := range values {
			values[i], err = decodeTestValue(items.at(i))
			if err != nil {
				return nil, err
			}
		}
		return values, nil
	default:
		return nil, value.convErr(kind, "scan value")
	}
}
