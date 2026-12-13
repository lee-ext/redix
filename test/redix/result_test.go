//go:build redix_whitebox

package redix

import (
	"fmt"
	"math"
	"sync"
	"testing"
	"unsafe"

	"github.com/lee-ext/redix/test/check"
)

func TestResultErr(t *testing.T) {
	check.Require.ErrorIs(t, BaseRes{}.Err(), _ErrNoConn)
	check.Require.NoError(t, Cmd.Raw("PING").Exec(hotPool(t, "+PONG\r\n")).Err())
	pool := hotPool(t, "-ERR failed\r\n")
	check.Require.ErrorIs(t, Cmd.Raw("FAIL").ExecWithCtx(t.Context(), pool).Err(), Error("ERR failed"))
}

func TestResultReadUntilTake(t *testing.T) {
	result := receivedRes(Value{raw: []byte("$5\r\nhello\r\n")}, nil)
	alias := result
	check.Require.Equal(t, _ResPending, result.state)
	check.Require.NoError(t, result.Err())

	value, present, err := result.Get[Value]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, _ResPending, alias.state)
	data, _, err := alias.Get[[]byte]()
	check.Require.NoError(t, err)
	data[0] = 'H'

	text, present, err := value.Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "hello", text)
	text, _, err = result.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "hello", text)
	text, _, err = result.Take[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "hello", text)
	check.Require.Nil(t, alias.data.raw)
	check.Require.Equal(t, _ResRead, alias.state)
	_, _, err = alias.Get[string]()
	check.Require.ErrorIs(t, err, ErrResultRead)
	_, err = alias.GetMap[string, string]()
	check.Require.ErrorIs(t, err, ErrResultRead)
	check.Require.NoError(t, result.Err())
}

func TestResultGetCopiesBulkStrings(t *testing.T) {
	reply := bulkData([]byte("hello"))
	start := &reply.raw[0]
	text, present, err := receivedRes(reply, nil).Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.True(t, unsafe.StringData(text) != start)
	data, present, err := receivedRes(reply, nil).Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.True(t, &data[0] != start)
	data[0] = 'H'
	check.Require.Equal(t, "hello", text)
	check.Require.Equal(t, byte('h'), *start)
}

func TestConcurrentResultReads(t *testing.T) {
	result := receivedRes(testData([]any{"42", "7"}), nil)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			row, present, err := result.GetT2[int64, string]()
			if err != nil || present != [2]bool{true, true} || row.V0 != 42 || row.V1 != "7" {
				t.Errorf("tuple = %v, %v, %v", row, present, err)
			}
			values, _, err := result.MGet[[]byte]()
			if err != nil || len(values) != 2 || string(values[0]) != "42" {
				t.Errorf("array = %q, %v", values, err)
				return
			}
			values[0][0] = '0'
		})
	}
	wg.Wait()
}

func TestValueGetAndTake(t *testing.T) {
	root := testData([]any{[]byte("alpha"), []byte("beta")})
	values, flags, err := root.MGet[Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []bool{true, true}, flags)
	start := &values[0].raw[len("$5\r\n")]
	data, present, err := values[0].Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	data[0] = 'X'
	text, present, err := values[0].Get[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "alpha", text)
	check.Require.True(t, unsafe.StringData(text) != start)

	owned, present, err := values[0].Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.True(t, &owned[0] == start)
	check.Require.Equal(t, len(owned), cap(owned))
	owned[0] = 'A'
	check.Require.Equal(t, "alpha", text)
	check.Require.Equal(t, KindInvalid, values[0].Kind())
	_, _, err = values[0].Get[string]()
	check.Require.ErrorIs(t, err, ErrResultRead)
	_, _, err = values[0].Take[[]byte]()
	check.Require.ErrorIs(t, err, ErrResultRead)

	start = &values[1].raw[len("$4\r\n")]
	text, present, err = values[1].Take[string]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, "beta", text)
	check.Require.True(t, unsafe.StringData(text) == start)
}

func TestValueTakeNullAndError(t *testing.T) {
	missing := _NullData
	data, present, err := missing.Take[[]byte]()
	check.Require.NoError(t, err)
	check.Require.False(t, present)
	check.Require.Nil(t, data)
	_, _, err = missing.Take[string]()
	check.Require.ErrorIs(t, err, ErrResultRead)

	array := testData([]any{"hello"})
	_, _, err = array.Take[string]()
	check.Require.Error(t, err)
	_, _, err = array.MGet[string]()
	check.Require.ErrorIs(t, err, ErrResultRead)

	result := receivedRes(Value{}, Error("ERR failed"))
	_, _, err = result.Take[string]()
	check.Require.ErrorIs(t, err, Error("ERR failed"))
	check.Require.ErrorIs(t, result.Err(), Error("ERR failed"))
	_, _, err = result.Get[string]()
	check.Require.ErrorIs(t, err, ErrResultRead)
}

func TestValueUnsignedCursor(t *testing.T) {
	page := testData([]any{[]byte("18446744073709551615"), []any{}})
	row, flags, err := page.GetT2[uint64, Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [2]bool{true, true}, flags)
	check.Require.Equal(t, uint64(math.MaxUint64), row.V0)
	rows, err := row.V1.MGetT2Flat[string, float64]()
	check.Require.NoError(t, err)
	check.Require.NotNil(t, rows)
	check.Require.Zero(t, len(rows))
	for _, invalid := range []any{"18446744073709551616", int64(-1), 1.5, float64(0x1p64)} {
		number, present, err := testData(invalid).Get[uint64]()
		check.Require.Error(t, err)
		check.Require.False(t, present)
		check.Require.Zero(t, number)
	}
}

func TestResultReadAfterError(t *testing.T) {
	const serverErr = Error("ERR failed")
	result := receivedRes(Value{}, serverErr)
	check.Require.ErrorIs(t, result.Err(), serverErr)
	_, _, err := result.Get[int64]()
	check.Require.ErrorIs(t, err, serverErr)
	_, _, err = result.GetT2[int64, int64]()
	check.Require.ErrorIs(t, err, serverErr)
	check.Require.ErrorIs(t, result.Err(), serverErr)

	result = receivedRes(Value{raw: []byte("+bad number\r\n")}, nil)
	_, _, err = result.Get[int64]()
	check.Require.Error(t, err)
	text, _, err := result.Get[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, "bad number", text)
	check.Require.NoError(t, result.Err())
}

func TestResultNullAndEmptyArrays(t *testing.T) {
	null := receivedRes(_NullData, nil)
	empty := Value{raw: []byte("*0\r\n")}

	values, present, err := null.MGet[string]()
	check.Require.NoError(t, err)
	check.Require.Nil(t, values)
	check.Require.Nil(t, present)
	rows, err := receivedRes(_NullData, nil).MGetT2[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Nil(t, rows)

	wrappedNil := fmt.Errorf("decode: %w", ErrNil)
	value, found, err := receivedRes(Value{}, wrappedNil).Get[string]()
	check.Require.NoError(t, err)
	check.Require.False(t, found)
	check.Require.Zero(t, value)
	values, present, err = receivedRes(Value{}, wrappedNil).MGet[string]()
	check.Require.NoError(t, err)
	check.Require.Nil(t, values)
	check.Require.Nil(t, present)

	values, present, err = receivedRes(empty, nil).MGet[string]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []string{}, values)
	check.Require.Equal(t, []bool{}, present)
	rows, err = receivedRes(empty, nil).MGetT2[string, int64]()
	check.Require.NoError(t, err)
	check.Require.NotNil(t, rows)
	check.Require.Equal(t, 0, len(rows))
	_, _, err = receivedRes(empty, nil).GetT2[string, int64]()
	check.Require.ErrorContains(t, err, "expected 2 tuple fields, got 0")
}

func TestResultTupleShapes(t *testing.T) {
	first := []any{[]byte("alice"), int64(1)}
	second := []any{[]byte("bob"), nil}
	nested := []any{first, second}
	flat := []any{first[0], first[1], second[0], second[1]}
	want := []T2[T2[string, int64], [2]bool]{
		{V0: T2[string, int64]{V0: "alice", V1: 1}, V1: [2]bool{true, true}},
		{V0: T2[string, int64]{V0: "bob"}, V1: [2]bool{true, false}},
	}

	rows, err := resultFromTestReply(nested, nil).MGetT2[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, want, rows)
	rows, err = resultFromTestReply(flat, nil).MGetT2Flat[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, want, rows)
	row, present, err := resultFromTestReply(second, nil).GetT2[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, want[1].V0, row)
	check.Require.Equal(t, want[1].V1, present)

	_, err = resultFromTestReply(flat, nil).MGetT2[string, int64]()
	check.Require.ErrorContains(t, err, "tuple row 0")
	_, err = resultFromTestReply(nested, nil).MGetT2Flat[string, int64]()
	check.Require.ErrorContains(t, err, "tuple field 0")
	_, err = resultFromTestReply([]any{first[0], first[1], second[0]}, nil).MGetT2Flat[string, int64]()
	check.Require.ErrorContains(t, err, "expected a multiple of 2 tuple elements, got 3")
	_, err = resultFromTestReply([]any{[]any{first[0]}}, nil).MGetT2[string, int64]()
	check.Require.ErrorContains(t, err, "expected 2 tuple fields, got 1")
}

func TestResultTupleWideAndFieldErrors(t *testing.T) {
	values := []any{[]byte("a"), int64(2), int64(3), int64(4), int64(5), int64(6), int64(7), int64(8)}
	row, present, err := resultFromTestReply(values, nil).GetT8[string, int64, int64, int64, int64, int64, int64, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, T8[string, int64, int64, int64, int64, int64, int64, int64]{"a", 2, 3, 4, 5, 6, 7, 8}, row)
	check.Require.Equal(t, [8]bool{true, true, true, true, true, true, true, true}, present)
	nested, err := resultFromTestReply([]any{values, values}, nil).MGetT8[string, int64, int64, int64, int64, int64, int64, int64]()
	check.Require.NoError(t, err)
	flat, err := resultFromTestReply(append(values, values...), nil).MGetT8Flat[string, int64, int64, int64, int64, int64, int64, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, nested, flat)
	check.Require.Equal(t, 2, len(flat))
	check.Require.Equal(t, row, flat[1].V0)
	check.Require.Equal(t, present, flat[1].V1)

	first, second, third := Error("ERR first"), Error("ERR second"), Error("ERR third")
	_, _, err = resultFromTestReply([]any{first, second}, nil).GetT2[string, int64]()
	check.Require.ErrorIs(t, err, first)
	check.Require.ErrorIs(t, err, second)
	_, err = resultFromTestReply([]any{first, second, nil, third}, nil).MGetT2Flat[string, int64]()
	check.Require.ErrorIs(t, err, first)
	check.Require.ErrorIs(t, err, second)
	check.Require.ErrorIs(t, err, third)
	check.Require.ErrorContains(t, err, "tuple row 1")
	check.Require.ErrorContains(t, err, "tuple field 1")
}

func TestResultMapShapes(t *testing.T) {
	nested := []any{
		[]any{"a", int64(42)}, []any{"b", nil}, []any{nil, int64(7)}, []any{"a", int64(7)}, []any{"", int64(0)},
	}
	flat := []any{"a", int64(42), "b", nil, nil, int64(7), "a", int64(7), "", int64(0)}
	want := map[string]int64{"a": 7, "": 0}
	got, err := resultFromTestReply(nested, nil).GetMap[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, want, got)
	got, err = resultFromTestReply(flat, nil).GetMapFlat[string, int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, want, got)

	_, err = resultFromTestReply(flat, nil).GetMap[string, int64]()
	check.Require.ErrorContains(t, err, "map row 0")
	_, err = resultFromTestReply(nested, nil).GetMapFlat[string, int64]()
	check.Require.ErrorContains(t, err, "expected a multiple of 2")
	_, err = resultFromTestReply([]any{[]any{"key", "null"}}, nil).GetMap[string, int64]()
	check.Require.ErrorContains(t, err, "tuple field 1")
	_, err = resultFromTestReply([]any{"key", "null"}, nil).GetMapFlat[string, int64]()
	check.Require.ErrorContains(t, err, "tuple field 1")

	for _, reply := range []any{nil, []any{}} {
		got, err := resultFromTestReply(reply, nil).GetMap[string, int64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, map[string]int64{}, got)
		got, err = resultFromTestReply(reply, nil).GetMapFlat[string, int64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, map[string]int64{}, got)
	}
}
