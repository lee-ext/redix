//go:build redix_whitebox

package redix

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResultReadOnce(t *testing.T) {
	result := receivedRes(Value{raw: []byte("$5\r\nhello\r\n")}, nil)
	alias := result
	require.Equal(t, resPending, result.state)
	require.NoError(t, result.Err())

	value, present, err := result.Get[Value]()
	require.NoError(t, err)
	require.True(t, present)
	require.Nil(t, alias.data.raw)
	require.Equal(t, resRead, alias.state)
	_, _, err = alias.Get[string]()
	require.ErrorIs(t, err, ErrResultRead)
	_, err = alias.GetMap[string, string]()
	require.ErrorIs(t, err, ErrResultRead)
	require.NoError(t, result.Err())

	text, err := value.ToString()
	require.NoError(t, err)
	require.Equal(t, "hello", text)
}

func TestResultReadOnceOnError(t *testing.T) {
	const serverErr = Error("ERR failed")
	result := receivedRes(Value{}, serverErr)
	require.ErrorIs(t, result.Err(), serverErr)
	_, _, err := result.Get[int64]()
	require.ErrorIs(t, err, serverErr)
	_, _, err = result.GetT2[int64, int64]()
	require.ErrorIs(t, err, ErrResultRead)
	require.ErrorIs(t, result.Err(), serverErr)

	result = receivedRes(Value{raw: []byte("+bad number\r\n")}, nil)
	_, _, err = result.Get[int64]()
	require.Error(t, err)
	_, _, err = result.Get[string]()
	require.ErrorIs(t, err, ErrResultRead)
	require.Nil(t, result.data.raw)
}

func TestResultNullAndEmptyArrays(t *testing.T) {
	null := receivedRes(nullData, nil)
	empty := Value{raw: []byte("*0\r\n")}

	values, present, err := null.MGet[string]()
	require.NoError(t, err)
	require.Nil(t, values)
	require.Nil(t, present)
	rows, err := receivedRes(nullData, nil).MGetT2[string, int64]()
	require.NoError(t, err)
	require.Nil(t, rows)

	values, present, err = receivedRes(empty, nil).MGet[string]()
	require.NoError(t, err)
	require.Equal(t, []string{}, values)
	require.Equal(t, []bool{}, present)
	rows, err = receivedRes(empty, nil).MGetT2[string, int64]()
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.Empty(t, rows)
	_, _, err = receivedRes(empty, nil).GetT2[string, int64]()
	require.ErrorContains(t, err, "expected 2 tuple fields, got 0")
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
	require.NoError(t, err)
	require.Equal(t, want, rows)
	rows, err = resultFromTestReply(flat, nil).MGetT2Flat[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want, rows)
	row, present, err := resultFromTestReply(second, nil).GetT2[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want[1].V0, row)
	require.Equal(t, want[1].V1, present)

	_, err = resultFromTestReply(flat, nil).MGetT2[string, int64]()
	require.ErrorContains(t, err, "tuple row 0")
	_, err = resultFromTestReply(nested, nil).MGetT2Flat[string, int64]()
	require.ErrorContains(t, err, "tuple field 0")
	_, err = resultFromTestReply([]any{first[0], first[1], second[0]}, nil).MGetT2Flat[string, int64]()
	require.ErrorContains(t, err, "expected a multiple of 2 tuple elements, got 3")
	_, err = resultFromTestReply([]any{[]any{first[0]}}, nil).MGetT2[string, int64]()
	require.ErrorContains(t, err, "expected 2 tuple fields, got 1")
}

func TestResultTupleWideAndFieldErrors(t *testing.T) {
	values := []any{[]byte("a"), int64(2), int64(3), int64(4), int64(5), int64(6), int64(7), int64(8)}
	row, present, err := resultFromTestReply(values, nil).GetT8[string, int64, int64, int64, int64, int64, int64, int64]()
	require.NoError(t, err)
	require.Equal(t, T8[string, int64, int64, int64, int64, int64, int64, int64]{"a", 2, 3, 4, 5, 6, 7, 8}, row)
	require.Equal(t, [8]bool{true, true, true, true, true, true, true, true}, present)
	nested, err := resultFromTestReply([]any{values, values}, nil).MGetT8[string, int64, int64, int64, int64, int64, int64, int64]()
	require.NoError(t, err)
	flat, err := resultFromTestReply(append(values, values...), nil).MGetT8Flat[string, int64, int64, int64, int64, int64, int64, int64]()
	require.NoError(t, err)
	require.Equal(t, nested, flat)
	require.Len(t, flat, 2)
	require.Equal(t, row, flat[1].V0)
	require.Equal(t, present, flat[1].V1)

	first, second, third := Error("ERR first"), Error("ERR second"), Error("ERR third")
	_, _, err = resultFromTestReply([]any{first, second}, nil).GetT2[string, int64]()
	require.ErrorIs(t, err, first)
	require.ErrorIs(t, err, second)
	_, err = resultFromTestReply([]any{first, second, nil, third}, nil).MGetT2Flat[string, int64]()
	require.ErrorIs(t, err, first)
	require.ErrorIs(t, err, second)
	require.ErrorIs(t, err, third)
	require.ErrorContains(t, err, "tuple row 1")
	require.ErrorContains(t, err, "tuple field 1")
}

func TestResultMapShapes(t *testing.T) {
	nested := []any{
		[]any{"a", int64(42)}, []any{"b", nil}, []any{nil, int64(7)}, []any{"a", int64(7)}, []any{"", int64(0)},
	}
	flat := []any{"a", int64(42), "b", nil, nil, int64(7), "a", int64(7), "", int64(0)}
	want := map[string]int64{"a": 7, "": 0}
	got, err := resultFromTestReply(nested, nil).GetMap[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want, got)
	got, err = resultFromTestReply(flat, nil).GetMapFlat[string, int64]()
	require.NoError(t, err)
	require.Equal(t, want, got)

	_, err = resultFromTestReply(flat, nil).GetMap[string, int64]()
	require.ErrorContains(t, err, "map row 0")
	_, err = resultFromTestReply(nested, nil).GetMapFlat[string, int64]()
	require.ErrorContains(t, err, "expected a multiple of 2")
	_, err = resultFromTestReply([]any{[]any{"key", "null"}}, nil).GetMap[string, int64]()
	require.ErrorContains(t, err, "tuple field 1")
	_, err = resultFromTestReply([]any{"key", "null"}, nil).GetMapFlat[string, int64]()
	require.ErrorContains(t, err, "tuple field 1")

	for _, reply := range []any{nil, []any{}} {
		got, err := resultFromTestReply(reply, nil).GetMap[string, int64]()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{}, got)
		got, err = resultFromTestReply(reply, nil).GetMapFlat[string, int64]()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{}, got)
	}
}
