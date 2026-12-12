//go:build redix_whitebox

package redix

import (
	"bufio"
	"strconv"
	"strings"
	"testing"

	"github.com/lee-ext/redix/test/check"
)

func TestMGetRetainsNestedValues(t *testing.T) {
	name := strings.Repeat("x", 3*_RESPBlockSize)
	wire := "%1\r\n+" + name + "\r\n*2\r\n:7\r\n:8\r\n"
	reply, err := readRESP3(bufio.NewReader(strings.NewReader(wire)))
	check.Require.NoError(t, err)
	rows, _, err := reply.MGet[Value]()
	check.Require.NoError(t, err)
	fields, _, err := rows[0].MGet[Value]()
	check.Require.NoError(t, err)

	// Exercise the frame and offset pools with different element boundaries
	// before reading the retained map row and its nested array again.
	other := "~?\r\n:1\r\n:2\r\n.\r\n*1\r\n+" + strings.Repeat("y", len(name)) + "\r\n"
	reader := bufio.NewReader(strings.NewReader(other))
	for range 2 {
		value, err := readRESP3(reader)
		check.Require.NoError(t, err)
		_, _, err = value.MGet[Value]()
		check.Require.NoError(t, err)
	}

	pair, flags, err := rows[0].GetT2[string, Value]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [2]bool{true, true}, flags)
	check.Require.Equal(t, name, pair.V0)
	numbers, _, err := fields[1].MGet[int64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []int64{7, 8}, numbers)
}

func TestRESPFrameScratchBounds(t *testing.T) {
	var large _RESPFrame
	large.append(make([]byte, (_MaxPooledBlockPtrs+2)*_RESPBlockSize))
	large.release()

	var next _RESPFrame
	defer next.release()
	next.append([]byte("*1\r\n"))
	check.Require.Nil(t, next._RESPBlockList)
	next.reserveBlob(_MinRESPBlobReserve)
	check.Require.Zero(t, len(next.more))
	check.Require.True(t, cap(next.more) <= _MaxPooledBlockPtrs)
}

func BenchmarkRESPFrameScratch(b *testing.B) {
	for _, n := range []int{64, 64 << 10} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			payload := make([]byte, n)
			b.ReportAllocs()
			for b.Loop() {
				var frame _RESPFrame
				frame.append(payload)
				frame.release()
			}
		})
	}
}

func BenchmarkMGetOffsets(b *testing.B) {
	for _, n := range []int{1, 32, 4096} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			v := Value{raw: []byte("*" + strconv.Itoa(n) + "\r\n" + strings.Repeat(":12345\r\n", n))}
			b.ReportAllocs()
			for b.Loop() {
				values, present, err := v.MGet[int64]()
				if err != nil || len(values) != n || !present[n-1] {
					b.Fatal(err)
				}
			}
		})
	}
}
