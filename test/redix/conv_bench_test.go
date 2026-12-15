//go:build redix_whitebox

package redix

import (
	"runtime"
	"testing"
)

func BenchmarkConvertValue(b *testing.B) {
	b.Run("Select/Int64", func(b *testing.B) {
		b.ReportAllocs()
		var convert _ConvFunc[int64]
		for b.Loop() {
			convert = valueConverter[int64]()
		}
		runtime.KeepAlive(convert)
	})
	b.Run("Select/String", func(b *testing.B) {
		b.ReportAllocs()
		var convert _ConvFunc[string]
		for b.Loop() {
			convert = valueConverter[string]()
		}
		runtime.KeepAlive(convert)
	})

	reply := Value{raw: []byte(":123456\r\n")}
	b.Run("Decode/Int64Direct", func(b *testing.B) {
		b.ReportAllocs()
		var value int64
		var err error
		for b.Loop() {
			value, err = convertValue[int64](reply)
		}
		if value != 123456 || err != nil {
			b.Fatalf("decode = %d, %v", value, err)
		}
	})
	b.Run("Decode/Int64Converter", func(b *testing.B) {
		b.ReportAllocs()
		var value int64
		var err error
		for b.Loop() {
			value, err = valueConverter[int64]()(reply)
		}
		if value != 123456 || err != nil {
			b.Fatalf("decode = %d, %v", value, err)
		}
	})

	payload := []byte("123456")
	b.Run("ConvertPayload/Int64", func(b *testing.B) {
		b.ReportAllocs()
		var value int64
		var err error
		for b.Loop() {
			value, err = convertPayload[int64](payload)
		}
		if value != 123456 || err != nil {
			b.Fatalf("decode = %d, %v", value, err)
		}
	})
}
