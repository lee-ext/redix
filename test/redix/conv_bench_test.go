//go:build redix_whitebox

package redix

import (
	"runtime"
	"testing"
	"unsafe"
)

// unsafeConvCast mirrors the size check and pointer conversion being benchmarked.
// Each caller selects a function whose signature matches the result type.
func unsafeConvCast[R, T any](value T) (result R) {
	if unsafe.Sizeof(value) != unsafe.Sizeof(result) {
		panic("unsafeConvCast: source and destination sizes differ")
	}
	return *(*R)(unsafe.Pointer(&value))
}

func getUnsafeConvFunc[T RedisType]() _ConvFunc[T] {
	switch any(*new(T)).(type) {
	case int32:
		return unsafeConvCast[_ConvFunc[T]](Value.toInt32)
	case int64:
		return unsafeConvCast[_ConvFunc[T]](Value.toInt64)
	case uint32:
		return unsafeConvCast[_ConvFunc[T]](Value.toUint32)
	case uint64:
		return unsafeConvCast[_ConvFunc[T]](Value.toUint64)
	case float64:
		return unsafeConvCast[_ConvFunc[T]](Value.toFloat64)
	case bool:
		return unsafeConvCast[_ConvFunc[T]](Value.toBool)
	case string:
		return unsafeConvCast[_ConvFunc[T]](Value.toString)
	case []byte:
		return unsafeConvCast[_ConvFunc[T]](Value.toBytes)
	case GeoPos:
		return unsafeConvCast[_ConvFunc[T]](Value.toGeoPos)
	case Value:
		return unsafeConvCast[_ConvFunc[T]](Value.toValue)
	default:
		panic("redix: missing RedisType converter")
	}
}

func BenchmarkConvFunc(b *testing.B) {
	b.Run("SelectInt64/Assertion", func(b *testing.B) {
		b.ReportAllocs()
		var convert _ConvFunc[int64]
		for b.Loop() {
			convert = valueConverter[int64]()
		}
		runtime.KeepAlive(convert)
	})
	b.Run("SelectInt64/Unsafe", func(b *testing.B) {
		b.ReportAllocs()
		var convert _ConvFunc[int64]
		for b.Loop() {
			convert = getUnsafeConvFunc[int64]()
		}
		runtime.KeepAlive(convert)
	})
	b.Run("SelectString/Assertion", func(b *testing.B) {
		b.ReportAllocs()
		var convert _ConvFunc[string]
		for b.Loop() {
			convert = valueConverter[string]()
		}
		runtime.KeepAlive(convert)
	})
	b.Run("SelectString/Unsafe", func(b *testing.B) {
		b.ReportAllocs()
		var convert _ConvFunc[string]
		for b.Loop() {
			convert = getUnsafeConvFunc[string]()
		}
		runtime.KeepAlive(convert)
	})

	reply := Value{raw: []byte(":123456\r\n")}
	b.Run("DecodeInt64/Assertion", func(b *testing.B) {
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
	b.Run("DecodeInt64/Direct", func(b *testing.B) {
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
	b.Run("DecodeInt64/Unsafe", func(b *testing.B) {
		b.ReportAllocs()
		var value int64
		var err error
		for b.Loop() {
			value, err = getUnsafeConvFunc[int64]()(reply)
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
