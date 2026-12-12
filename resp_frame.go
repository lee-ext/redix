package redix

import (
	"slices"
	"sync"
)

const (
	_RespBlockSize      = 2 * 1024
	_MinRESPBlobReserve = 16 * 1024
	_MaxRESPBlobReserve = 256 * 1024
)

type respBlock [_RespBlockSize]byte

var _RespBlocks = sync.Pool{New: func() any { return new(respBlock) }}

// respFrame accumulates wire bytes in pooled blocks. Resetting size lets a
// reader reuse the blocks for another frame before releasing them.
type respFrame struct {
	first   *respBlock
	more    []*respBlock
	current *respBlock
	size    int
}

func (f *respFrame) space() []byte {
	offset := f.size % _RespBlockSize
	if offset != 0 {
		return f.current[offset:]
	}
	index := f.size / _RespBlockSize
	if index == 0 {
		if f.first == nil {
			f.first = _RespBlocks.Get().(*respBlock)
		}
		f.current = f.first
	} else {
		if index > len(f.more) {
			f.more = append(f.more, _RespBlocks.Get().(*respBlock))
		}
		f.current = f.more[index-1]
	}
	return f.current[:]
}

// reserveBlob reserves only block pointers for large, known-length bodies.
// Bound the reservation before adding the current block offset.
func (f *respFrame) reserveBlob(length int) {
	last := f.size%_RespBlockSize + min(length, _MaxRESPBlobReserve) + len(_RespCRLF) - 1
	more := f.size/_RespBlockSize + last/_RespBlockSize
	if more > cap(f.more) {
		f.more = slices.Grow(f.more, more-len(f.more))
	}
}

func (f *respFrame) append(data []byte) {
	for len(data) > 0 {
		n := copy(f.space(), data)
		f.size += n
		data = data[n:]
	}
}

func (f *respFrame) blockAt(offset int) *respBlock {
	index := offset / _RespBlockSize
	if index == 0 {
		return f.first
	}
	return f.more[index-1]
}

func (f *respFrame) byteAt(offset int) byte {
	return f.blockAt(offset)[offset%_RespBlockSize]
}

// copyBytes returns owned bytes that remain valid after the blocks are released.
func (f *respFrame) copyBytes(start, end int) []byte {
	raw := make([]byte, end-start)
	for remaining := raw; len(remaining) > 0; {
		n := copy(remaining, f.blockAt(start)[start%_RespBlockSize:])
		remaining = remaining[n:]
		start += n
	}
	return raw
}

func (f *respFrame) release() {
	if f.first != nil {
		_RespBlocks.Put(f.first)
	}
	for _, block := range f.more {
		_RespBlocks.Put(block)
	}
}
