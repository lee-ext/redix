package redix

import (
	"slices"
	"sync"
)

const (
	_RESPBlockSize      = 2 * 1024
	_MinRESPBlobReserve = 16 * 1024
	_MaxRESPBlobReserve = 256 * 1024
	_MaxPooledBlockPtrs = 256 // 2 KiB of pointers on 64-bit systems.
)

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
