package redix

import (
	"slices"
	"sync"
)

const (
	respBlockSize      = 2 * 1024
	minRESPBlobReserve = 16 * 1024
	maxRESPBlobReserve = 256 * 1024
)

type respBlock [respBlockSize]byte

var respBlocks = sync.Pool{New: func() any { return new(respBlock) }}

// respFrame accumulates wire bytes in pooled blocks. Resetting size lets a
// reader reuse the blocks for another frame before releasing them.
type respFrame struct {
	first   *respBlock
	more    []*respBlock
	current *respBlock
	size    int
}

func (f *respFrame) space() []byte {
	offset := f.size % respBlockSize
	if offset != 0 {
		return f.current[offset:]
	}
	index := f.size / respBlockSize
	if index == 0 {
		if f.first == nil {
			f.first = respBlocks.Get().(*respBlock)
		}
		f.current = f.first
	} else {
		if index > len(f.more) {
			f.more = append(f.more, respBlocks.Get().(*respBlock))
		}
		f.current = f.more[index-1]
	}
	return f.current[:]
}

// reserveBlob reserves only block pointers for large, known-length bodies.
// Bound the reservation before adding the current block offset.
func (f *respFrame) reserveBlob(length int) {
	last := f.size%respBlockSize + min(length, maxRESPBlobReserve) + len(respCRLF) - 1
	more := f.size/respBlockSize + last/respBlockSize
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
	index := offset / respBlockSize
	if index == 0 {
		return f.first
	}
	return f.more[index-1]
}

func (f *respFrame) byteAt(offset int) byte {
	return f.blockAt(offset)[offset%respBlockSize]
}

// copyBytes returns owned bytes that remain valid after the blocks are released.
func (f *respFrame) copyBytes(start, end int) []byte {
	raw := make([]byte, end-start)
	for remaining := raw; len(remaining) > 0; {
		n := copy(remaining, f.blockAt(start)[start%respBlockSize:])
		remaining = remaining[n:]
		start += n
	}
	return raw
}

func (f *respFrame) release() {
	if f.first != nil {
		respBlocks.Put(f.first)
	}
	for _, block := range f.more {
		respBlocks.Put(block)
	}
}
