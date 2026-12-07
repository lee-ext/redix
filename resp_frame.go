package redix

import "sync"

const respBlockSize = 2 * 1024

type respBlock [respBlockSize]byte

var respBlocks = sync.Pool{New: func() any { return new(respBlock) }}

// respFrame accumulates wire bytes in pooled blocks. Its size also records
// how much of the final block is in use.
type respFrame struct {
	first *respBlock
	more  []*respBlock
	size  int
}

func (f *respFrame) space() []byte {
	offset := f.size % respBlockSize
	switch {
	case offset == 0:
		block := respBlocks.Get().(*respBlock)
		if f.first == nil {
			f.first = block
		} else {
			f.more = append(f.more, block)
		}
		return block[:]
	case len(f.more) == 0:
		return f.first[offset:]
	default:
		return f.more[len(f.more)-1][offset:]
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
