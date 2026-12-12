package redix

import (
	"slices"
	"strings"
)

// Slot returns the hash slot for the key.
func Slot(key string) int {
	if _, rest, ok := strings.Cut(key, "{"); ok {
		if tag, _, ok := strings.Cut(rest, "}"); ok && tag != "" {
			key = tag
		}
	}
	return int(crc16XMODEM(key) % HashSlots)
}

// Redis uses CRC-16/XMODEM with polynomial 0x1021 and a zero initial value.
var _SlotCRCTable = func() [256]uint16 {
	const polynomial uint16 = 0x1021
	var table [256]uint16
	for i := range table {
		remainder := uint16(i) << 8
		for range 8 {
			if remainder&0x8000 != 0 {
				remainder = (remainder << 1) ^ polynomial
			} else {
				remainder <<= 1
			}
		}
		table[i] = remainder
	}
	return table
}()

func crc16XMODEM(key string) uint16 {
	var remainder uint16
	for i := range len(key) {
		index := byte(remainder>>8) ^ key[i]
		remainder = _SlotCRCTable[index] ^ (remainder << 8)
	}
	return remainder
}

// SplitBySlot groups keys by hash slot and returns groups in slot order.
func SplitBySlot(keys ...string) [][]string {
	var slots []int
	groups := make(map[int][]string)
	for _, key := range keys {
		slot := Slot(key)
		group := groups[slot]
		if group == nil {
			slots = append(slots, slot)
		}
		groups[slot] = append(group, key)
	}

	slices.Sort(slots)
	bySlot := make([][]string, len(slots))
	for i, slot := range slots {
		bySlot[i] = groups[slot]
	}
	return bySlot
}
