package storage

import (
	"bytes"
	"encoding/binary"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
	"io"
)

// skipUnselectedProperty advances over contiguous MessagePack payloads without
// copying their bytes into the decoder's scratch buffer. bytes.Reader implements
// io.ByteScanner, so the decoder has no buffered input to invalidate. Containers
// retain the canonical decoder walk; selected values retain strict decoding.
func skipUnselectedProperty(dec *msgpack.Decoder, reader *bytes.Reader, raw []byte) error {
	if len(raw) == 0 {
		return dec.Skip()
	}
	header, extra := 1, uint64(0)
	var width int
	switch raw[0] {
	case msgpcode.Str8, msgpcode.Bin8:
		width = 1
	case msgpcode.Str16, msgpcode.Bin16:
		width = 2
	case msgpcode.Str32, msgpcode.Bin32:
		width = 4
	case msgpcode.Ext8:
		width = 1
		extra = 1
	case msgpcode.Ext16:
		width = 2
		extra = 1
	case msgpcode.Ext32:
		width = 4
		extra = 1
	default:
		if raw[0] < 0xa0 || raw[0] > 0xbf {
			return dec.Skip()
		}
	}
	header += width
	if len(raw) < header {
		return io.ErrUnexpectedEOF
	}
	var length uint64
	switch width {
	case 0:
		length = uint64(raw[0] & 31)
	case 1:
		length = uint64(raw[1])
	case 2:
		length = uint64(binary.BigEndian.Uint16(raw[1:3]))
	case 4:
		length = uint64(binary.BigEndian.Uint32(raw[1:5]))
	}
	size := uint64(header) + extra + length
	if size > uint64(len(raw)) {
		return io.ErrUnexpectedEOF
	}
	_, err := reader.Seek(int64(size), io.SeekCurrent)
	return err
}

// skipCheckedProperty advances over a value that nobody wants, and refuses it when
// decodeStrictTypedValue would, with the same error. What it can tell by the framing
// alone, it does not decode: a stored vector is the ordinary case.
func skipCheckedProperty(dec *msgpack.Decoder, reader *bytes.Reader, raw []byte) error {
	if size, plain := plainStoredValueSize(raw); plain {
		_, err := reader.Seek(int64(size), io.SeekCurrent)
		return err
	}
	_, err := decodeStrictTypedValue(dec)
	return err
}

// plainStoredValueSize is the size of the value that data begins with, if it is null,
// a boolean, a number, a string, bytes, or a list of nothing else, and is all there.
// decodeStrictTypedValue takes every such value. A map, whose keys have to be
// strings, and an extension, which has a decoder of its own, are left to it.
func plainStoredValueSize(data []byte) (size int, plain bool) {
	offset, pending := 0, uint64(1)
	for ; pending > 0; pending-- {
		if offset >= len(data) {
			return 0, false
		}
		code := data[offset]
		offset++
		var length, elements uint64
		width := 0
		switch {
		case msgpcode.IsFixedNum(code), code == msgpcode.Nil, code == msgpcode.False, code == msgpcode.True:
		case msgpcode.IsFixedString(code):
			length = uint64(code & msgpcode.FixedStrMask)
		case msgpcode.IsFixedArray(code):
			elements = uint64(code & msgpcode.FixedArrayMask)
		case code == msgpcode.Uint8, code == msgpcode.Int8:
			length = 1
		case code == msgpcode.Uint16, code == msgpcode.Int16:
			length = 2
		case code == msgpcode.Uint32, code == msgpcode.Int32, code == msgpcode.Float:
			length = 4
		case code == msgpcode.Uint64, code == msgpcode.Int64, code == msgpcode.Double:
			length = 8
		case code == msgpcode.Str8, code == msgpcode.Bin8:
			width = 1
		case code == msgpcode.Str16, code == msgpcode.Bin16, code == msgpcode.Array16:
			width = 2
		case code == msgpcode.Str32, code == msgpcode.Bin32, code == msgpcode.Array32:
			width = 4
		default:
			return 0, false
		}
		if width > 0 {
			if len(data)-offset < width {
				return 0, false
			}
			for _, digit := range data[offset : offset+width] {
				length = length<<8 | uint64(digit)
			}
			offset += width
			if code == msgpcode.Array16 || code == msgpcode.Array32 {
				length, elements = 0, length
			}
		}
		// Every element takes at least one byte.
		if remaining := uint64(len(data) - offset); length > remaining || elements > remaining {
			return 0, false
		}
		offset += int(length)
		pending += elements
	}
	return offset, true
}
