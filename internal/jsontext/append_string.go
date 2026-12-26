package jsontext

import (
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"unicode/utf16"
	"unicode/utf8"
)

// Escapes is which characters a JSON string writes as \u escapes besides the
// ones JSON requires: ", \ and U+0000 to U+001F.
type Escapes uint8

const (
	// escapeLineSeparators also escapes U+2028 and U+2029, line ends to
	// JavaScript, and an unpaired UTF16 unit. AppendString writes it.
	escapeLineSeparators Escapes = iota
	// EscapeRequired escapes nothing else; an unpaired UTF16 unit stays as it is.
	EscapeRequired
	// EscapeNonASCII also escapes every character outside ' ' to '~', one
	// beyond U+FFFF as its surrogate pair.
	EscapeNonASCII
)

// plainASCII are the ASCII characters each choice of escapes writes as they are.
var plainASCII = func() (plain [EscapeNonASCII + 1][utf8.RuneSelf]bool) {
	for escapes := range plain {
		for c := ' '; c < utf8.RuneSelf; c++ {
			plain[escapes][c] = c != '"' && c != '\\' && (c != 0x7f || Escapes(escapes) != EscapeNonASCII)
		}
	}
	return plain
}()

// AppendString appends one JSON string without HTML escaping, preserving exact
// UTF16 units and retaining allocation-free appends when capacity permits.
func AppendString(buf []byte, s string) []byte {
	return AppendStringEscaping(buf, s, escapeLineSeparators)
}

// AppendStringEscaping is AppendString with the given escapes. An invalid
// UTF-8 byte is U+FFFD.
func AppendStringEscaping(buf []byte, s string, escapes Escapes) []byte {
	const hex = "0123456789abcdef"
	plain := &plainASCII[escapes]
	buf = append(buf, '"')
	start := 0
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			if plain[c] {
				i++
				continue
			}
			buf = append(buf, s[start:i]...)
			switch c {
			case '"', '\\':
				buf = append(buf, '\\', c)
			case '\b':
				buf = append(buf, '\\', 'b')
			case '\f':
				buf = append(buf, '\\', 'f')
			case '\n':
				buf = append(buf, '\\', 'n')
			case '\r':
				buf = append(buf, '\\', 'r')
			case '\t':
				buf = append(buf, '\\', 't')
			default:
				buf = append(buf, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := cyphertext.ReadCodepoint(s, i)
		// A character of two or four bytes is no line separator, unit or error.
		if escapes != EscapeNonASCII && (size&1 == 0 || size == 3 && (r < '\u2028' || r > '\u2029' && r < 0xd800)) {
			i += size
			continue
		}
		escaped := escapes == EscapeNonASCII || escapes == escapeLineSeparators && r <= 0xdfff
		if !escaped && (r != utf8.RuneError || size > 1) {
			i += size
			continue
		}
		buf = append(buf, s[start:i]...)
		switch {
		case !escaped:
			buf = append(buf, "\ufffd"...)
		case r > 0xffff:
			high, low := utf16.EncodeRune(r)
			buf = appendJSONUnit(appendJSONUnit(buf, high), low)
		default:
			buf = appendJSONUnit(buf, r)
		}
		i += size
		start = i
	}
	buf = append(buf, s[start:]...)
	return append(buf, '"')
}
