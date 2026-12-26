package jsontext

import (
	"testing"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/stretchr/testify/require"
)

// Each choice of escapes writes the characters it names, and only those.
func TestAppendStringEscaping(t *testing.T) {
	text := "\"\\/\n\x01\x7f\u00e9\u2028\U0001F600\xff" + string(cyphertext.AppendCodepoint(nil, 0xd83d))
	for escapes, want := range map[Escapes]string{
		escapeLineSeparators: `"\"\\/\n\u0001` + "\x7f\u00e9" + `\u2028` + "\U0001F600\ufffd" + `\ud83d"`,
		EscapeRequired:       `"\"\\/\n\u0001` + "\x7f\u00e9\u2028\U0001F600\ufffd" + string(cyphertext.AppendCodepoint(nil, 0xd83d)) + `"`,
		EscapeNonASCII:       `"\"\\/\n\u0001\u007f\u00e9\u2028\ud83d\ude00\ufffd\ud83d"`,
	} {
		require.Equal(t, want, string(AppendStringEscaping(nil, text, escapes)))
	}
	require.Equal(t, AppendStringEscaping(nil, text, escapeLineSeparators), AppendString(nil, text))
}
