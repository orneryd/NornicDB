package adminimport

import (
	"bufio"
	"fmt"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// validateCSVQuote rejects ambiguous CSV grammars before an import or export
// touches any data. The delimiter and quote are distinct single runes.
func validateCSVQuote(delimiter, quote rune) error {
	if delimiter == 0 || delimiter == '\r' || delimiter == '\n' || delimiter == utf8.RuneError || !utf8.ValidRune(delimiter) ||
		quote == 0 || quote == delimiter || quote == '\r' || quote == '\n' || quote == utf8.RuneError || !utf8.ValidRune(quote) ||
		quote < ' ' || unicode.IsSpace(quote) {
		return unsupported(localization.Message{Fallback: fmt.Sprintf("invalid CSV quote %q or delimiter %q", quote, delimiter)})
	}
	return nil
}

// writeCustomCSVField streams one field with a configured quote. encoding/csv
// has no quote option, so this path is used only for non-default quotes.
func writeCustomCSVField(out *bufio.Writer, value string, delimiter, quote rune) error {
	first, _ := utf8.DecodeRuneInString(value)
	quoted := strings.ContainsRune(value, delimiter) || strings.ContainsRune(value, quote) ||
		strings.ContainsAny(value, "\r\n") || (len(value) > 0 && unicode.IsSpace(first)) || value == `\.`
	if !quoted {
		_, err := out.WriteString(value)
		return err
	}
	if _, err := out.WriteRune(quote); err != nil {
		return err
	}
	for len(value) > 0 {
		at := strings.IndexRune(value, quote)
		if at < 0 {
			if _, err := out.WriteString(value); err != nil {
				return err
			}
			break
		}
		if _, err := out.WriteString(value[:at]); err != nil {
			return err
		}
		if _, err := out.WriteRune(quote); err != nil {
			return err
		}
		if _, err := out.WriteRune(quote); err != nil {
			return err
		}
		value = value[at+utf8.RuneLen(quote):]
	}
	_, err := out.WriteRune(quote)
	return err
}

// customCSVReader parses configured-quote records directly so quoted empty
// values retain their identity without offset recovery from encoding/csv.
// It reads a record at a time and does not buffer the whole input file.
type customCSVReader struct {
	in        *bufio.Reader
	delimiter rune
	quote     rune
}

func newCustomCSVReader(src io.Reader, delimiter, quote rune) *customCSVReader {
	return &customCSVReader{in: bufio.NewReader(src), delimiter: delimiter, quote: quote}
}

func (r *customCSVReader) Read() (csvRecord, error) {
	const (
		fieldStart = iota
		unquoted
		quoted
		quoteClosed
	)
	state := fieldStart
	var value strings.Builder
	var record csvRecord
	fieldWasQuoted := false
	seen := false
	appendField := func() {
		record = append(record, csvField{Text: value.String(), Quoted: fieldWasQuoted})
		value.Reset()
		fieldWasQuoted = false
		state = fieldStart
	}
	for {
		ch, size, err := r.in.ReadRune()
		if err != nil {
			if err != io.EOF {
				return nil, err
			}
			if state == quoted {
				return nil, fmt.Errorf("csv: unterminated quoted field")
			}
			if !seen && len(record) == 0 {
				return nil, io.EOF
			}
			appendField()
			return record, nil
		}
		if ch == utf8.RuneError && size == 1 {
			return nil, fmt.Errorf("csv: invalid UTF-8 in record")
		}
		if ch == '\r' {
			if next, peekErr := r.in.Peek(1); peekErr == nil && next[0] == '\n' {
				_, _ = r.in.ReadByte()
				ch = '\n'
			}
		}
		if state == quoted {
			if ch == r.quote {
				state = quoteClosed
			} else {
				value.WriteRune(ch)
			}
			continue
		}
		if state == quoteClosed {
			switch ch {
			case r.quote:
				value.WriteRune(ch)
				state = quoted
			case r.delimiter:
				appendField()
			case '\n':
				appendField()
				return record, nil
			default:
				return nil, fmt.Errorf("csv: character %q after closing quote", ch)
			}
			continue
		}
		if ch == '\n' {
			if !seen && state == fieldStart && len(record) == 0 {
				continue // encoding/csv skips a wholly blank line.
			}
			appendField()
			return record, nil
		}
		if ch == r.delimiter {
			seen = true
			appendField()
			continue
		}
		if ch == r.quote {
			if state != fieldStart {
				return nil, fmt.Errorf("csv: bare quote in unquoted field")
			}
			seen = true
			fieldWasQuoted = true
			state = quoted
			continue
		}
		seen = true
		state = unquoted
		value.WriteRune(ch)
	}
}
