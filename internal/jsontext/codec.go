// Package jsontext preserves exact JSON string identities, including escaped
// unpaired UTF16 units, while delegating JSON grammar and typed binding to
// established parsers. Persisted and wire output is always standard JSON.
package jsontext

import (
	"bytes"
	"context"
	std "encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"

	alt "github.com/orneryd/go-json"
	"github.com/orneryd/nornicdb/internal/cyphertext"
)

// Marshal encodes standard JSON. Existing valid strings retain standard Go JSON
// escaping; newly admitted lone UTF16 units use their standard \uXXXX spelling.
func Marshal(value any) ([]byte, error) {
	return marshal(value, true)
}

func marshal(value any, escapeHTML bool) ([]byte, error) {
	options := []alt.EncodeOptionFunc{alt.DisableNormalizeUTF8()}
	if !escapeHTML {
		options = append(options, alt.DisableHTMLEscape())
	}
	raw, err := alt.MarshalWithOption(value, options...)
	switch failure := err.(type) {
	case *alt.UnsupportedTypeError:
		return nil, &std.UnsupportedTypeError{Type: failure.Type}
	case *alt.UnsupportedValueError:
		return nil, &std.UnsupportedValueError{Value: failure.Value, Str: failure.Str}
	case *alt.MarshalerError:
		return nil, &std.MarshalerError{Type: failure.Type, Err: failure.Err}
	}
	if err != nil {
		return nil, err
	}
	return projectJSONStrings(raw, wireJSON, false).bytes, nil
}

// Unmarshal binds a complete standard JSON value without normalizing escaped
// lone UTF16 units into replacement characters. Numeric typed binding is fixed
// by the destination; dynamic exact-number fields use NumberMap or NumberList.
type DecodeStage uint8

const (
	RawInput DecodeStage = iota
	ProjectedInput
)

func Unmarshal(raw []byte, out any, stages ...DecodeStage) error {
	return unmarshal(raw, out, false, false, stages...)
}

func unmarshal(raw []byte, out any, numbers, rejectUnknown bool, stages ...DecodeStage) error {
	stage := RawInput
	if len(stages) > 1 {
		return errors.New("jsontext: multiple input stages")
	}
	if len(stages) == 1 {
		stage = stages[0]
	}
	if stage != RawInput && stage != ProjectedInput {
		return errors.New("jsontext: invalid input stage")
	}
	if stage == RawInput && !std.Valid(raw) {
		var invalid any
		return std.Unmarshal(raw, &invalid)
	}
	projection := stringProjection{bytes: raw}
	if stage == RawInput {
		projection = projectJSONStrings(raw, rawJSON, true)
	}
	projected, edits := projection.bytes, projection.edits
	// Only validated/projected input reaches this opt-in; ordinary upstream
	// decoders retain standard UTF8 normalization.
	options := plainOptions
	switch {
	case numbers && rejectUnknown:
		options = strictNumberOptions
	case numbers:
		options = numberOptions
	case rejectUnknown:
		options = strictOptions
	}
	err := alt.UnmarshalWithOption(projected, out, options...)
	var source *cyphertext.Source
	if len(edits) > 0 {
		source = cyphertext.NewSource(context.Background(), string(raw), cyphertext.AcceptedSource).Rewrite(string(projected), edits)
	}
	switch failure := err.(type) {
	case *alt.UnmarshalTypeError:
		offset := int(failure.Offset)
		if source != nil {
			if original, ok := source.OriginalOffset(offset, false, cyphertext.SourceExtent); ok {
				offset = original
			}
		}
		var fieldPath []string
		located := false
		decoder := std.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		_, _ = readValue(decoder, raw, false, nil, func(path []string, start, end int) {
			if !located && end >= offset {
				offset = end
				fieldPath = append([]string(nil), path...)
				located = true
			}
		})

		return &std.UnmarshalTypeError{Value: failure.Value, Type: failure.Type, Offset: int64(offset), Struct: jsonRootName(reflect.TypeOf(out), fieldPath), Field: jsonFieldPath(fieldPath)}
	case *alt.InvalidUnmarshalError:
		return &std.InvalidUnmarshalError{Type: failure.Type}
	}

	return err
}

// The library has these two options for its stream decoder only. Its strings point into the
// input, so one that is kept holds the whole document. Unmarshal copies them, and has the
// complete document anyway. The lists are made once: many small texts are read by a call
// of their own.
var (
	keepInvalidUTF8       = alt.DecodePreserveInvalidUTF8()
	useNumber             = optionOf((*alt.Decoder).UseNumber)
	disallowUnknownFields = optionOf((*alt.Decoder).DisallowUnknownFields)

	plainOptions        = []alt.DecodeOptionFunc{keepInvalidUTF8}
	numberOptions       = []alt.DecodeOptionFunc{keepInvalidUTF8, useNumber}
	strictOptions       = []alt.DecodeOptionFunc{keepInvalidUTF8, disallowUnknownFields}
	strictNumberOptions = []alt.DecodeOptionFunc{keepInvalidUTF8, useNumber, disallowUnknownFields}
)

// optionOf returns what set changes in a stream decoder as an option of Unmarshal.
func optionOf(set func(*alt.Decoder)) alt.DecodeOptionFunc {
	decoder := alt.NewDecoder(strings.NewReader("null"))
	set(decoder)
	var changed alt.DecodeOption
	var value any
	if err := decoder.DecodeWithOption(&value, func(option *alt.DecodeOption) { changed = *option }); err != nil {
		panic(err)
	}
	return func(option *alt.DecodeOption) { option.Flags |= changed.Flags }
}

// Decoder uses the standard parser to frame one original JSON value. Decode
// preserves first-value stream behavior and leaves trailing-value policy to its
// caller. Buffered exposes bytes already read beyond the completed value.
type Decoder struct {
	frame         *std.Decoder
	rejectUnknown bool
}

func NewDecoder(reader io.Reader) *Decoder { return &Decoder{frame: std.NewDecoder(reader)} }
func (d *Decoder) Decode(out any) error    { return d.decode(out, false) }

// NumberDecoder is a lossless typed stream whose dynamic numbers stay lexemes.
// It shares Decoder's framing and lifetime; it exposes no mutable number mode.
// Domain normalization belongs to the caller, not this JSON mechanism.
type NumberDecoder struct{ Decoder }

func NewNumberDecoder(reader io.Reader) *NumberDecoder {
	return &NumberDecoder{Decoder: *NewDecoder(reader)}
}
func (d *NumberDecoder) Decode(out any) error { return d.Decoder.decode(out, true) }
func (d *Decoder) decode(out any, numbers bool) error {
	var raw std.RawMessage
	if err := d.frame.Decode(&raw); err != nil {
		return err
	}
	return unmarshal(raw, out, numbers, d.rejectUnknown)
}

// DisallowUnknownFields rejects object fields absent from a typed destination.
func (d *Decoder) DisallowUnknownFields() { d.rejectUnknown = true }

func (d *Decoder) Buffered() io.Reader { return d.frame.Buffered() }
func (d *Decoder) InputOffset() int64  { return d.frame.InputOffset() }

// DecodeValue reads one generic JSON tree with exact Number values. It does
// not consume a following value; callers requiring complete input check EOF.
func (d *Decoder) DecodeValue() (any, error) {
	var raw std.RawMessage
	if err := d.frame.Decode(&raw); err != nil {
		return nil, err
	}
	return decodeValue(raw, false)
}

// UnmarshalValue requires a complete generic JSON value and retains exact
// number lexemes rather than rounding integers through float64.
func UnmarshalValue(raw []byte) (any, error) {
	if !std.Valid(raw) {
		var invalid any
		return nil, std.Unmarshal(raw, &invalid)
	}
	return decodeValue(raw, false)
}

// RawMessage stores standard JSON even when invoked from transient projected
// typed binding. It never exposes internal raw WTF8 as persisted or wire JSON.
type RawMessage []byte

func (r *RawMessage) UnmarshalJSON(raw []byte) error {
	if r == nil {
		return errors.New("jsontext: nil RawMessage receiver")
	}
	*r = append((*r)[:0], projectJSONStrings(raw, opaqueJSON, false).bytes...)
	return nil
}
func (r RawMessage) MarshalJSON() ([]byte, error) {
	if r == nil {
		return []byte("null"), nil
	}
	if !std.Valid(r) {
		var invalid any
		return nil, std.Unmarshal(r, &invalid)
	}
	return r, nil
}

// NumberMap is a dynamic object whose numeric leaves retain exact JSON Numbers.
type NumberMap map[string]any

func (m *NumberMap) UnmarshalJSON(raw []byte) error {
	object, err := decodeNumberContainer[map[string]any](raw, "json: cannot unmarshal non-object into NumberMap")
	if err != nil {
		return err
	}
	if object == nil || *m == nil {
		*m = object
	} else {
		for key, value := range object {
			(*m)[key] = value
		}
	}
	return nil
}

// NumberList is a dynamic array whose numeric leaves retain exact JSON Numbers.
type NumberList []any

func (m *NumberList) UnmarshalJSON(raw []byte) error {
	list, err := decodeNumberContainer[[]any](raw, "json: cannot unmarshal non-array into NumberList")
	if err != nil {
		return err
	}
	*m = list
	return nil
}

// decodeNumberContainer owns exact-number decoding, null and container shape.
// Destination reuse remains the concrete container's assignment policy.
func decodeNumberContainer[T map[string]any | []any](raw []byte, mismatch string) (T, error) {
	var zero T
	value, err := decodeValue(raw, true)
	if err != nil {
		return zero, err
	}
	if value == nil {
		return zero, nil
	}
	typed, ok := value.(T)
	if !ok {
		return zero, errors.New(mismatch)
	}
	return typed, nil
}

func decodeValue(raw []byte, projected bool) (any, error) {
	decoder := std.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	value, err := readValue(decoder, raw, projected, nil, nil)
	if err != nil {
		return nil, err
	}
	if _, err = decoder.Token(); err != io.EOF {
		if err == nil {
			return nil, errors.New("json: trailing JSON value")
		}
		return nil, err
	}
	return value, nil
}

// jsonFieldPath renders the standard library's UnmarshalTypeError.Field: the
// failing value's JSON Pointer tokens, as written in the input (including array
// indices and map keys), joined by "." with RFC 6901 "~0"/"~1" escapes retained.
func jsonFieldPath(path []string) string {
	escaped := make([]string, len(path))
	for i, token := range path {
		escaped[i] = jsonPointerEscaper.Replace(token)
	}
	return strings.Join(escaped, ".")
}

var jsonPointerEscaper = strings.NewReplacer("~", "~0", "/", "~1")

// jsonRootName renders the standard library's UnmarshalTypeError.Struct: the
// root destination's type name after one pointer indirection, or empty when
// the failure is at the root value.
func jsonRootName(root reflect.Type, path []string) string {
	if root == nil || len(path) == 0 {
		return ""
	}
	if root.Kind() == reflect.Pointer {
		root = root.Elem()
	}
	return root.Name()
}

// Encoder writes one standard JSON value followed by a newline. It preserves
// first-write errors and supports the standard HTML escaping selection.
type Encoder struct {
	writer     io.Writer
	escapeHTML bool
}

func NewEncoder(writer io.Writer) *Encoder    { return &Encoder{writer: writer, escapeHTML: true} }
func (e *Encoder) SetEscapeHTML(enabled bool) { e.escapeHTML = enabled }
func (e *Encoder) Encode(value any) error {
	raw, err := marshal(value, e.escapeHTML)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	written, err := e.writer.Write(raw)
	if err == nil && written != len(raw) {
		return io.ErrShortWrite
	}
	return err
}

// TokenReader retains a caller-owned complete buffer for lossless ordered token
// traversal. Its embedded Decoder shares the same framing and typed binding.
type TokenReader struct {
	*Decoder
	raw []byte
}

func NewTokenReader(raw []byte) *TokenReader {
	return &TokenReader{Decoder: NewDecoder(bytes.NewReader(raw)), raw: raw}
}
func (d *TokenReader) Token() (any, error) { return readJSONToken(d.frame, d.raw, false) }
func (d *TokenReader) More() bool          { return d.frame.More() }
