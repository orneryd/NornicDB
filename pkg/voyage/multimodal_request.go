package voyage

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"unicode/utf8"
)

// multimodalRequest writes the body of a multimodal request, for the embedding worker and
// for a call alike.
type multimodalRequest struct {
	inputs                       []MultimodalInput
	inputType, model             string
	outputDimension, maximumSize int
	truncation                   bool
}

// body returns the request in memory. It is written twice by the same function: to a counter,
// which ends at the maximum size, and then into a buffer of the counted length. So no
// request is longer than its limit, whatever is in it, and one over the limit is never built.
func (r multimodalRequest) body() ([]byte, error) {
	size := &byteCounter{maximum: r.maximumSize}
	if err := r.write(size); err != nil {
		if errors.Is(err, errCounterFull) {
			parts := 0
			for _, input := range r.inputs {
				parts += len(input.Content)
			}
			return nil, errOverMultimodalLimit(parts)
		}
		return nil, err
	}
	body := bytes.NewBuffer(make([]byte, 0, size.count))
	err := r.write(body)
	return body.Bytes(), err
}

func (r multimodalRequest) write(to io.Writer) error {
	w := newJSONWriter(to)
	w.raw(`{"input_type":`)
	w.text(r.inputType)
	w.raw(`,"inputs":[`)
	for index, input := range r.inputs {
		if index > 0 {
			w.raw(",")
		}
		w.raw(`{"content":[`)
		for index, part := range input.Content {
			if index > 0 {
				w.raw(",")
			}
			w.raw(`{"type":`)
			w.text(part.Type)
			for _, field := range [...]struct{ name, text string }{
				{`,"text":`, part.Text}, {`,"image_url":`, part.ImageURL}, {`,"image_base64":`, part.ImageBase64},
			} {
				if field.text != "" {
					w.raw(field.name)
					w.text(field.text)
				}
			}
			w.raw("}")
		}
		w.raw("]}")
	}
	w.raw(`],"model":`)
	w.text(r.model)
	if r.outputDimension > 0 {
		w.raw(`,"output_dimension":` + strconv.Itoa(r.outputDimension))
	}
	w.raw(`,"truncation":` + strconv.FormatBool(r.truncation) + "}")
	return w.err
}

var errCounterFull = errors.New("over the maximum")

type byteCounter struct{ count, maximum int } // a maximum of zero is none

func (c *byteCounter) Write(p []byte) (int, error) {
	if c.count += len(p); c.maximum > 0 && c.count > c.maximum {
		return 0, errCounterFull
	}
	return len(p), nil
}

// jsonWriter writes JSON with texts of any length in pieces, as encoding/json writes them at
// once, but without the escapes for HTML. After an error it does nothing.
type jsonWriter struct {
	to      io.Writer
	piece   bytes.Buffer
	encoder *json.Encoder
	err     error
}

func newJSONWriter(to io.Writer) *jsonWriter {
	w := &jsonWriter{to: to}
	w.encoder = json.NewEncoder(&w.piece)
	w.encoder.SetEscapeHTML(false)
	return w
}

func (w *jsonWriter) raw(text string) {
	if w.err == nil {
		_, w.err = io.WriteString(w.to, text)
	}
}

func (w *jsonWriter) text(text string) {
	const piece = 32 << 10
	w.raw(`"`)
	for len(text) > 0 && w.err == nil {
		end := cutBefore(text, min(piece, len(text)))
		w.piece.Reset()
		if w.err = w.encoder.Encode(text[:end]); w.err == nil {
			quoted := w.piece.Bytes() // with quotation marks and a line end
			_, w.err = w.to.Write(quoted[1 : len(quoted)-2])
		}
		text = text[end:]
	}
	w.raw(`"`)
}

// cutBefore returns end, or the start of the character that reaches across it. Bytes that
// are no UTF-8 can be cut anywhere: each is replaced by itself.
func cutBefore(text string, end int) int {
	for back := 1; end < len(text) && back < utf8.UTFMax && back < end; back++ {
		if utf8.RuneStart(text[end-back]) {
			if _, size := utf8.DecodeRuneInString(text[end-back:]); size > back {
				return end - back
			}
			break
		}
	}
	return end
}
