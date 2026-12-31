package voyage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/observability"
)

const (
	// DefaultMultimodalModel is Voyage's current recommended multimodal model.
	DefaultMultimodalModel = "voyage-multimodal-3.5"
	// MultimodalContentProperty is the managed-node property containing an
	// ordered JSON array of Voyage text and image parts.
	MultimodalContentProperty = "_embedding_content"
	// MultimodalMaxInputs is Voyage's request-level input limit.
	MultimodalMaxInputs            = 1000
	multimodalMaxDecodedImageBytes = 20_000_000
)

type validationError struct{ message string }

func (e validationError) Error() string   { return e.message }
func (e validationError) Retryable() bool { return false }

func invalidMultimodal(format string, args ...any) error {
	return validationError{message: fmt.Sprintf(format, args...)}
}

var errNotAList = invalidMultimodal("multimodal content must be a list of parts")

// MultimodalPart is one text, remote image, or base64 data-URI image. Voyage
// fetches remote URLs; NornicDB never dereferences them.
type MultimodalPart struct {
	Type        string `json:"type"`
	Text        string `json:"text,omitempty"`
	ImageURL    string `json:"image_url,omitempty"`
	ImageBase64 string `json:"image_base64,omitempty"`
}

// MultimodalInput preserves the ordered content that produces one vector.
type MultimodalInput struct {
	Content []MultimodalPart `json:"content"`
}

// Parts returns the content of an input, checked or not.
func (i MultimodalInput) Parts() []MultimodalPart { return i.Content }

// CheckedMultimodalInput is an input whose parts CheckMultimodalInput has accepted. The
// client does not read its pictures again.
type CheckedMultimodalInput struct {
	MultimodalInput
	checked bool
	limited bool // from a caller: its request keeps to MultimodalMaxBytes
}

// CheckMultimodalInput reads and validates a managed node's structured content. It accepts
// either a JSON array or the equivalent Go slice value.
func CheckMultimodalInput(value any) (CheckedMultimodalInput, error) {
	return checkParts(readMultimodalContent(value, true))
}

// The limits of one list that a caller hands over, NornicDB's own: Voyage documents no sum
// in bytes for one input. They leave room for its largest picture, 20 MB or 26.7 MB in
// base64. One input holds 32,000 tokens, so no more parts than that.
const (
	MultimodalMaxParts = 32_000
	MultimodalMaxBytes = 30_000_000
)

func errOverMultimodalLimit(parts int) error {
	return invalidMultimodal("%d content parts need more than the limit of %d bytes for one embedding", parts, MultimodalMaxBytes)
}

// CheckMultimodalRequest reads and validates a list that a caller hands over for one
// vector. The same text can stand in a list many times without taking memory for it. So a
// list whose strings alone are longer than the limit is refused before any is read; JSON
// makes none shorter. The input carries the limit on to the request itself.
func CheckMultimodalRequest(value any) (CheckedMultimodalInput, error) {
	list, ok := convert.ReadList(value)
	if !ok {
		return CheckedMultimodalInput{}, errNotAList
	}
	if list.Len() > MultimodalMaxParts {
		return CheckedMultimodalInput{}, invalidMultimodal("%d content parts are over the limit of %d for one embedding", list.Len(), MultimodalMaxParts)
	}
	size := 0
	for index := range list.Len() {
		if size += partLength(list.At(index)); size > MultimodalMaxBytes {
			return CheckedMultimodalInput{}, errOverMultimodalLimit(list.Len())
		}
	}
	input, err := checkParts(readMultimodalContent(value, false))
	input.limited = err == nil
	return input, err
}

// partLength is the length of the strings that a part holds, whatever is in them. What is
// no string has none and is refused by its type afterwards.
func partLength(value any) (length int) {
	switch part := value.(type) {
	case MultimodalPart:
		return len(part.Text) + len(part.ImageURL) + len(part.ImageBase64)
	case map[string]string:
		for _, text := range part {
			length += len(text)
		}
	case map[string]any:
		for _, entry := range part {
			text, _ := entry.(string)
			length += len(text)
		}
	}
	return length
}

func checkParts(parts []MultimodalPart, err error) (CheckedMultimodalInput, error) {
	if err != nil {
		return CheckedMultimodalInput{}, err
	}
	if err := ValidateMultimodalContent(parts); err != nil {
		return CheckedMultimodalInput{}, err
	}
	return CheckedMultimodalInput{MultimodalInput: MultimodalInput{Content: parts}, checked: true}, nil
}

// readMultimodalContent reads the shape of the parts. It shares their texts with value.
// stored content can hold values that JSON writes as a text, such as a date, and takes them so.
func readMultimodalContent(value any, stored bool) ([]MultimodalPart, error) {
	if raw, ok := value.(string); ok {
		value = nil
		if err := json.NewDecoder(strings.NewReader(raw)).Decode(&value); err != nil {
			return nil, invalidMultimodal("decode multimodal content: %v", err)
		}
	}
	list, ok := convert.ReadList(value)
	if !ok {
		return nil, errNotAList
	}
	parts := make([]MultimodalPart, list.Len())
	for index := range parts {
		if err := readMultimodalPart(index, list.At(index), stored, &parts[index]); err != nil {
			return nil, err
		}
	}
	return parts, nil
}

// readMultimodalPart reads the names of a part as encoding/json does: in any letter case.
func readMultimodalPart(index int, value any, stored bool, part *MultimodalPart) error {
	entries := map[string]any{}
	switch typed := value.(type) {
	case MultimodalPart:
		*part = typed
	case map[string]any:
		entries = typed
	case map[string]string:
		for key, text := range typed {
			entries[key] = text
		}
	default:
		return invalidMultimodal("multimodal content part %d is not a map", index)
	}
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		var field *string
		switch {
		case strings.EqualFold(key, "type"):
			field = &part.Type
		case strings.EqualFold(key, "text"):
			field = &part.Text
		case strings.EqualFold(key, "image_url"):
			field = &part.ImageURL
		case strings.EqualFold(key, "image_base64"):
			field = &part.ImageBase64
		default:
			return invalidMultimodal("multimodal content part %d has the unknown key %.32q", index, key)
		}
		switch text := entries[key].(type) {
		case string:
			*field = text
		case nil:
		default:
			if !stored || !readAsText(text, field) {
				return invalidMultimodal("multimodal content part %d: %s is not a text", index, strings.ToLower(key))
			}
		}
	}
	return nil
}

func readAsText(value any, text *string) bool {
	data, err := json.Marshal(value)
	return err == nil && json.Unmarshal(data, text) == nil
}

// ValidateMultimodalContent enforces the deterministic portion of Voyage's
// request contract. Pixel and token counts remain provider-authoritative.
func ValidateMultimodalContent(parts []MultimodalPart) error {
	if len(parts) == 0 {
		return invalidMultimodal("multimodal content must contain at least one part")
	}
	usesURL, usesBase64 := false, false
	for index, part := range parts {
		switch part.Type {
		case "text":
			if strings.TrimSpace(part.Text) == "" || part.ImageURL != "" || part.ImageBase64 != "" {
				return invalidMultimodal("multimodal content part %d is not valid text", index)
			}
		case "image_url":
			if part.Text != "" || part.ImageBase64 != "" || !validMultimodalImageURL(part.ImageURL) {
				return invalidMultimodal("multimodal content part %d is not a valid image URL", index)
			}
			usesURL = true
		case "image_base64":
			if part.Text != "" || part.ImageURL != "" || !validMultimodalImageDataURI(part.ImageBase64) {
				return invalidMultimodal("multimodal content part %d is not a valid image data URI", index)
			}
			usesBase64 = true
		default:
			return invalidMultimodal("multimodal content part %d has unsupported type %.32q", index, part.Type)
		}
	}
	if usesURL && usesBase64 {
		return invalidMultimodal("multimodal content cannot mix URL and base64 representations in one request")
	}
	return nil
}

// imagePiece is the length of the pieces by which a provider's text is compared with the
// pictures that were sent. By chance prose does not hold 8 characters of base64 data.
const imagePiece = 8

// withoutImageData removes image data from a provider's error, which ends up in logs,
// traces and the answers of clients. No imagePiece characters in a row of a picture that was
// sent stay, also with their slashes escaped as some JSON writers do; the rest is unchanged.
// It passes once over the text and once over the pictures.
func withoutImageData(ctx context.Context, text string, inputs []MultimodalInput) string {
	// The text without the backslashes before slashes, and where each byte was.
	view, from := make([]byte, 0, len(text)), make([]int, 0, len(text))
	for i := range len(text) {
		if text[i] != '\\' || i+1 == len(text) || text[i+1] != '/' {
			view, from = append(view, text[i]), append(from, i)
		}
	}
	// All pieces of the text with their places. maybe tells most pieces of a picture
	// without a look into the map.
	pieces := make(map[uint64][]int, len(view))
	var maybe [1 << 16]bool
	place := func(piece uint64) uint64 { return piece * 0x9E3779B97F4A7C15 >> 48 }
	var piece uint64
	for i, char := range view {
		if piece = piece<<8 | uint64(char); i >= imagePiece-1 {
			pieces[piece] = append(pieces[piece], i)
			maybe[place(piece)] = true
		}
	}
	remove := make([]bool, len(text))
	for _, input := range inputs {
		for _, part := range input.Content {
			if ctx.Err() != nil {
				return observability.RedactedPlaceholder()
			}
			_, data, _ := strings.Cut(part.ImageBase64, ",")
			for i := range len(data) {
				if piece = piece<<8 | uint64(data[i]); i < imagePiece-1 || !maybe[place(piece)] {
					continue
				}
				for _, end := range pieces[piece] {
					for at := from[end-imagePiece+1]; at <= from[end]; at++ {
						remove[at] = true
					}
				}
				delete(pieces, piece)
			}
		}
	}
	var clean strings.Builder
	for i := range len(text) {
		if !remove[i] {
			clean.WriteByte(text[i])
		} else if i == 0 || !remove[i-1] {
			clean.WriteString(observability.RedactedPlaceholder())
		}
	}
	return clean.String()
}

// maxImageHost is more than any name of a host and its port need.
const maxImageHost = 1000

// validMultimodalImageURL accepts what url.Parse does, for a picture on a host. url.Parse
// writes the path anew, up to three times as long, so it only gets what stands before it.
func validMultimodalImageURL(value string) bool {
	scheme, rest, _ := strings.Cut(value, "://")
	host := strings.IndexAny(rest, "/?#")
	if host < 0 {
		host = len(rest)
	}
	if len(scheme) > len("https") || host > maxImageHost {
		return false
	}
	parsed, err := url.Parse(value[:len(value)-len(rest)+host])
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Scheme != "https" && parsed.Scheme != "http" {
		return false
	}
	rest, fragment, _ := strings.Cut(rest[host:], "#")
	if fragment != "" || strings.ContainsFunc(rest, func(char rune) bool { return char < ' ' || char == 0x7f }) {
		return false
	}
	path, _, _ := strings.Cut(rest, "?")
	for {
		var escaped bool
		if _, path, escaped = strings.Cut(path, "%"); !escaped {
			return true
		}
		if len(path) < 2 {
			return false
		}
		if _, err := strconv.ParseUint(path[:2], 16, 8); err != nil {
			return false
		}
	}
}

func validMultimodalImageDataURI(value string) bool {
	header, encoded, ok := strings.Cut(value, ",")
	if !ok || encoded == "" {
		return false
	}
	switch header {
	case "data:image/png;base64", "data:image/jpeg;base64", "data:image/webp;base64", "data:image/gif;base64":
	default:
		return false
	}
	if len(encoded) > base64.StdEncoding.EncodedLen(multimodalMaxDecodedImageBytes) {
		return false
	}
	size, ok := decodedImageSize(encoded)
	return ok && size > 0 && size <= multimodalMaxDecodedImageBytes
}

// decodedImageSize decodes base64 in pieces, only to check it.
func decodedImageSize(encoded string) (size int, valid bool) {
	strict := base64.StdEncoding.Strict()
	if strings.ContainsAny(encoded, "\r\n") { // the decoder skips line ends
		decoded, err := strict.DecodeString(encoded)
		return len(decoded), err == nil
	}
	var source [4096]byte
	var decoded [len(source) / 4 * 3]byte
	for {
		n, err := strict.Decode(decoded[:], source[:copy(source[:], encoded)])
		if size += n; err != nil {
			return size, false
		}
		if len(encoded) <= len(source) {
			return size, true
		}
		if n < len(decoded) { // padding before the end
			return size, false
		}
		encoded = encoded[len(source):]
	}
}

// validateMultimodalInputs returns the inputs in the form in which they are sent, and
// whether their request has a limit.
func validateMultimodalInputs(inputs []any) (typed []MultimodalInput, limited bool, err error) {
	if len(inputs) == 0 || len(inputs) > MultimodalMaxInputs {
		return nil, false, invalidMultimodal("multimodal request must contain 1 to %d inputs", MultimodalMaxInputs)
	}
	typed = make([]MultimodalInput, len(inputs))
	for index, input := range inputs {
		switch input := input.(type) {
		case CheckedMultimodalInput:
			typed[index], limited = input.MultimodalInput, limited || input.limited
			if input.checked {
				continue
			}
		case MultimodalInput:
			typed[index] = input
		default:
			data, err := json.Marshal(input)
			if err != nil {
				return nil, false, invalidMultimodal("encode multimodal input %d: %v", index, err)
			}
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&typed[index]); err != nil {
				return nil, false, invalidMultimodal("decode multimodal input %d: %v", index, err)
			}
		}
		if err := ValidateMultimodalContent(typed[index].Content); err != nil {
			return nil, false, invalidMultimodal("multimodal input %d: %v", index, err)
		}
	}
	return typed, limited, nil
}
