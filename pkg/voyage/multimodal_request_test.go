package voyage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math/rand/v2"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func pictureInput(data ...string) []MultimodalInput {
	var parts []MultimodalPart
	for _, one := range data {
		parts = append(parts, MultimodalPart{Type: "image_base64", ImageBase64: "data:image/png;base64," + one})
	}
	return []MultimodalInput{{Content: parts}}
}

// Whatever a provider writes about pictures, 8 characters in a row of their data never
// stay, everything else does, and it comes to an end.
func TestWithoutImageDataAgainstRandomTexts(t *testing.T) {
	const mark = "\x00"
	random := rand.New(rand.NewPCG(1382, 73))
	prose := []string{"cannot read ", "the image is too small", `{"detail": "`, `"}`, " ... ", "REDACTED", "<REDACTED>", "data:image/png;base64,", "/", `\/`, `\`, "é", "AAAA", "16 million pixels, "}
	for round := range 3000 {
		var data []string
		for range 1 + random.IntN(3) {
			raw := make([]byte, random.IntN(200))
			for i := range raw {
				raw[i] = byte(random.Uint32())
			}
			one := base64.StdEncoding.EncodeToString(raw)
			switch random.IntN(4) {
			case 0:
				one = "REDACTED" + one
			case 1:
				one = strings.Repeat("A", 4*random.IntN(40)) + one
			}
			data = append(data, one)
		}
		var written strings.Builder
		for range random.IntN(12) {
			if one := data[random.IntN(len(data))]; random.IntN(2) == 0 && len(one) > 0 {
				begin := random.IntN(len(one))
				piece := one[begin : begin+random.IntN(len(one)-begin)+1]
				if random.IntN(2) == 0 {
					piece = strings.ReplaceAll(piece, "/", `\/`)
				}
				written.WriteString(piece)
			} else {
				written.WriteString(prose[random.IntN(len(prose))])
			}
		}
		text := written.String()

		// The same by the plainest means: each piece of the text is looked up by itself.
		var view []byte
		var from []int
		for i := range len(text) {
			if !strings.HasPrefix(text[i:], `\/`) {
				view, from = append(view, text[i]), append(from, i)
			}
		}
		remove := make([]bool, len(text)+1)
		for i := 0; i+imagePiece <= len(view); i++ {
			for _, one := range data {
				if strings.Contains(one, string(view[i:i+imagePiece])) {
					for at := from[i]; at <= from[i+imagePiece-1]; at++ {
						remove[at] = true
					}
				}
			}
		}
		want := ""
		for i := range len(text) {
			if !remove[i] {
				want += text[i : i+1]
			} else if i == 0 || !remove[i-1] {
				want += mark
			}
		}
		require.Equal(t, strings.ReplaceAll(want, mark, "<REDACTED>"), withoutImageData(t.Context(), text, pictureInput(data...)), "round %d: %q of %q", round, text, data)
	}
}

func TestWithoutImageDataEnds(t *testing.T) {
	large := strings.Repeat("REDACTED", 3_300_000)
	for name, text := range map[string]string{
		"a picture that begins like the mark": "bad image REDACTEDREDACTED",
		"the longest text":                    strings.Repeat("REDACTED", 512),
		"the same letter":                     strings.Repeat("A", 4096),
	} {
		started := time.Now()
		clean := withoutImageData(t.Context(), text, pictureInput(large, strings.Repeat("A", 26_000_000)))
		require.Less(t, time.Since(started), 10*time.Second, name)
		require.Contains(t, []string{"<REDACTED>", "bad image <REDACTED>"}, clean, name)
	}
	ended, end := context.WithCancel(t.Context())
	end()
	require.Equal(t, "<REDACTED>", withoutImageData(ended, "bad image iVBORw0K", pictureInput("iVBORw0KGgo=")))
	require.Equal(t, "bad image", withoutImageData(t.Context(), "bad image", nil))
}

// The length of each string counts, whatever it holds, and nothing is read to count it.
func TestRequestIsCountedBeforeItIsRead(t *testing.T) {
	long := strings.Repeat("a", 60_000_000)
	const enough = MultimodalMaxBytes/MultimodalMaxParts + 1
	short := strings.Repeat("a", enough)
	for name, part := range map[string]func(string) any{
		"text": func(s string) any { return map[string]any{"type": "text", "text": s} },
		"address": func(s string) any {
			return map[string]any{"type": "image_url", "image_url": "https://example.com/" + s}
		},
		"base64": func(s string) any {
			return map[string]any{"type": "image_base64", "image_base64": "data:image/png;base64," + s}
		},
		"base64, no prefix": func(s string) any { return map[string]any{"type": "image_base64", "image_base64": s} },
		"type":              func(s string) any { return map[string]any{"type": s} },
		"unknown key":       func(s string) any { return map[string]any{"type": "text", "caption": s} },
		"map of texts":      func(s string) any { return map[string]string{"type": "text", "text": s} },
		"part":              func(s string) any { return MultimodalPart{Type: "text", Text: s} },
	} {
		for size, text := range map[string]string{"long": long, "short": short} {
			t.Run(name+"/"+size, func(t *testing.T) {
				one := part(text)
				parts := make([]any, MultimodalMaxParts)
				for i := range parts {
					parts[i] = one
				}
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				started := time.Now()
				_, err := CheckMultimodalRequest(parts)
				took := time.Since(started)
				runtime.ReadMemStats(&after)
				require.ErrorContains(t, err, "content parts need more than the limit of 30000000 bytes for one embedding")
				require.Less(t, len(err.Error()), 200)
				require.Less(t, took, 2*time.Second)
				require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<20))
			})
		}
	}
	_, err := CheckMultimodalRequest(make([]any, MultimodalMaxParts+1))
	require.ErrorContains(t, err, "32001 content parts are over the limit of 32000")

	// Within the limits the parts are judged: also as many as there can be.
	words := make([]any, MultimodalMaxParts)
	for i := range words {
		words[i] = map[string]any{"type": "text", "text": "red teapot"}
	}
	input, err := CheckMultimodalRequest(words)
	require.NoError(t, err)
	require.Len(t, input.Content, MultimodalMaxParts)
	for message, value := range map[string]any{
		"must be a list":              "[]",
		"at least one part":           []any{},
		"part 1 is not a map":         []any{words[0], "red teapot"},
		"part 0: text is not a text":  []any{map[string]any{"type": "text", "text": []any{long}}},
		"part 0: type is not a text":  []any{map[string]any{"type": []byte(long)}},
		`the unknown key "caption"`:   []any{map[string]any{"type": "text", "caption": "teapot"}},
		"not a valid image data URI":  []any{map[string]any{"type": "image_base64", "image_base64": strings.Repeat("a", 1000)}},
		"part 0 is not a valid image": []any{map[string]any{"type": "image_url", "image_url": "teapot"}},
	} {
		_, err := CheckMultimodalRequest(value)
		require.ErrorContains(t, err, message)
	}
}

// What a stored node could hold before is still taken.
func TestStoredContentIsTakenAsBefore(t *testing.T) {
	when := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	for name, value := range map[string]any{
		"date":            []any{map[string]any{"type": "text", "text": when}},
		"letter case":     []any{map[string]any{"Type": "text", "TEXT": "2026-12-29T00:00:00Z"}},
		"null":            []any{map[string]any{"type": "text", "text": when, "image_url": nil}},
		"list of maps":    []map[string]any{{"type": "text", "text": when}},
		"map of texts":    []any{map[string]string{"type": "text", "text": "2026-12-29T00:00:00Z"}},
		"JSON":            `[{"type":"text","text":"2026-12-29T00:00:00Z","image_url":null}]`,
		"more after JSON": `[{"type":"text","text":"2026-12-29T00:00:00Z"}] x`,
	} {
		input, err := CheckMultimodalInput(value) // what the worker asks
		require.NoError(t, err, name)
		require.Equal(t, []MultimodalPart{{Type: "text", Text: "2026-12-29T00:00:00Z"}}, input.Content, name)
	}
	_, err := CheckMultimodalInput([]any{map[string]any{"type": "text", "text": 5}})
	require.ErrorContains(t, err, "text is not a text")
}

// The request is what encoding/json would write, whatever the texts hold and wherever they
// are cut, and its length is what was counted.
func TestMultimodalRequestIsWrittenAsCounted(t *testing.T) {
	random := rand.New(rand.NewPCG(1382, 3))
	signs := []string{"a", `"`, `\`, "/", "<", ">", "&", "\n", "\r", "\t", "\x00", "\x1f", "\x7f", "\x80", "\xbf", "\xc3", "\xe2\x82", "\xed\xa0\x80", "\xf0\x9f\x98", "\xff", "é", "€", "\u2028", "\u2029", "\ufffd", "\U0001F600"}
	text := func() string {
		switch random.IntN(6) {
		case 0:
			return ""
		case 1:
			return strings.Repeat(signs[random.IntN(len(signs))], random.IntN(40_000))
		}
		var text strings.Builder
		for range random.IntN(300) {
			text.WriteString(strings.Repeat(signs[random.IntN(len(signs))], 1+random.IntN(1+random.IntN(400))))
		}
		return text.String()
	}
	for range 400 {
		request := multimodalRequest{inputType: "query", model: text(), outputDimension: random.IntN(2) * 1024, truncation: random.IntN(2) == 0}
		for range 1 + random.IntN(3) {
			parts := make([]MultimodalPart, 1+random.IntN(3))
			for i := range parts {
				parts[i] = MultimodalPart{Type: text(), Text: text(), ImageURL: text(), ImageBase64: text()}
			}
			request.inputs = append(request.inputs, MultimodalInput{Content: parts})
		}
		fields := map[string]any{"input_type": request.inputType, "inputs": request.inputs, "model": request.model, "truncation": request.truncation}
		if request.outputDimension > 0 {
			fields["output_dimension"] = request.outputDimension
		}
		var want bytes.Buffer
		encoder := json.NewEncoder(&want)
		encoder.SetEscapeHTML(false)
		require.NoError(t, encoder.Encode(fields))
		body, err := request.body()
		require.NoError(t, err)
		whole := bytes.TrimSuffix(want.Bytes(), []byte("\n"))
		if !bytes.Equal(whole, body) {
			at := 0
			for at < min(len(whole), len(body)) && whole[at] == body[at] {
				at++
			}
			t.Fatalf("from %d of %d and %d: %.80q instead of %.80q, after %q", at, len(body), len(whole), body[at:], whole[at:], body[max(0, at-40):at])
		}
		request.maximumSize = len(body)
		same, err := request.body()
		require.NoError(t, err, "a request of the maximum size")
		require.Len(t, same, len(body))
		request.maximumSize--
		none, err := request.body()
		require.ErrorContains(t, err, "need more than the limit")
		require.Nil(t, none)
	}
}

func TestTextIsCutBetweenCharacters(t *testing.T) {
	for _, tc := range []struct {
		text     string
		end, cut int
	}{
		{"abcdef", 3, 3}, {"abc", 3, 3}, {"abé", 3, 2}, {"a€b", 2, 1}, {"a€b", 3, 1}, {"a€b", 4, 4},
		{"a\U0001F600b", 2, 1}, {"a\U0001F600b", 4, 1}, {"a\U0001F600b", 5, 5},
		{"a\U0001F600\xbf\xbf\xbf", 6, 6}, {"a\U0001F600\xbf\xbf\xbf", 7, 7}, // a whole one before stray bytes
		{"a\xf0\x9f\x98b", 3, 3}, {"\x80\x80\x80\x80\x80", 4, 4},
	} {
		require.Equal(t, tc.cut, cutBefore(tc.text, tc.end), "%q at %d", tc.text, tc.end)
	}
}

// The address of a picture is judged as url.Parse judges it, without a copy of its path.
func TestImageURLIsJudgedAsParsed(t *testing.T) {
	parsed := func(value string) bool {
		parsed, err := url.Parse(value)
		return err == nil && parsed.Hostname() != "" && parsed.User == nil && parsed.Fragment == "" &&
			(parsed.Scheme == "https" || parsed.Scheme == "http")
	}
	random := rand.New(rand.NewPCG(1382, 74))
	begin := []string{"https://", "http://", "HTTPS://", "https:/", "https:", "//", "ftp://", "http\u017f://", "httpx://", "://", " https://", ""}
	pieces := []string{"example.com", "h", ":443", ":", ":x", "[::1]", "[", "]", "@", "u:p@", "/", "//", "://", "?", "#", "%", "%4", "%41", "%zz", "%+1", "%C3%A9", "%25en0", "é", "\u2028", "\xff", "\x00", "\x1f", "\x7f", "\n", "\\", `"`, " ", "a", "*", ".."}
	accepted := 0
	for range 200_000 {
		value := begin[random.IntN(3+random.IntN(len(begin)-2))]
		for range random.IntN(7) {
			value += pieces[random.IntN(1+random.IntN(len(pieces)))]
		}
		want := parsed(value)
		if want {
			accepted++
		}
		require.Equal(t, want, validMultimodalImageURL(value), "%q", value)
	}
	require.Greater(t, accepted, 10_000)
	require.False(t, validMultimodalImageURL("https://"+strings.Repeat("a", maxImageHost+1)+"/"), "no host has such a name")
}

func TestImageURLIsJudgedWithoutACopy(t *testing.T) {
	for _, sign := range []string{"a", `"`, "é", "%41"} {
		long := "https://example.com/" + strings.Repeat(sign, 1_000_000)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		require.True(t, validMultimodalImageURL(long))
		runtime.ReadMemStats(&after)
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(100_000), sign)
	}
}
