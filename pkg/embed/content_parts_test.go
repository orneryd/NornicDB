package embed

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const testPictureURI = "data:image/png;base64,iVBORw0KGgo="

func contentParts() []any {
	return []any{
		map[string]any{"type": "text", "text": "a red teapot"},
		map[string]any{"type": "image_base64", "image_base64": testPictureURI},
		map[string]any{"type": "text", "text": "seen from the left"},
	}
}

// contentServer stands in for the provider: it keeps the requests, and its vector depends
// on all of the request but the input type.
func contentServer(t *testing.T, mode string) (*VoyageEmbedder, *[]map[string]any) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		requests = append(requests, body)
		content, _ := json.Marshal(body["inputs"])
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"index": 0, "embedding": []float32{float32(len(content)), 1}}}})
	}))
	t.Cleanup(server.Close)
	embedder, err := NewVoyage(&Config{APIURL: server.URL, APIKey: "mock-only", Dimensions: 2, Mode: mode})
	require.NoError(t, err)
	return embedder, &requests
}

func TestContentIsEmbeddedAsTheWorkersDocument(t *testing.T) {
	embedder, requests := contentServer(t, VoyageModeMultimodal)
	for name, wrap := range map[string]Embedder{
		"provider": embedder, "cached": NewCachedEmbedder(embedder, 4), "traced": NewTracedEmbedder(NewCachedEmbedder(embedder, 4)),
	} {
		t.Run(name, func(t *testing.T) {
			*requests = nil
			worker, err := InBackground(wrap).SendProperties(t.Context(), func() error { return nil }, "unused", map[string]any{"_embedding_content": contentParts()}, 512, 0)
			require.NoError(t, err)
			content := wrap.(ContentEmbedder)
			require.True(t, content.TakesContent())
			for range 2 {
				vector, err := content.EmbedContent(t.Context(), contentParts(), InputTypeDocument)
				require.NoError(t, err)
				require.Equal(t, worker.Embeddings, [][]float32{vector})
			}
			_, err = content.EmbedContent(t.Context(), contentParts(), InputTypeQuery)
			require.NoError(t, err)
			sent := *requests
			require.Len(t, sent, 4, "nothing is kept")
			require.Equal(t, []any{map[string]any{"content": contentParts()}}, sent[0]["inputs"])
			require.Equal(t, sent[0], sent[1])
			require.Equal(t, sent[0], sent[2])
			require.Equal(t, "document", sent[0]["input_type"])
			require.Equal(t, "query", sent[3]["input_type"])
			sent[3]["input_type"] = "document"
			require.Equal(t, sent[0], sent[3], "a question differs in its input type only")
		})
	}
}

func TestContentIsRefusedBeforeARequest(t *testing.T) {
	for _, mode := range []string{VoyageModeText, VoyageModeContextualized} {
		embedder, requests := contentServer(t, mode)
		for _, provider := range []Embedder{embedder, NewCachedEmbedder(embedder, 4), NewTracedEmbedder(embedder)} {
			require.False(t, provider.(ContentEmbedder).TakesContent())
			_, err := provider.(ContentEmbedder).EmbedContent(t.Context(), contentParts(), InputTypeQuery)
			require.ErrorContains(t, err, "takes text only")
		}
		require.Empty(t, *requests)
	}
	other := NewCachedEmbedder(NewOllama(nil), 4)
	require.False(t, other.TakesContent())
	_, err := other.EmbedContent(t.Context(), contentParts(), InputTypeQuery)
	require.ErrorContains(t, err, "takes text only")

	embedder, requests := contentServer(t, VoyageModeMultimodal)
	for _, tc := range []struct {
		parts   any
		message string
	}{
		{[]any{}, "at least one part"},
		{[]any{testPictureURI}, "part 0 is not a map"},
		{[]any{map[string]any{"type": "text", "text": " "}}, "part 0 is not valid text"},
		{[]any{map[string]any{"type": "text", "text": "a"}, map[string]any{"type": "image_url", "image_url": "file:///teapot.png"}}, "part 1 is not a valid image URL"},
		{[]any{map[string]any{"type": "image_base64", "image_base64": "iVBORw0KGgo="}}, "part 0 is not a valid image data URI"},
		{[]any{map[string]any{"type": "image_base64", "image_base64": testPictureURI}, map[string]any{"type": "image_url", "image_url": "https://example.com/teapot.png"}}, "cannot mix"},
		{[]any{map[string]any{"type": "picture"}}, `unsupported type "picture"`},
		{[]any{map[string]any{"type": "text", "caption": "a"}}, `part 0 has the unknown key "caption"`},
		{[]any{map[string]any{"type": "data:image/png;base64," + strings.Repeat("A", 100)}}, "unsupported type"},
		{[]any{map[string]any{strings.Repeat("A", 500): "x"}}, "unknown key"},
		{[]any{map[string]any{"type": "text", "text": 5}}, "part 0: text is not a text"},
		{make([]any, 32_001), "32001 content parts are over the limit of 32000"},
	} {
		_, err := embedder.EmbedContent(t.Context(), tc.parts, InputTypeQuery)
		require.ErrorContains(t, err, tc.message)
		require.NotContains(t, err.Error(), "iVBOR")
		require.NotContains(t, err.Error(), strings.Repeat("A", 40))
	}
	require.Empty(t, *requests)
}

// A provider can repeat its input in an error. The picture stays out of the error, and so
// out of the log and the trace, for the worker as well as for a call.
func TestProviderErrorHoldsNoPicture(t *testing.T) {
	picture := "data:image/png;base64," + strings.Repeat("iVBORw0K+/Gg", 200)
	var answer string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, answer, http.StatusBadRequest)
	}))
	defer server.Close()
	embedder, err := NewVoyage(&Config{APIURL: server.URL, APIKey: "mock-only", Dimensions: 2, Mode: VoyageModeMultimodal})
	require.NoError(t, err)
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	defer otel.SetTracerProvider(previous)
	traced := NewTracedEmbedder(embedder)
	parts := []any{map[string]any{"type": "image_base64", "image_base64": picture}}
	quoted, _ := json.Marshal(map[string]any{"detail": "the image is too small", "input": picture})
	for name, text := range map[string]string{
		"json":          string(quoted),
		"plain":         "the image is too small: " + picture,
		"slash escaped": strings.ReplaceAll(string(quoted), "/", `\/`),
		"a part of it":  "the image is too small: ..." + picture[1000:1500],
		"its beginning": "the image is too small: iVBORw0K+/GgiVBO... of 2400",
	} {
		t.Run(name, func(t *testing.T) {
			answer = text
			_, called := traced.EmbedContent(t.Context(), parts, InputTypeQuery)
			_, worked := traced.EmbedDocumentPropertyBatchChunks(t.Context(), []string{""}, []map[string]any{{"_embedding_content": parts}}, 0, 0)
			for _, err := range []error{called, worked} {
				require.ErrorContains(t, err, "the image is too small")
				require.ErrorContains(t, err, "400")
				require.NotContains(t, err.Error(), "iVBOR")
				require.False(t, IsRetryableError(err))
			}
		})
	}
	require.Len(t, recorder.Ended(), 10)
	for _, span := range recorder.Ended() {
		require.NotContains(t, span.Status().Description, "iVBOR")
		for _, event := range span.Events() {
			for _, attribute := range event.Attributes {
				require.NotContains(t, attribute.Value.Emit(), "iVBOR")
			}
		}
	}
}

// What a provider answers to a list is judged as for a text: one vector of the right width,
// or an error; only a busy provider is asked again.
func TestContentAnswerIsChecked(t *testing.T) {
	status, answer, asked := 0, "", 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	defer server.Close()
	embedder, err := NewVoyage(&Config{APIURL: server.URL, APIKey: "mock-only", Dimensions: 2, Mode: VoyageModeMultimodal})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, answer, message string
		status, asked         int
	}{
		{"none", `{"data":[]}`, "empty vector", 200, 1},
		{"empty", `{"data":[{"index":0,"embedding":[]}]}`, "empty vector", 200, 1},
		{"width", `{"data":[{"index":0,"embedding":[1,0,0]}]}`, "3 dimensions", 200, 1},
		{"no JSON", `<html>`, "decode", 200, 1},
		{"busy", `busy`, "503", 503, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, answer, asked = tc.status, tc.answer, 0
			vector, err := embedder.EmbedContent(t.Context(), contentParts(), InputTypeQuery)
			require.ErrorContains(t, err, tc.message)
			require.Nil(t, vector)
			require.Equal(t, tc.asked, asked)
			_, textErr := embedder.Embed(t.Context(), "a red teapot")
			require.Equal(t, textErr, err, "the error of a text")
		})
	}
}

// A picture takes memory once, however often it stands in the list, so the list is counted
// before it is copied. The worker's documents have no such limit.
func TestContentHasALimitForTheWholeList(t *testing.T) {
	embedder, requests := contentServer(t, VoyageModeMultimodal)
	list := func(size, count int) []any {
		part := map[string]any{"type": "image_base64", "image_base64": "data:image/png;base64," + base64.StdEncoding.EncodeToString(make([]byte, size))}
		parts := make([]any, count)
		for i := range parts {
			parts[i] = part
		}
		return parts
	}
	for _, allowed := range [][]any{list(3_000_000, 7), list(20_000_000, 1)} {
		_, err := embedder.EmbedContent(t.Context(), allowed, InputTypeQuery)
		require.NoError(t, err)
	}
	require.Len(t, *requests, 2)
	*requests = nil
	over := list(3_000_000, 20)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := embedder.EmbedContent(t.Context(), over, InputTypeQuery)
	runtime.ReadMemStats(&after)
	require.EqualError(t, err, "20 content parts need more than the limit of 30000000 bytes for one embedding")
	require.False(t, IsRetryableError(err))
	if !embedRaceEnabled {
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "nothing is copied")
	}
	require.Empty(t, *requests)
	_, err = embedder.EmbedDocumentPropertyChunks(t.Context(), "", map[string]any{"_embedding_content": list(3_000_000, 8)}, 0, 0)
	require.NoError(t, err)
}

// Each picture is checked once and copied for the request only.
func TestContentIsNotCopiedToCheckIt(t *testing.T) {
	discard := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, `{"data":[{"index":0,"embedding":[1,0]}]}`)
	}))
	defer discard.Close()
	embedder, err := NewVoyage(&Config{APIURL: discard.URL, APIKey: "mock-only", Dimensions: 2, Mode: VoyageModeMultimodal})
	require.NoError(t, err)
	picture := "data:image/png;base64," + base64.StdEncoding.EncodeToString(make([]byte, 20_000_000))
	parts := []any{map[string]any{"type": "image_base64", "image_base64": picture}}
	for name, send := range map[string]func() error{
		"call": func() error { _, err := embedder.EmbedContent(t.Context(), parts, InputTypeQuery); return err },
		"worker": func() error {
			_, err := embedder.EmbedDocumentPropertyChunks(t.Context(), "", map[string]any{"_embedding_content": parts}, 0, 0)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			require.NoError(t, send())
			runtime.ReadMemStats(&after)
			allocated := after.TotalAlloc - before.TotalAlloc
			t.Logf("COPIES %s: a picture of %.1f MiB of base64 allocates %.1f MiB", name, float64(len(picture))/(1<<20), float64(allocated)/(1<<20))
			if !embedRaceEnabled {
				require.Less(t, allocated, uint64(2*len(picture)))
			}
		})
	}
}

// No request of a call is longer than the limit, whatever its strings hold, and a refused
// one is not built.
func TestContentRequestStaysWithinTheLimit(t *testing.T) {
	sent := int64(0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, `{"data":[{"index":0,"embedding":[1,0]}]}`)
	}))
	defer server.Close()
	embedder, err := NewVoyage(&Config{APIURL: server.URL, APIKey: "mock-only", Dimensions: 2, Mode: VoyageModeMultimodal})
	require.NoError(t, err)
	const million = 1_000_000
	picture := base64.StdEncoding.EncodeToString(make([]byte, million*3/4))
	lines := func(length int) string {
		var text strings.Builder
		for at := 0; at < len(picture); at += length {
			text.WriteString(picture[at:min(at+length, len(picture))] + "\r\n")
		}
		return text.String()
	}
	text := func(sign string) map[string]any {
		return map[string]any{"type": "text", "text": "a" + strings.Repeat(sign, million/len(sign))}
	}
	address := func(sign string) map[string]any {
		return map[string]any{"type": "image_url", "image_url": "https://example.com/?a=" + strings.Repeat(sign, million/len(sign))}
	}
	path := func(sign string) map[string]any {
		return map[string]any{"type": "image_url", "image_url": "https://example.com/" + strings.Repeat(sign, million/len(sign))}
	}
	base64Data := func(data string) map[string]any {
		return map[string]any{"type": "image_base64", "image_base64": "data:image/png;base64," + data}
	}
	for name, tc := range map[string]struct {
		part map[string]any
		most int // of these parts fit
	}{
		"text of letters":            {text("a"), 29},
		"text of signs":              {text("<&>"), 29},
		"text of control characters": {text("\x01"), 4},
		"text that is no UTF-8":      {text("\xff"), 9},
		"address of letters":         {address("a"), 29},
		"address of signs":           {address("&"), 29},
		"address of quotation marks": {address(`"`), 14},
		"address of backslashes":     {address(`\`), 14},
		"address of line separators": {address("\u2028"), 14},
		"address that is no UTF-8":   {address("\xff"), 9},
		"path of letters":            {path("a"), 29},
		"path of quotation marks":    {path(`"`), 14},
		"path of line separators":    {path("\u2028"), 14},
		"path that is no UTF-8":      {path("\xff"), 9},
		"path of accented letters":   {path("é"), 29},
		"path of escapes":            {path("%C3"), 29},
		"base64":                     {base64Data(picture), 29},
		"base64 in lines of 76":      {base64Data(lines(76)), 28},
		"base64 with empty lines":    {base64Data(picture[:4] + strings.Repeat("\n", million)), 14},
	} {
		t.Run(name, func(t *testing.T) {
			call := func(count int) error {
				parts := make([]any, count)
				for i := range parts {
					parts[i] = tc.part
				}
				sent = 0
				_, err := embedder.EmbedContent(t.Context(), parts, InputTypeQuery)
				return err
			}
			require.NoError(t, call(tc.most))
			require.LessOrEqual(t, sent, int64(30_000_000))
			require.Greater(t, sent, int64(23_000_000))
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			err := call(tc.most + 1)
			runtime.ReadMemStats(&after)
			require.ErrorContains(t, err, fmt.Sprintf("%d content parts need more than the limit of 30000000 bytes for one embedding", tc.most+1))
			require.False(t, IsRetryableError(err))
			require.Zero(t, sent)
			t.Logf("REFUSED %s: allocated %.1f MiB", name, float64(after.TotalAlloc-before.TotalAlloc)/(1<<20))
			if !embedRaceEnabled {
				require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(30_000_000), "a refusal takes less than the limit")
			}
		})
	}
}

// Several calls at once each get the vector of their own picture.
func TestContentCallsAtOnce(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		length, _ := io.Copy(io.Discard, r.Body)
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"index": 0, "embedding": []float32{float32(length), 1}}}})
	}))
	defer server.Close()
	provider, err := NewVoyage(&Config{APIURL: server.URL, APIKey: "mock-only", Dimensions: 2, Mode: VoyageModeMultimodal})
	require.NoError(t, err)
	embedder := NewTracedEmbedder(NewCachedEmbedder(provider, 4))
	parts := make([][]any, 8)
	alone := make([][]float32, len(parts))
	for i := range parts {
		picture := base64.StdEncoding.EncodeToString(make([]byte, 3_000_000+i*300))
		parts[i] = []any{map[string]any{"type": "image_base64", "image_base64": "data:image/png;base64," + picture}}
		alone[i], err = embedder.EmbedContent(t.Context(), parts[i], InputTypeQuery)
		require.NoError(t, err)
	}
	var calls sync.WaitGroup
	for i := range parts {
		for range 3 {
			calls.Go(func() {
				vector, err := embedder.EmbedContent(t.Context(), parts[i], InputTypeQuery)
				assert.NoError(t, err)
				assert.Equal(t, alone[i], vector)
			})
		}
	}
	calls.Wait()
	require.NotEqual(t, alone[0], alone[1])
}
