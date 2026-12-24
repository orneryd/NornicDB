package search

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRerankCandidateContentPrependsTitleAndExpandsChunkNeighbours(t *testing.T) {
	svc, _ := newVectorService(t, 2, "")
	chunks := []string{"chunk zero", "chunk one", "chunk two matched", "chunk three", "chunk four"}
	node := &storage.Node{
		ID:         "nornic:doc",
		Labels:     []string{"Doc"},
		Properties: map[string]interface{}{"title": "  The Title  ", "text": strings.Join(chunks, " ")},
		EmbedMeta:  map[string]interface{}{"chunk_texts": chunks},
	}
	result := rrfResult{ID: "nornic:doc", MatchID: nodeChunkVectorKey("nornic:doc", 2), VectorRank: 1}

	content := mustRead(svc.rerankCandidateContent(t.Context(), node, result, "matched", 4096))
	require.Equal(t, "The Title\nchunk zero chunk one chunk two matched chunk three chunk four", content)

	// Header and body share one budget; the matched chunk is kept whole first.
	content = mustRead(svc.rerankCandidateContent(t.Context(), node, result, "matched", len("The Title")+1+len("chunk two matched")+1))
	require.Equal(t, "The Title\nchunk two matched", content)

	// The window grows in document order: the next chunk first, then the previous one.
	content = mustRead(svc.rerankCandidateContent(t.Context(), node, result, "matched", len("The Title")+1+len("chunk one chunk two matched chunk three")))
	require.Equal(t, "The Title\nchunk one chunk two matched chunk three", content)

	// A neighbour that does not fit whole is added as a bounded prefix, then expansion stops.
	content = mustRead(svc.rerankCandidateContent(t.Context(), node, result, "matched", len("The Title")+1+len("chunk two matched chunk th")))
	require.Equal(t, "The Title\nchunk two matched chunk th", content)

	// No identifying properties: body only, as before.
	delete(node.Properties, "title")
	content = mustRead(svc.rerankCandidateContent(t.Context(), node, result, "matched", 4096))
	require.Equal(t, "chunk zero chunk one chunk two matched chunk three chunk four", content)
}

func TestRerankCandidateContentHeaderPropertiesAreConfigurableAndBounded(t *testing.T) {
	t.Setenv(EnvSearchRerankContextProperties, " name , missing,title ")
	svc, _ := newVectorService(t, 2, "")
	longName := strings.Repeat("н", 300)
	node := &storage.Node{
		ID:         "nornic:doc",
		Properties: map[string]interface{}{"name": longName, "title": "T"},
		EmbedMeta:  map[string]interface{}{"chunk_texts": []any{"only chunk"}},
	}
	content := mustRead(svc.rerankCandidateContent(t.Context(), node, rrfResult{ID: "nornic:doc", MatchID: "nornic:doc"}, "q", 4096))
	header, body, found := strings.Cut(content, "\n")
	require.True(t, found)
	require.Equal(t, "only chunk", body)
	require.True(t, strings.HasSuffix(header, " | T"))
	require.LessOrEqual(t, utf8.RuneCountInString(strings.TrimSuffix(header, " | T")), rerankContextPropertyMaxChars)
	require.Equal(t, rerankContextPropertyMaxChars, utf8.RuneCountInString(strings.TrimSuffix(header, " | T")), "a 300-character name is cut to 256 characters, not bytes")
	require.True(t, utf8.ValidString(header))
}

func TestExpandedChunkWindowDoesNotRepeatOverlap(t *testing.T) {
	// Chunker overlap: each chunk repeats the tail of the previous one.
	chunks := []string{"a b c d", "c d e f", "e f g h", "g h i j"}
	require.Equal(t, "a b c d e f g h i j", expandedChunkWindow(chunks, 2, "g", 4096))
	require.Equal(t, "a b c d e f g h i j", expandedChunkWindow(chunks, 0, "a", 4096))
	require.Equal(t, "a b c d e f g h i j", expandedChunkWindow(chunks, 3, "j", 4096))
}

func TestExpandedChunkWindowKeepsQueryWindowForOversizedChunk(t *testing.T) {
	chunk := strings.Repeat("предисловие ", 40) + "alpha tango" + strings.Repeat(" заключение", 40)
	window := expandedChunkWindow([]string{"before", chunk, "after"}, 1, "alpha tango", 96)
	require.LessOrEqual(t, utf8.RuneCountInString(window), 96)
	require.Contains(t, window, "alpha")
	require.True(t, utf8.ValidString(window))
}

func TestExpandedChunkWindowNeverExceedsBudgetWithMultibyteText(t *testing.T) {
	chunks := []string{strings.Repeat("я", 50), strings.Repeat("ю", 50), strings.Repeat("э", 50)}
	for budget := 1; budget < 400; budget += 7 {
		window := expandedChunkWindow(chunks, 1, "", budget)
		require.LessOrEqual(t, utf8.RuneCountInString(window), budget, "budget %d", budget)
		require.True(t, utf8.ValidString(window), "budget %d", budget)
	}
}

func TestRerankBudgetCountsCharactersNotBytes(t *testing.T) {
	svc, _ := newVectorService(t, 2, "")
	for _, script := range []struct {
		name   string
		chunks []string
	}{
		{"latin", []string{strings.Repeat("a", 100), strings.Repeat("b", 100), strings.Repeat("c", 100)}},
		{"cyrillic", []string{strings.Repeat("я", 100), strings.Repeat("ю", 100), strings.Repeat("э", 100)}},
		{"cjk", []string{strings.Repeat("字", 100), strings.Repeat("文", 100), strings.Repeat("本", 100)}},
	} {
		node := &storage.Node{ID: "nornic:doc", EmbedMeta: map[string]interface{}{"chunk_texts": script.chunks}}
		content := mustRead(svc.rerankCandidateContent(t.Context(), node, rrfResult{ID: "nornic:doc", MatchID: nodeChunkVectorKey("nornic:doc", 1)}, "", 250))
		// 100 (matched) + 1 + 100 (next) + 1 + 48 (bounded previous suffix) = 250 characters in every script.
		require.Equal(t, 250, utf8.RuneCountInString(content), script.name)
		bytesPerChar := len(script.chunks[0]) / 100
		require.Equal(t, 248*bytesPerChar+2, len(content), script.name+": 248 letters plus two ASCII spaces; byte length scales with the script")
	}
	// A lexical-only window is a character window too.
	text := strings.Repeat("字 ", 300) + "alpha" + strings.Repeat(" 字", 300)
	window := boundedWindow(text, strings.Index(text, "alpha"), 61)
	require.LessOrEqual(t, utf8.RuneCountInString(window), 61)
	require.Greater(t, utf8.RuneCountInString(window), 40)
	require.Contains(t, window, "alpha")
	require.Equal(t, "字字字", boundedSuffix("字字字字字", 3))
	require.Equal(t, "字字", boundedPrefix("字字字字字", 2))
}

func TestRerankDefaultBudgetIs2048Chars(t *testing.T) {
	require.Equal(t, 2048, defaultRerankMaxDocumentChars)
	require.Equal(t, 2048, effectiveRerankMaxChars(&SearchOptions{}))
}

func TestRerankBudgetHandlesMixedScripts(t *testing.T) {
	svc, _ := newVectorService(t, 2, "")
	mixed := "Москва alpha 北京 β 東京 gamma Київ 😀 delta"
	chunks := []string{mixed, mixed + " second", mixed + " third"}
	node := &storage.Node{ID: "nornic:doc", EmbedMeta: map[string]interface{}{"chunk_texts": chunks}}
	for budget := 1; budget <= 3*utf8.RuneCountInString(mixed)+20; budget += 3 {
		content := mustRead(svc.rerankCandidateContent(t.Context(), node, rrfResult{ID: "nornic:doc", MatchID: nodeChunkVectorKey("nornic:doc", 1)}, "gamma", budget))
		require.LessOrEqual(t, utf8.RuneCountInString(content), budget, "budget %d", budget)
		require.True(t, utf8.ValidString(content), "budget %d: cut inside a multi-byte character", budget)
	}
	// Prefix and suffix cuts never split a character, whatever the script.
	for i := 0; i <= utf8.RuneCountInString(mixed); i++ {
		require.True(t, utf8.ValidString(boundedPrefix(mixed, i)))
		require.True(t, utf8.ValidString(boundedSuffix(mixed, i)))
		require.Equal(t, i, utf8.RuneCountInString(boundedPrefix(mixed, i)))
		require.Equal(t, i, utf8.RuneCountInString(boundedSuffix(mixed, i)))
	}
	// Invalid bytes count as one character each and do not panic.
	broken := "ab\xffcd\xfe"
	require.Equal(t, "ab\xffc", boundedPrefix(broken, 4))
	require.Equal(t, "cd\xfe", boundedSuffix(broken, 3))
}

func TestSearchRerankUsesValuesWhenQueryMatchesLabelOrKey(t *testing.T) {
	svc, engine := newVectorService(t, 2, "")
	bodies := map[string]string{
		"nornic:a": "Zebra herds follow the rain.",
		"nornic:b": "Zebras migrate across the plains.",
		"nornic:c": "Dry seasons lead to long journeys.",
	}
	for id, text := range bodies {
		label, property := "Document", "text"
		if id == "nornic:c" {
			label, property = "Record", "documentBody"
		}
		indexVectorNodes(t, svc, engine, &storage.Node{
			ID: storage.NodeID(id), Labels: []string{label},
			Properties: map[string]any{property: text}, ChunkEmbeddings: [][]float32{{1, 0}},
		})
	}
	reranker := &recordingReranker{}
	svc.SetReranker(reranker)
	options := DefaultSearchOptions()
	options.Limit, options.RerankTopK, options.RerankEnabled = 3, 3, true
	_, err := svc.Search(t.Context(), "how do zebra herds migrate", []float32{1, 0}, options)
	require.NoError(t, err)
	require.Len(t, reranker.calls, 1)
	got := make(map[string]string)
	for _, candidate := range reranker.calls[0] {
		got[candidate.ID] = candidate.Content
	}
	require.Equal(t, bodies, got)
}

func TestRerankCandidateContentFallbackRespectsAllowedProperties(t *testing.T) {
	svc, _ := newVectorService(t, 2, "")
	node := &storage.Node{ID: "nornic:doc", Labels: []string{"Document"}}
	content := func() string { return mustRead(svc.rerankCandidateContent(t.Context(), node, rrfResult{}, "do", 64)) }
	require.Equal(t, "Document", content())
	node.Properties = map[string]any{"z": "last", "a": "first", "text": "priority"}
	require.Equal(t, "priority first last", content())
	svc.SetFulltextProperties([]string{"public"})
	node.Properties = map[string]any{"private": "do not send"}
	require.Empty(t, content())
	node.Properties["public"] = "rainfall patterns"
	require.Equal(t, "rainfall patterns", content())

	// The identifying header alone can exhaust the window.
	t.Setenv(EnvSearchRerankContextProperties, "title")
	node.Properties["title"] = "雨量予報"
	require.Equal(t, "雨量", mustRead(svc.rerankCandidateContent(t.Context(), node, rrfResult{}, "do", 2)))
}
