package search

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEditedDocumentFieldVisibilityAfterOwnershipMoves(t *testing.T) {
	corpus := newFineGrainedKeywordNodeCorpus(t, true)
	s := corpus.service
	s.SetFulltextProperties([]string{"content", "draft"})
	f := s.fulltext().(*FulltextIndexV2)
	n, err := s.engine.GetNode(t.Context(), "one")
	require.NoError(t, err)
	left := strings.Repeat("harbor ", 400)
	right := strings.Repeat(" garden", 400)
	set := func(content, draft string) {
		n.Properties["content"], n.Properties["draft"] = content, draft
		require.NoError(t, s.engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
		require.NoError(t, s.RefreshNode(t.Context(), "one"))
	}
	set(left, "before"+right)
	set(left+"meadow", strings.TrimPrefix(right, " "))
	f.mu.RLock()
	hasEdit := f.edits["one"] != nil
	f.mu.RUnlock()
	require.True(t, hasEdit)
	check := func(want []string) {
		t.Helper()
		response, err := s.Search(auth.WithFineGrainedRequest(t.Context(), &corpus.reader), "meadow", nil, &SearchOptions{Limit: 10})
		require.NoError(t, err)
		require.ElementsMatch(t, want, orderedIDs(response.Results))
	}
	check([]string{"one"})
	set(strings.TrimSuffix(left, " "), "meadow"+right)
	check(nil)
	set(left+"meadow", strings.TrimPrefix(right, " "))
	check([]string{"one"})
}
