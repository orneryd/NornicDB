package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Inline property admission has the same contract as the equivalent WHERE:
// a stale holder count cannot admit deletion of a now-used node.
func TestDeleteInlineAdmissionDoesNotDeleteUsedNode(t *testing.T) {
	ctx := t.Context()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:H {thing_id:'t',holders:1})", nil)
	require.NoError(t, err)
	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	_, err = writer.Execute(ctx, "MATCH(h:H) RETURN h.holders", nil)
	require.NoError(t, err)
	_, err = setup.Execute(ctx, "MATCH(h:H{thing_id:'t'}) SET h.holders=h.holders+1", nil)
	require.NoError(t, err)
	requireStaleSourceWriteRejected(t, ctx, setup, writer,
		"MATCH(h:H{thing_id:'t',holders:1}) DETACH DELETE h",
		"MATCH(h:H{thing_id:'t'}) RETURN h.holders")
	got, err := setup.Execute(ctx, "MATCH(h:H{thing_id:'t'}) RETURN h.holders", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2)}}, got.Rows)
}
