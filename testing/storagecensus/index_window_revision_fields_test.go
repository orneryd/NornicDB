package storagecensus

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndexWindowRevisionClassificationsAreExact(t *testing.T) {
	for _, tc := range []struct {
		field   string
		owners  []string
		readers []string
	}{
		{
			field: "pkg/storage.CompositeIndex.orderedRevision",
			owners: []string{
				"pkg/storage.CompositeIndex.fileValueLocked",
				"pkg/storage.CompositeIndex.unfileValueLocked",
				"pkg/storage.CompositeIndex.resetForReading",
				"pkg/storage.BadgerTransaction.StageSchemaChanges",
				"pkg/storage.CompositeIndex.indexNode",
				"pkg/storage.CompositeIndex.compositeOrderMutationLocked",
			},
			readers: []string{
				"pkg/storage.SchemaManager.capturePropertyIndex",
				"pkg/storage.CompositeIndex.compositeOrderChunk",
				"pkg/storage.CompositeIndex.findCompositeOrder",
				"pkg/storage.BadgerEngine.readCompositeOrderedPage",
			},
		},
		{
			field: "pkg/storage.pendingNodeIndex.pairRevision",
			owners: []string{
				"pkg/storage.pendingNodeIndex.bumpPairRevision",
				"pkg/storage.WriteBehindBuffer.trackPendingValues",
			},
			readers: []string{"pkg/storage.pendingWriteView.propertyRevision"},
		},
		{
			field: "pkg/storage.relationshipUniqueIndexSet.generation",
			owners: []string{
				"pkg/storage.BadgerEngine.resetRelationshipUniqueIndexes",
				"pkg/storage.BadgerEngine.pruneRelationshipUniqueIndexes",
			},
			readers: []string{"pkg/storage.BadgerEngine.withRelationshipUniqueIndex", "pkg/storage.BadgerEngine.buildAndPublishRelationshipUniqueIndex"},
		},
	} {
		row, ok := classOf(tc.field)
		require.True(t, ok, tc.field)
		require.Equal(t, "publication-order", row.class, tc.field)
		require.ElementsMatch(t, tc.owners, row.owners, tc.field)
		require.ElementsMatch(t, tc.readers, row.readers, tc.field)
	}
	for _, field := range []string{
		"pkg/storage.CompositeIndex.unreviewedRevision",
		"pkg/storage.pendingNodeIndex.unreviewedRevision",
		"pkg/storage.relationshipUniqueIndexSet.unreviewedGeneration",
		"pkg/storage.relationshipUniqueIndexSetLookalike.generation",
	} {
		_, ok := classOf(field)
		require.False(t, ok, field)
	}
}
