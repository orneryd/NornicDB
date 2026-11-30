package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUncleanLabelRecountPreservesCertifiedCountsWithUnreadableBody(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "tenant:healthy", Labels: []string{"Healthy"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "tenant:damaged", Labels: []string{"Damaged"}})
	require.NoError(t, err)
	require.NoError(t, engine.ensureLabelCountsOnOpen(t.Context(), false))
	writeRawValue(t, engine, nodeKey("tenant:damaged"), []byte{0x00})
	require.NoError(t, engine.ensureLabelCountsOnOpen(t.Context(), false))
	for _, label := range []string{"Healthy", "Damaged"} {
		count, err := engine.NodeCountByLabelInNamespace(t.Context(), "tenant", label)
		require.NoError(t, err)
		require.Equal(t, int64(1), count)
	}

	writeRawValue(t, engine, labelCountKey("tenant", "Damaged"), []byte{0xff})
	require.Error(t, engine.ensureLabelCountsOnOpen(t.Context(), false),
		"an unreadable ledger cannot be used as fallback")
}
