package storage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLegacyIdentityProbeUsesKeysInsteadOfBodies(t *testing.T) {
	base := newTestEngine(t)
	writeRawValue(t, base, nodeKey("tenant:node"), nil)
	writeRawValue(t, base, edgeKey("tenant:edge"), nil)

	engine := NewWALEngine(base, nil)
	found, supported, err := ProbeUnprefixedEntityIDs(t.Context(), engine)
	require.NoError(t, err)
	require.True(t, supported)
	require.False(t, found, "the unreadable bodies cannot turn qualified IDs into legacy data")

	writeRawValue(t, base, edgeKey("legacy-edge"), nil)
	found, _, err = ProbeUnprefixedEntityIDs(t.Context(), engine)
	require.NoError(t, err)
	require.True(t, found, "an unprefixed relationship still requires migration")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = ProbeUnprefixedEntityIDs(ctx, engine)
	require.ErrorIs(t, err, context.Canceled)
}
