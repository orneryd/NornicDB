package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A writer knows what it changed itself, whatever others do meanwhile.
func TestPolicyWriterKnowsOnlyItsOwnChanges(t *testing.T) {
	schema := NewSchemaManager()
	mine, other := schema.PolicyWriter(), schema.PolicyWriter()
	require.NoError(t, other.CreateDecayProfileBundle(validBundle("example")))
	require.NoError(t, schema.CreateDecayProfileBundle(validBundle("direct")))
	require.NoError(t, mine.DropDecayProfile("absent", true))
	require.False(t, mine.Changed())
	require.True(t, other.Changed())

	require.Error(t, mine.CreateDecayProfileBundle(validBundle("example")))
	require.NoError(t, mine.AlterDecayProfile("example", map[string]interface{}{}))
	require.False(t, mine.Changed(), "refused, or the same again")
	require.NoError(t, mine.DropDecayProfile("example"))
	require.True(t, mine.Changed())
}

// The hook runs after the change and may change policies itself.
func TestPolicyChangedHookMayUseTheSchema(t *testing.T) {
	schema := NewSchemaManager()
	calls := 0
	schema.SetKnowledgePolicyChangedHook(func() {
		if calls++; calls == 1 {
			nested := schema.PolicyWriter()
			require.NoError(t, nested.DropDecayProfile("absent", true))
			require.False(t, nested.Changed())
			require.NoError(t, nested.CreateDecayProfileBundle(validBundle("nested")))
			require.True(t, nested.Changed())
		}
	})
	writer := schema.PolicyWriter()
	require.NoError(t, writer.CreateDecayProfileBundle(validBundle("example")))
	require.True(t, writer.Changed())
	require.Equal(t, 2, calls)
}
