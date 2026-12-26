package storage

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDatabaseEmbeddingEditsPreserveIndependentPolicyFields(t *testing.T) {
	for range 32 {
		engine := &BadgerEngine{}
		engine.SetEmbeddingLabelPolicy("a", []string{"Document"}, nil)
		engine.SetEmbeddingLabelPolicy("b", []string{"Other"}, nil)
		var work sync.WaitGroup
		start := make(chan struct{})
		work.Add(2)
		go func() {
			defer work.Done()
			<-start
			engine.SetEmbeddingLabelPolicy("a", []string{"Image"}, []string{"Audit"})
		}()
		go func() {
			defer work.Done()
			<-start
			engine.SetDatabaseEmbeddingsEnabled("a", false)
		}()
		close(start)
		work.Wait()
		require.False(t, engine.IsDatabaseEmbeddingsEnabled("a"))
		require.False(t, engine.SetDatabaseEmbeddingsEnabled("a", false), "repeating the same setting is unchanged")
		require.True(t, engine.SetDatabaseEmbeddingsEnabled("a", true))
		for _, test := range []struct {
			id      NodeID
			labels  []string
			allowed bool
		}{
			{"a:image", []string{"Image"}, true},
			{"a:audit", []string{"Image", "Audit"}, false},
			{"a:document", []string{"Document"}, false},
			{"b:other", []string{"Other"}, true},
			{"b:image", []string{"Image"}, false},
		} {
			require.Equal(t, test.allowed, engine.embeddingLabelsAllowed(&Node{ID: test.id, Labels: test.labels}), string(test.id))
		}
	}
}

// A database follows the default of the server in everything that was not set for it, also
// when the default changes later. What was set for it stays.
func TestDatabaseEmbeddingPolicyFollowsTheServerDefault(t *testing.T) {
	engine := &BadgerEngine{}
	allowed := func(database, label string) bool {
		return engine.embeddingLabelsAllowed(&Node{ID: NodeID(database + ":n"), Labels: []string{label}})
	}
	require.True(t, allowed("switched", "Secret"), "no policy at all")
	engine.SetEmbeddingLabelPolicy("", nil, []string{"Secret"})
	engine.SetEmbeddingLabelPolicy("listed", nil, []string{"Draft"})
	require.False(t, engine.SetDatabaseEmbeddingsEnabled("switched", true), "it was on by default")
	require.True(t, engine.SetDatabaseEmbeddingsEnabled("switched", false))
	require.False(t, allowed("switched", "Doc"))
	require.True(t, engine.SetDatabaseEmbeddingsEnabled("switched", true))
	for _, database := range []string{"switched", "untouched"} {
		require.True(t, allowed(database, "Doc"), database)
		require.False(t, allowed(database, "Secret"), database)
	}
	require.True(t, allowed("listed", "Secret"), "it has lists of its own")
	require.False(t, allowed("listed", "Draft"))

	engine.SetEmbeddingLabelPolicy("", nil, []string{"Private"})
	engine.SetDatabaseEmbeddingsEnabled("", false)
	for _, database := range []string{"untouched", "listed"} {
		require.False(t, engine.IsDatabaseEmbeddingsEnabled(database), database)
	}
	require.True(t, engine.IsDatabaseEmbeddingsEnabled("switched"), "it was switched on itself")
	require.True(t, allowed("switched", "Secret"))
	require.False(t, allowed("switched", "Private"))
	require.True(t, engine.SetDatabaseEmbeddingsEnabled("listed", true))
	require.True(t, allowed("listed", "Private"))
	require.False(t, allowed("listed", "Draft"))
}
