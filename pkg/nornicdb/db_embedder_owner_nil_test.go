package nornicdb

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/stretchr/testify/require"
)

// typedNilEmbedder is a valid Embedder implementation whose nil pointer is
// used to model a failed constructor returned through an interface.
type typedNilEmbedder struct{}

func (e *typedNilEmbedder) Embed(context.Context, string) ([]float32, error) {
	return nil, errors.New("typed-nil embedder must not be used")
}

func (e *typedNilEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	return nil, errors.New("typed-nil embedder must not be used")
}

func (e *typedNilEmbedder) ChunkText(text string, _, _ int) ([]string, error) {
	return nil, errors.New("typed-nil embedder must not be used")
}

func (e *typedNilEmbedder) Dimensions() int { return 0 }

func (e *typedNilEmbedder) Model() string { return "" }

func (e *typedNilEmbedder) Backend() string { return "cpu" }

func (e *typedNilEmbedder) Close() error {
	if e == nil {
		return errors.New("Close called on typed-nil embedder")
	}
	return nil
}

// N152-940: a provider interface holding a nil concrete pointer is not a
// constructed provider. The ownership boundary must reject it without
// recording it or invoking Close on the nil receiver.
func TestDB_OwnProviderRejectsTypedNil(t *testing.T) {
	db, err := Open("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	var typedNil *typedNilEmbedder
	release, accepted := db.OwnProvider("embedder", typedNil)
	require.False(t, accepted)
	require.NoError(t, release())
	require.Empty(t, db.ownedProviders)
}

func TestDB_OwnEmbedderRejectsTypedNil(t *testing.T) {
	db, err := Open("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	var typedNil *typedNilEmbedder
	var provider embed.Embedder = typedNil
	if provider == nil {
		t.Fatal("test requires a non-nil interface holding a nil pointer")
	}
	release, accepted := db.OwnEmbedder(provider)
	require.False(t, accepted)
	require.NoError(t, release())
	require.Empty(t, db.ownedProviders)
}

func TestDB_OwnEmbedderRejectsTypedNilCachedEmbedder(t *testing.T) {
	db, err := Open("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	var typedNil *embed.CachedEmbedder
	var provider embed.Embedder = typedNil
	release, accepted := db.OwnEmbedder(provider)
	require.False(t, accepted)
	require.NoError(t, release())
	require.Empty(t, db.ownedProviders)
}

func TestDB_SetEmbedderRejectsTypedNil(t *testing.T) {
	db, err := Open("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	var typedNil *typedNilEmbedder
	var provider embed.Embedder = typedNil
	require.False(t, db.SetEmbedder(provider))
	require.Nil(t, db.GetCypherExecutor().GetEmbedder())
}
