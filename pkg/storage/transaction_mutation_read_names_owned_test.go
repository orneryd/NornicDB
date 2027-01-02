package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func TestMutationReadNamesImportOwnsSharedBacking(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{synchronous: true})
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	end := tx.BeginMutationReads(nil)
	backing := strings.Repeat("property", 128*1024)
	property := backing[:8]
	input := &MutationReadNames{Properties: []string{property}, Labels: []string{"Counted"}, AllLabels: true}
	var charged int64
	reservations := 0
	reserve := func(bytes int64) error { charged += bytes; reservations++; return nil }
	owned, err := tx.ImportMutationReadNames(t.Context(), input, reserve)
	require.NoError(t, err)
	require.NotSame(t, input, owned)
	require.False(t, unsafe.StringData(property) == unsafe.StringData(owned.Properties[0]), "own the short name, not the large query backing")
	require.Equal(t, input, owned)
	require.Equal(t, tx.mutationSources.ownedNames.bytes, charged)
	require.Less(t, charged, int64(1024))
	again, err := tx.ImportMutationReadNames(t.Context(), &MutationReadNames{Properties: []string{property}, Labels: []string{"Counted"}, AllLabels: true}, reserve)
	require.NoError(t, err)
	require.Same(t, owned, again)
	require.Equal(t, 1, reservations, "equal demand backing imports once, without equating semantic uses")
	input.Properties[0], input.Labels[0], input.AllLabels = "changed", "Other", false
	require.Equal(t, []string{"property"}, owned.Properties)
	require.Equal(t, []string{"Counted"}, owned.Labels)
	require.True(t, owned.AllLabels)
	require.NoError(t, end(t.Context()))
	require.NoError(t, tx.Rollback())
	require.Nil(t, tx.mutationSources.ownedNames)
}

func TestMutationReadNamesEndOwnsUnionBeforePublication(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{synchronous: true})
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		_, err := tx.CreateNode(t.Context(), &Node{ID: "test:source", Properties: map[string]any{"a": int64(1), "b": int64(2)}})
		return err
	})
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	var charged int64
	end := tx.BeginMutationReads(func(bytes int64) { charged += bytes })
	for _, property := range []string{"a", "b"} {
		scope := &MutationReadScope{Names: &MutationReadNames{Properties: []string{property}}}
		_, err := tx.GetNode(WithMutationReadScope(t.Context(), scope), "test:source")
		require.NoError(t, err)
	}
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:own"})
	require.NoError(t, err)
	before := charged
	require.NoError(t, end(t.Context()))
	require.Greater(t, charged, before, "native union must reserve while End still owns the statement charge callback")
	require.NotNil(t, tx.mutationSources.ownedNames)
	poolBytes := tx.mutationSources.ownedNames.bytes
	require.Greater(t, poolBytes, int64(0))
	source := tx.mutationSources.entries[mutationSourceKey{kind: bufferedNodeEntity, id: "test:source"}]
	require.NotNil(t, source.reads)
	require.Equal(t, []string{"a", "b"}, source.reads.Properties)
	entry := tx.mutationSources.ownedNames.first
	require.Same(t, source.reads, entry.names)
	require.Nil(t, entry.left, "unimported dynamic scope objects must not become memo keys")
	require.Nil(t, entry.right)
	require.Nil(t, entry.next)
	wantBacking := int64(unsafe.Sizeof(mutationOwnedNames{})) + int64(unsafe.Sizeof(mutationOwnedNamesEntry{})) + int64(unsafe.Sizeof(MutationReadNames{})) + int64(cap(entry.names.Properties)+cap(entry.names.Labels))*int64(unsafe.Sizeof(""))
	require.Equal(t, wantBacking, poolBytes, "the native pool accounts every retained object/slice; ordinary literal name strings remain borrowed")
	require.GreaterOrEqual(t, tx.mutationSources.heldBytes(), poolBytes)
	require.Nil(t, tx.mutationSources.charge)
	require.NoError(t, tx.Commit())
	require.Nil(t, tx.mutationSources.ownedNames)
}

func TestMutationReadNamesImportRefusalClosesTransaction(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{synchronous: true})
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	end := tx.BeginMutationReads(nil)
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:unpublished"})
	require.NoError(t, err)
	refused := errors.New("native names budget refused")
	owned, err := tx.ImportMutationReadNames(t.Context(), &MutationReadNames{Properties: []string{"score"}}, func(int64) error { return refused })
	require.ErrorIs(t, err, refused)
	require.Nil(t, owned)
	require.Nil(t, tx.mutationSources.ownedNames)
	require.NoError(t, end(context.Background()))
	require.Error(t, tx.Commit())
	_, err = engine.GetNode(t.Context(), "test:unpublished")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestMutationReadNamesLockedSettlementDoesNotRetainTemporaryUnion(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{synchronous: true})
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		_, err := tx.CreateNode(t.Context(), &Node{ID: "test:source", Properties: map[string]any{"a": int64(1), "b": int64(2)}})
		return err
	})
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	var charged int64
	end := tx.BeginMutationReads(func(bytes int64) { charged += bytes })
	for _, property := range []string{"a", "b"} {
		_, err := tx.GetNode(WithMutationReadScope(t.Context(), &MutationReadScope{Names: &MutationReadNames{Properties: []string{property}}}), "test:source")
		require.NoError(t, err)
	}
	_, err = tx.LockNodeForWrite(t.Context(), "test:source")
	require.NoError(t, err)
	before := charged
	require.NoError(t, end(t.Context()))
	require.Greater(t, charged, before, "temporary union still reserves before allocation")
	require.Nil(t, tx.mutationSources.ownedNames, "synchronously settled demand has no native descriptor lifetime")
	require.Empty(t, tx.mutationSources.entries)
}
