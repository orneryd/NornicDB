package storage

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIndexedNodeCountDeclinesAnUnfinishedPublication(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("state", "Job", []string{"state"}))
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:job", Labels: []string{"Job"}, Properties: map[string]any{"state": "A"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	request := IndexedNodeCountRequest{
		Namespace: "pd", Label: "Job", Property: "state", Values: []any{"A", "A"},
		HiddenLabelPrefix: "_",
	}
	check := func(want int64) {
		t.Helper()
		count, certified, err := engine.ReadIndexedNodeCount(ctx, request)
		require.NoError(t, err)
		require.True(t, certified)
		require.Equal(t, want, count)
	}
	check(1)

	publishing, resume := make(chan struct{}), make(chan struct{})
	var resumeOnce sync.Once
	unblock := func() { resumeOnce.Do(func() { close(resume) }) }
	restore := setPublicationStageHook(func(uint64) {
		select {
		case <-publishing:
		default:
			close(publishing)
		}
		<-resume
	})
	defer restore()
	defer unblock()

	writer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, writer.SetNamespace("pd"))
	before, err := writer.GetNode(ctx, "pd:job")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["state"] = "B"
	require.NoError(t, writer.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	done := make(chan error, 1)
	go func() { done <- writer.Commit() }()
	select {
	case <-publishing:
	case <-time.After(10 * time.Second):
		t.Fatal("the writer did not reach publication")
	}
	_, certified, err := engine.ReadIndexedNodeCount(ctx, request)
	require.NoError(t, err)
	require.False(t, certified)
	unblock()
	require.NoError(t, <-done)
	check(0)
	request.Values = []any{"B"}
	check(1)
}
