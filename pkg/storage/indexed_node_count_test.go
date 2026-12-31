package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIndexedNodeCountDoesNotCreateNamespaceSchema(t *testing.T) {
	engine := createMVCCBadgerEngine(t)
	request := IndexedNodeCountRequest{
		Namespace: "missing", Label: "Job", Property: "state", Values: []any{"A"},
	}
	lookup := func() *SchemaManager {
		engine.schemasMu.RLock()
		defer engine.schemasMu.RUnlock()
		return engine.schemas[request.Namespace]
	}
	require.Nil(t, lookup())
	count, certified, err := engine.ReadIndexedNodeCount(t.Context(), request)
	require.NoError(t, err)
	require.Zero(t, count)
	require.False(t, certified)
	require.Nil(t, lookup(), "an indexed count never creates a namespace schema")
}

func TestIndexedNodeCountDeclinesAnUnfinishedPublication(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("state", "Job", []string{"state"}))
	const jobs = 100
	nodes := make([]*Node, 0, jobs)
	for i := range jobs {
		nodes = append(nodes, &Node{ID: NodeID(fmt.Sprintf("pd:job-%03d", i)), Labels: []string{"Job"}, Properties: map[string]any{"state": "A"}})
	}
	require.NoError(t, engine.BulkCreateNodes(ctx, nodes))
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
	check(jobs)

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

	middle, resumeEffects := make(chan struct{}), make(chan struct{})
	var effectsOnce sync.Once
	unblockEffects := func() { effectsOnce.Do(func() { close(resumeEffects) }) }
	seen := 0
	restoreEffects := setCommitCacheObserver(func(op Operation) {
		if op.Type == OpUpdateNode {
			seen++
			if seen == 37 {
				close(middle)
				<-resumeEffects
			}
		}
	})
	defer restoreEffects()
	defer unblockEffects()

	writer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, writer.SetNamespace("pd"))
	for i, node := range nodes {
		before, err := writer.GetNode(ctx, node.ID)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["state"] = "B"
		require.NoError(t, writer.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after}))
		if i == 36 {
			check(jobs)
		}
	}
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
	checkScan := func() {
		t.Helper()
		visible := map[string]int{}
		scanContext, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		require.NoError(t, engine.StreamNodesByLabelProjectedInScope(scanContext, "pd", "Job", []string{"state"}, func(node *Node) error {
			visible[node.Properties["state"].(string)]++
			return nil
		}))
		require.Equal(t, jobs, visible["A"]+visible["B"])
		require.Contains(t, []int{0, jobs}, visible["A"], "a label scan must observe one complete batch")
	}
	checkScan()
	unblock()
	select {
	case <-middle:
	case <-time.After(10 * time.Second):
		t.Fatal("the writer did not publish 37 update effects")
	}
	count, certified, err := engine.ReadIndexedNodeCount(ctx, request)
	require.NoError(t, err)
	if certified {
		require.Contains(t, []int64{0, jobs}, count)
	}
	checkScan()
	unblockEffects()
	require.NoError(t, <-done)
	check(0)
	request.Values = []any{"B"}
	check(jobs)
}
