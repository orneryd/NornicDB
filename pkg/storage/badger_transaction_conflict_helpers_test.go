package storage

import (
	"context"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestBadgerTransaction_PendingCreateNodeOperationIndexLocked(t *testing.T) {
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()

	tx.operations = []Operation{
		{Type: OpCreateNode, NodeID: "test:n1"},
		{Type: OpUpdateNode, NodeID: "test:n1"},
	}
	require.Equal(t, 0, tx.pendingCreateNodeOperationIndexLocked("test:n1"))

	tx.operations = append(tx.operations, Operation{Type: OpDeleteNode, NodeID: "test:n1"})
	require.Equal(t, -1, tx.pendingCreateNodeOperationIndexLocked("test:n1"))
	require.Equal(t, -1, tx.pendingCreateNodeOperationIndexLocked("test:missing"))
}

func TestBadgerTransaction_PendingCreatePositionLifecycle(t *testing.T) {
	tx := &BadgerTransaction{}
	const id NodeID = "test:deferred"
	require.Equal(t, -1, tx.pendingCreateNodeOperationIndexLocked(id))

	tx.operations = append(tx.operations, Operation{Type: OpCreateNode, NodeID: id})
	require.Equal(t, 0, tx.pendingCreateNodeOperationIndexLocked(id))
	require.Nil(t, tx.pendingCreatePositions, "immediate SET should not build an index")
	tx.operations = append(tx.operations, Operation{Type: OpCreateEdge})
	require.Equal(t, 0, tx.pendingCreateNodeOperationIndexLocked(id))
	require.Equal(t, 2, tx.createsIndexedThrough)

	tx.operations = append(tx.operations, Operation{Type: OpDeleteNode, NodeID: id})
	require.Equal(t, -1, tx.pendingCreateNodeOperationIndexLocked(id))
	tx.operations = append(tx.operations, Operation{Type: OpCreateNode, NodeID: id})
	require.Equal(t, 3, tx.pendingCreateNodeOperationIndexLocked(id))
	tx.operations = append(tx.operations, Operation{Type: OpUpdateNode, NodeID: "test:existing"})
	require.Equal(t, -1, tx.pendingCreateNodeOperationIndexLocked("test:existing"))
	require.Equal(t, 3, tx.pendingCreateNodeOperationIndexLocked(id))
	require.Equal(t, len(tx.operations), tx.createsIndexedThrough)
}

func TestBadgerTransaction_DeferredCreateUpdates(t *testing.T) {
	engine := newTestEngine(t)
	ctx := t.Context()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	ids := []NodeID{"test:a", "test:b", "test:c"}
	for _, id := range ids {
		_, err := tx.CreateNode(ctx, &Node{ID: id, Labels: []string{"Item"}})
		require.NoError(t, err)
	}
	for _, phase := range []string{"first", "last"} {
		for _, id := range ids {
			err := tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{
				ID: id, Labels: []string{"Item"}, Properties: map[string]any{"value": phase + string(id)},
			}, Policy: ClientNodeEdits})
			require.NoError(t, err)
		}
	}
	require.Equal(t, len(ids), tx.OperationCount())
	for i, id := range ids {
		require.Equal(t, OpCreateNode, tx.operations[i].Type)
		require.Equal(t, id, tx.operations[i].NodeID)
	}
	require.NoError(t, tx.Commit())
	next, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer next.Rollback()
	for _, id := range ids {
		node, err := next.GetNode(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "last"+string(id), node.Properties["value"])
		require.Equal(t, -1, next.pendingCreateNodeOperationIndexLocked(id))
	}
}

func TestBadgerTransaction_ConflictHelpers(t *testing.T) {
	engine := newTestEngine(t)

	// Seed a visible node/edge with current heads.
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:a", Labels: []string{"User"}, Properties: map[string]any{"email": "a@example.com"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "test:b", Labels: []string{"User"}, Properties: map[string]any{"email": "b@example.com"}})
	require.NoError(t, err)
	err = engine.CreateEdge(t.Context(), &Edge{ID: "test:e1", StartNode: "test:a", EndNode: "test:b", Type: "REL"})
	require.NoError(t, err)

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	defer tx.Rollback()
	require.NoError(t, tx.SetValidationSetting(DeferredConstraintValidation, true))
	require.NoError(t, tx.SetValidationSetting(SkipCreateCommitHeadReload, true))

	// Old readTS to force SI conflicts against current heads.
	tx.readTS = MVCCVersion{CommitTimestamp: time.Unix(0, 0).UTC(), CommitSequence: 0}

	err = tx.checkNodeCreateConflict(context.Background(), "test:a")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrConflict)

	err = tx.checkEdgeWriteConflict(context.Background(), "test:e1", true)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrConflict)

	err = tx.checkEdgeWriteConflict(context.Background(), "test:e1", true)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrConflict)

	// Endpoint deleted-after-start branch -> conflict.
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:c", Labels: []string{"User"}})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	tx2, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx2.SetNamespace("test"))
	tx2.readTS = MVCCVersion{CommitTimestamp: time.Unix(0, 0).UTC(), CommitSequence: 0}
	defer tx2.Rollback()

	// Tombstone endpoint after tx2 readTS.
	require.NoError(t, engine.DeleteNode(t.Context(), "test:c"))
	err = tx2.checkEdgeEndpointConflicts(context.Background(), &Edge{ID: "test:ec", StartNode: "test:c", EndNode: "test:b", Type: "REL"})
	require.Error(t, err)
}

func TestBadgerTransaction_GetNodesByLabelLocked_Branches(t *testing.T) {
	runGetNodesByLabelLockedReadTSCases(t, []getNodesByLabelLockedReadTSCase{
		{name: "pinned begin snapshot", nodeID: "test:u1", label: "User", namespace: "test"},
		{name: "pinned explicit nonzero readTS", nodeID: "test:u1", label: "User", namespace: "test", readTS: func() MVCCVersion {
			return MVCCVersion{CommitTimestamp: time.Now().UTC(), CommitSequence: 1}
		}},
	})
}

func TestBadgerTransaction_ConflictHelperAdditionalBranches(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:n1", Labels: []string{"User"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "test:n2", Labels: []string{"User"}})
	require.NoError(t, err)
	require.NoError(t, engine.CreateEdge(t.Context(), &Edge{ID: "test:e", StartNode: "test:n1", EndNode: "test:n2", Type: "REL"}))

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))

	// Missing entities on create-conflict checks are non-conflicting.
	require.NoError(t, tx.checkNodeCreateConflict(context.Background(), "test:missing"))
	require.NoError(t, tx.checkEdgeWriteConflict(context.Background(), "test:missing", true))
	// Existing heads already visible to this transaction are also non-conflicting.
	require.NoError(t, tx.checkNodeCreateConflict(context.Background(), "test:n1"))
	require.NoError(t, tx.checkEdgeWriteConflict(context.Background(), "test:e", true))

	// snapshotIsolationConflict orders by timestamp first: same sequence
	// with a newer timestamp is a conflict.
	tx.readTS = MVCCVersion{CommitTimestamp: time.Unix(10, 0).UTC(), CommitSequence: 9}
	require.True(t, tx.snapshotIsolationConflict(MVCCVersion{
		CommitTimestamp: time.Unix(20, 0).UTC(),
		CommitSequence:  9,
	}))
	require.False(t, tx.snapshotIsolationConflict(MVCCVersion{
		CommitTimestamp: time.Unix(5, 0).UTC(),
		CommitSequence:  9,
	}))
	// Max sequence fallback to timestamp compare.
	tx.readTS = MVCCVersion{CommitTimestamp: time.Unix(10, 0).UTC(), CommitSequence: maxMVCCCommitSequence}
	require.True(t, tx.snapshotIsolationConflict(MVCCVersion{
		CommitTimestamp: time.Unix(11, 0).UTC(),
		CommitSequence:  maxMVCCCommitSequence,
	}))

	// nil edge shortcut branch.
	require.NoError(t, tx.checkEdgeEndpointConflicts(context.Background(), nil))

	// Endpoint not found in either head/body => invalid edge.
	err = tx.checkEdgeEndpointConflicts(context.Background(), &Edge{ID: "test:e-missing", StartNode: "test:missing", EndNode: "test:n2", Type: "REL"})
	require.ErrorIs(t, err, ErrInvalidEdge)
}

func beginAdjacencyTransaction(t *testing.T, engine *BadgerEngine, implicit bool) *BadgerTransaction {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.SetImplicit(implicit))
	return tx
}

func adjacencyConflictFixture(t *testing.T, edgeID EdgeID, properties map[string]any) *BadgerEngine {
	t.Helper()
	engine := newTestEngine(t)
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := engine.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"N"}})
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(t.Context(), &Edge{ID: edgeID, StartNode: "test:a", EndNode: "test:b", Type: "REL", Properties: properties}))
	return engine
}

func TestBadgerTransaction_CheckNodeAdjacencyConflict_Branches(t *testing.T) {
	engine := adjacencyConflictFixture(t, "test:e1", map[string]any{"v": int64(1)})

	tx := beginAdjacencyTransaction(t, engine, false)

	// Old read timestamp to force conflict after concurrent edge write.
	tx.readTS = MVCCVersion{CommitTimestamp: time.Unix(0, 0).UTC(), CommitSequence: 0}
	require.NoError(t, engine.UpdateEdge(t.Context(), EdgeUpdateRequest{After: &Edge{ID: "test:e1", StartNode: "test:a", EndNode: "test:b", Type: "REL", Properties: map[string]any{"v": int64(2)}}}))

	err := tx.checkNodeAdjacencyConflict(context.Background(), "test:a", nil)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrConflict)

	// Node without dictionary/index entries uses empty-prefix path and should not fail.
	require.NoError(t, tx.checkNodeAdjacencyConflict(context.Background(), "test:missing", nil))
}

func TestBadgerTransaction_CheckNodeAdjacencyConflict_IgnoresStaleIndexEntries(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:a", Labels: []string{"N"}})
	require.NoError(t, err)

	require.NoError(t, engine.withUpdate(context.Background(), updateRequest{}, func(view *badger.Txn) error {
		prefix := engine.outgoingIndexPrefixString("test:a")
		require.NotNil(t, prefix)
		if err := view.Set(append(append([]byte{}, prefix...), []byte("bad")...), nil); err != nil {
			return err
		}
		nodeNum, ok := engine.idDict.lookupNodeNumID("test:a")
		require.True(t, ok)
		if err := view.Set(outgoingIndexKey(nodeNum, 999999999), nil); err != nil {
			return err
		}
		missingHeadKey, err := engine.outgoingIndexKeyString(view, "test:a", "test:missing-head")
		if err != nil {
			return err
		}
		return view.Set(missingHeadKey, nil)
	}))

	tx := beginAdjacencyTransaction(t, engine, false)
	require.NoError(t, tx.checkNodeAdjacencyConflict(context.Background(), "test:a", nil))
}

func TestBadgerTransaction_CheckNodeAdjacencyConflict_HeadDecodeErrorBranch(t *testing.T) {
	engine := adjacencyConflictFixture(t, "test:e-bad-head", nil)

	// Corrupt the edge MVCC head so loadEdgeMVCCHeadInTxn returns a decode error.
	require.NoError(t, engine.withUpdate(context.Background(), updateRequest{}, func(txn *badger.Txn) error {
		headKey, err := engine.mvccEdgeHeadKeyString(txn, "test:e-bad-head")
		if err != nil {
			return err
		}
		return txn.Set(headKey, []byte{0x01})
	}))

	tx := beginAdjacencyTransaction(t, engine, false)
	tx.readTS = MVCCVersion{CommitTimestamp: time.Unix(0, 0).UTC(), CommitSequence: 0}

	err := tx.checkNodeAdjacencyConflict(context.Background(), "test:a", nil)
	require.Error(t, err)
}

func TestBadgerTransaction_CheckEdgeUniqueness_CompositeMissingPropertyBranches(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:a", Labels: []string{"N"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "test:b", Labels: []string{"N"}})
	require.NoError(t, err)
	require.NoError(t, engine.CreateEdge(t.Context(), &Edge{
		ID:         "test:e1",
		StartNode:  "test:a",
		EndNode:    "test:b",
		Type:       "REL",
		Properties: map[string]any{"k1": "v1", "k2": "v2"},
	}))

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))

	c := Constraint{
		Type:       ConstraintUnique,
		Label:      "REL",
		Properties: []string{"k1", "k2"},
	}
	candidate := &Edge{
		ID:         "test:new",
		StartNode:  "test:a",
		EndNode:    "test:b",
		Type:       "REL",
		Properties: map[string]any{"k1": "v1"}, // Missing k2 triggers allPresent=false branches.
	}

	// Pending-edge branch (allPresent=false => nil).
	tx.pendingEdges["test:pending"] = &Edge{
		ID:         "test:pending",
		Type:       "REL",
		Properties: map[string]any{"k1": "v1", "k2": "x"},
	}
	require.NoError(t, tx.checkEdgeUniqueness(context.Background(), candidate, c, "test"))

	// Committed-edge branch (allPresent=false => nil).
	tx.pendingEdges = map[EdgeID]*Edge{}
	require.NoError(t, tx.checkEdgeUniqueness(context.Background(), candidate, c, "test"))
}

func TestBadgerTransaction_NodeConstraintExtraBranches(t *testing.T) {
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))

	schema := engine.GetSchemaForNamespace("test")
	require.NoError(t, schema.AddConstraint(Constraint{
		Name:          "domain_status",
		Type:          ConstraintDomain,
		Label:         "User",
		Properties:    []string{"status"},
		AllowedValues: []any{"ok", "ready"},
	}))
	require.NoError(t, schema.AddConstraint(Constraint{
		Name:       "node_key_user",
		Type:       ConstraintNodeKey,
		Label:      "User",
		Properties: []string{"tenant", "email"},
	}))

	// Domain constraint branch: disallowed value.
	err = tx.validateNodeConstraints(context.Background(), &Node{
		ID:         "test:u1",
		Labels:     []string{"User"},
		Properties: map[string]any{"status": "bad"},
	})
	require.Error(t, err)

	// Node key pending compareValues mismatch branch.
	tx.pendingNodes["test:u2"] = &Node{
		ID:         "test:u2",
		Labels:     []string{"User"},
		Properties: map[string]any{"tenant": "t1", "email": "other@example.com"},
	}
	err = tx.checkNodeKeyConstraint(context.Background(), &Node{
		ID:         "test:u3",
		Labels:     []string{"User"},
		Properties: map[string]any{"tenant": "t1", "email": "u3@example.com"},
	}, Constraint{Type: ConstraintNodeKey, Label: "User", Properties: []string{"tenant", "email"}})
	require.NoError(t, err)
}

func TestBadgerTransaction_BulkCreateEdges_NodeVisibleDeletedBranch(t *testing.T) {
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, tx.SetNamespace("test"))
	tx.deletedNodes["test:deleted"] = struct{}{}

	err = tx.BulkCreateEdges(t.Context(), []*Edge{{
		ID:        "test:e-del",
		StartNode: "test:deleted",
		EndNode:   "test:other",
		Type:      "REL",
	}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "start node")
}

func TestBadgerTransaction_PinNamespaceFromIDLocked_RefreshFailureBranch(t *testing.T) {
	engine := newTestMemoryEngine(t)
	controller := &txLifecycleControllerStub{enabled: true, err: ErrMVCCResourcePressure}
	engine.SetLifecycleController(controller)

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NotNil(t, tx)
	defer tx.Rollback()

	tx.mu.Lock()
	err = tx.pinNamespaceFromIDLocked("test:n1")
	tx.mu.Unlock()
	require.ErrorIs(t, err, ErrMVCCResourcePressure)
	require.Equal(t, "", tx.namespace)
}

func TestBadgerTransaction_Commit_OperationCallbacksMatrix(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:s", Labels: []string{"N"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "test:e", Labels: []string{"N"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "test:cm-node-delete", Labels: []string{"User"}})
	require.NoError(t, err)
	require.NoError(t, engine.CreateEdge(t.Context(), &Edge{
		ID:        "test:cm-edge-deleted-with-node",
		StartNode: "test:cm-node-delete",
		EndNode:   "test:e",
		Type:      "REL",
	}))

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	defer tx.Rollback()

	require.NoError(t, tx.SetMetadata(map[string]interface{}{"trace_id": "abc123"}))

	tx.operations = []Operation{
		{
			Type: OpCreateNode,
			Node: &Node{
				ID:         "test:cm-node-create",
				Labels:     []string{"User"},
				Properties: map[string]any{"email": "create@example.com"},
			},
		},
		{
			Type: OpUpdateNode,
			Node: &Node{
				ID:         "test:cm-node-update",
				Labels:     []string{"User"},
				Properties: map[string]any{"email": "after@example.com"},
			},
			OldNode: &Node{
				ID:         "test:cm-node-update",
				Labels:     []string{"User"},
				Properties: map[string]any{"email": "before@example.com"},
			},
		},
		{
			Type:           OpDeleteNode,
			NodeID:         "test:cm-node-delete",
			OldNode:        &Node{ID: "test:cm-node-delete", Labels: []string{"User"}, Properties: map[string]any{"email": "gone@example.com"}},
			DeletedEdgeIDs: []EdgeID{"test:cm-edge-deleted-with-node"},
		},
		{
			Type: OpCreateEdge,
			Edge: &Edge{ID: "test:cm-edge-create", StartNode: "test:s", EndNode: "test:e", Type: "REL"},
		},
		{
			Type:    OpUpdateEdge,
			Edge:    &Edge{ID: "test:cm-edge-update", StartNode: "test:s", EndNode: "test:e", Type: "REL2"},
			OldEdge: &Edge{ID: "test:cm-edge-update", StartNode: "test:s", EndNode: "test:e", Type: "REL1"},
		},
		{
			Type:    OpDeleteEdge,
			EdgeID:  "test:cm-edge-delete",
			OldEdge: &Edge{ID: "test:cm-edge-delete", StartNode: "test:s", EndNode: "test:e", Type: "REL"},
		},
		{
			Type: OpUpdateEmbedding,
			Node: &Node{ID: "test:cm-embed"},
		},
	}

	require.NoError(t, tx.Commit())
	require.Equal(t, TxStatusCommitted, tx.Status)
	require.NotZero(t, tx.CommitVersion.CommitSequence)
}

func TestBadgerTransaction_Commit_WritesWithoutNamespaceBranch(t *testing.T) {
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()

	tx.operations = []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:cm-no-ns", Labels: []string{"N"}}}}
	tx.namespace = ""

	err = tx.Commit()
	require.Error(t, err)
	require.Contains(t, err.Error(), "no pinned namespace")
	require.Equal(t, TxStatusRolledBack, tx.Status)
}

func TestAdjacencyConflictIgnoresPreviouslyDeletedUnstagedRelationship(t *testing.T) {
	engine := adjacencyConflictFixture(t, "test:stale", nil)
	key := append([]byte(nil), engine.outgoingIndexKeyStringLookup("test:a", "test:stale")...)
	require.NotEmpty(t, key)
	require.NoError(t, engine.DeleteEdge(t.Context(), "test:stale"))
	// Retain an obsolete index entry, not a relationship body. Integrity
	// enumeration must not turn this into a predecessor the frame removes.
	require.NoError(t, engine.withUpdate(t.Context(), updateRequest{}, func(view *badger.Txn) error {
		return view.Set(key, nil)
	}))
	tx := beginAdjacencyTransaction(t, engine, false)
	require.NoError(t, tx.checkNodeAdjacencyConflict(t.Context(), "test:a", nil))
	require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:a", CascadeEdges))
	require.NoError(t, tx.Commit())
	count, err := engine.EdgeCountByType(t.Context(), "REL")
	require.NoError(t, err)
	require.Zero(t, count)
}
