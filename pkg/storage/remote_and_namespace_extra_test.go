package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j/dbtype"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

type adjacentFallbackEngine struct {
	Engine
	outgoing []*Edge
	incoming []*Edge
	outErr   error
	inErr    error
}

func (e *adjacentFallbackEngine) ReadAdjacentEdges(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error) {
	if request.Direction == AdjacentBoth {
		return readBothAdjacentEdges(ctx, request, func(direction AdjacentEdgeRead) ([]*Edge, error) {
			return e.ReadAdjacentEdges(ctx, direction)
		})
	}
	if request.Direction == AdjacentIncoming {
		if e.inErr != nil {
			return nil, e.inErr
		}
		return e.incoming, nil
	}
	if e.outErr != nil {
		return nil, e.outErr
	}
	return e.outgoing, nil
}

type adjacentDirectEngine struct {
	*adjacentFallbackEngine
	adjOut []*Edge
	adjIn  []*Edge
	adjErr error
}

type namespaceLifecycleRecorder struct {
	Engine
	scheduledInterval time.Duration
	scheduleErr       error
	debtLimit         int
	debtKeys          []MVCCLifecycleDebtKey
	accesses          []string
}

func (e *namespaceLifecycleRecorder) SetLifecycleSchedule(interval time.Duration) error {
	e.scheduledInterval = interval
	return e.scheduleErr
}

func (e *namespaceLifecycleRecorder) TopLifecycleDebtKeys(limit int) []MVCCLifecycleDebtKey {
	e.debtLimit = limit
	return e.debtKeys
}

func (e *namespaceLifecycleRecorder) RecordMaterializedAccess(entityID string) {
	e.accesses = append(e.accesses, entityID)
}

func (e *adjacentDirectEngine) ReadAdjacentEdges(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error) {
	if request.Direction != AdjacentBoth {
		return e.adjacentFallbackEngine.ReadAdjacentEdges(ctx, request)
	}
	if e.adjErr != nil {
		return nil, e.adjErr
	}
	return combineAdjacentEdgeHalves(ctx, request.Node, e.adjOut, e.adjIn)
}

func TestRemoteExtraNormalizeBoltValues(t *testing.T) {
	node := dbtype.Node{ElementId: "node-element", Labels: []string{"Doc", "File"}, Props: map[string]interface{}{"id": "node-id", "name": "readme"}}
	normalizedNode := normalizeBoltValue(node).(RemoteEntityValue)
	require.Equal(t, "node-element", normalizedNode["elementId"])
	require.Equal(t, "node-id", normalizedNode["id"])
	require.Equal(t, []interface{}{"Doc", "File"}, normalizedNode["labels"])
	require.Equal(t, map[string]interface{}{"id": "node-id", "name": "readme"}, normalizedNode["properties"])

	rel := dbtype.Relationship{ElementId: "rel-element", StartElementId: "start", EndElementId: "end", Type: "LINKS", Props: map[string]interface{}{"id": "rel-id", "weight": 2}}
	normalizedRel := normalizeBoltValue(rel).(RemoteEntityValue)
	require.Equal(t, "rel-element", normalizedRel["elementId"])
	require.Equal(t, "rel-id", normalizedRel["id"])
	require.Equal(t, "LINKS", normalizedRel["type"])
	require.Equal(t, "start", normalizedRel["startNodeElementId"])
	require.Equal(t, "end", normalizedRel["endNodeElementId"])
	require.Equal(t, map[string]interface{}{"id": "rel-id", "weight": 2}, normalizedRel["properties"])

	require.Equal(t, []interface{}{"a", "b"}, toInterfaceSlice([]string{"a", "b"}))
	require.Equal(t, "plain", normalizeBoltValue("plain"))
}

func TestStorageExtraMVCCConstructorAndPendingNoop(t *testing.T) {
	engine := fixtureowner.Own(t, fixtureowner.Track(t, NewMemoryEngineWithMVCCHistory(), ErrStorageClosed))
	require.NotNil(t, engine)

	badger := newIsolatedBadgerEngine(t)
	badger.AddToPendingEmbeddings("nornic:n1")
	require.Zero(t, badger.PendingEmbeddingsCount(), "there is no such node")
	plantMark(t, badger, "nornic:n1")
	require.Equal(t, 1, badger.PendingEmbeddingsCount())
	badger.InvalidatePendingEmbeddingsIndex()
	require.Equal(t, 1, badger.PendingEmbeddingsCount())
}

func TestNamespacedExtraAdjacentEdgesBranches(t *testing.T) {
	fallback := &adjacentFallbackEngine{
		Engine: newTestMemoryEngine(t),
		outgoing: []*Edge{
			{ID: "tenant:e1", StartNode: "tenant:n1", EndNode: "tenant:n2"},
			{ID: "other:e2", StartNode: "other:n1", EndNode: "other:n2"},
		},
		incoming: []*Edge{{ID: "tenant:e3", StartNode: "tenant:n3", EndNode: "tenant:n1"}},
	}
	ns := NewNamespacedEngine(fallback, "tenant")
	both, err := ns.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Direction: AdjacentBoth, Node: "n1"})
	require.NoError(t, err)
	require.Equal(t, []*Edge{
		{Database: "tenant", ID: "e1", StartNode: "n1", EndNode: "n2"},
		{Database: "tenant", ID: "e3", StartNode: "n3", EndNode: "n1"},
	}, both)
	require.Empty(t, fallback.outgoing[0].Database, "source annotations must not mutate the stored input")
	require.Empty(t, fallback.incoming[0].Database)

	wantErr := errors.New("adjacent failed")
	direct := &adjacentDirectEngine{adjacentFallbackEngine: &adjacentFallbackEngine{Engine: newTestMemoryEngine(t)}, adjErr: wantErr}
	ns = NewNamespacedEngine(direct, "tenant")
	_, err = ns.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Direction: AdjacentBoth, Node: "n1"})
	require.ErrorIs(t, err, wantErr)

	direct.adjErr = nil
	direct.adjOut = []*Edge{{ID: "tenant:e4", StartNode: "tenant:n1", EndNode: "tenant:n4"}}
	direct.adjIn = []*Edge{{ID: "other:e5", StartNode: "other:n5", EndNode: "other:n1"}}
	both, err = ns.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Direction: AdjacentBoth, Node: "n1"})
	require.NoError(t, err)
	require.Equal(t, []*Edge{{Database: "tenant", ID: "e4", StartNode: "n1", EndNode: "n4"}}, both)

	fallback.outErr = wantErr
	ns = NewNamespacedEngine(fallback, "tenant")
	_, err = ns.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Direction: AdjacentBoth, Node: "n1"})
	require.ErrorIs(t, err, wantErr)

	fallback.outErr = nil
	fallback.inErr = wantErr
	_, err = ns.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Direction: AdjacentBoth, Node: "n1"})
	require.ErrorIs(t, err, wantErr)
}

func TestNamespacedExtraLifecycleLabelAndAccessBranches(t *testing.T) {
	base := newTestMemoryEngine(t)
	recorder := &namespaceLifecycleRecorder{
		Engine:   base,
		debtKeys: []MVCCLifecycleDebtKey{{LogicalKey: "tenant:n1", DebtBytes: 42}},
	}
	ns := NewNamespacedEngine(recorder, "tenant")

	_, err := base.CreateNode(t.Context(), &Node{ID: "tenant:n1", Labels: []string{"Person", "User"}})
	require.NoError(t, err)
	_, err = base.CreateNode(t.Context(), &Node{ID: "tenant:n2", Labels: []string{"person"}})
	require.NoError(t, err)
	_, err = base.CreateNode(t.Context(), &Node{ID: "other:n3", Labels: []string{"Person"}})
	require.NoError(t, err)

	// tenant:n2 is :person, another label (#862).
	count, err := ns.NodeCountByLabel(t.Context(), "Person")
	require.NoError(t, err)
	require.EqualValues(t, 1, count)

	require.NoError(t, ns.SetLifecycleSchedule(2*time.Minute))
	require.Equal(t, 2*time.Minute, recorder.scheduledInterval)
	require.Equal(t, recorder.debtKeys, ns.TopLifecycleDebtKeys(7))
	require.Equal(t, 7, recorder.debtLimit)

	ns.RecordMaterializedAccess("n1")
	ns.RecordMaterializedAccess("tenant:n2")
	require.Equal(t, []string{"tenant:n1", "tenant:n2"}, recorder.accesses)

	plain := NewNamespacedEngine(base, "tenant")
	require.NoError(t, plain.SetLifecycleSchedule(time.Second))
	require.Nil(t, plain.TopLifecycleDebtKeys(1))
	plain.RecordMaterializedAccess("n1")
}
