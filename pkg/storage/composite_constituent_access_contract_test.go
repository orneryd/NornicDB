// NOR-312 audit: the constituent-access contract of the composite engine.
//
// The owner of a composite statement's participant access is
// CompositeEngine.accessConstituent, installed by WithConstituentAccess (see
// pkg/cypher/fabric_participants.go router). This file records, for every
// affected read family, what the current tree does when that access function
// reports a participant it could not open: error-returning reads propagate it,
// and the capability reads that had no error channel now do the same. The
// legacy event callbacks now report admission failure as well.
package storage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// constituentAccessError is the production access-owner failure shape: the
// statement could not open (or register) a participant.
type constituentAccessError struct{ alias string }

func (e *constituentAccessError) Error() string {
	return "constituent " + e.alias + " could not be opened"
}

type lifecycleAdmissionSpy struct {
	Engine
	registrations, pauses, resumes int
}

func (s *lifecycleAdmissionSpy) RegisterSnapshotReader(SnapshotReaderInfo) func() {
	s.registrations++
	return func() {}
}
func (s *lifecycleAdmissionSpy) LifecycleStatus() map[string]interface{} {
	return map[string]interface{}{"enabled": true}
}
func (s *lifecycleAdmissionSpy) TriggerPruneNow(context.Context) error { return nil }
func (s *lifecycleAdmissionSpy) PauseLifecycle()                       { s.pauses++ }
func (s *lifecycleAdmissionSpy) ResumeLifecycle()                      { s.resumes++ }

func newConstituentAccessAudit(t *testing.T) (*CompositeEngine, *CompositeEngine) {
	t.Helper()
	a := NewNamespacedEngine(newTestMemoryEngine(t), "a")
	b := NewNamespacedEngine(newTestMemoryEngine(t), "b")
	for _, fixture := range []struct {
		engine Engine
		values []string
	}{{a, []string{"a-1", "a-2"}}, {b, []string{"b-1", "b-2"}}} {
		for _, id := range fixture.values {
			_, err := fixture.engine.CreateNode(t.Context(), &Node{ID: NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"value": id}})
			if err != nil {
				t.Fatalf("seed %s: %v", id, err)
			}
		}
		if err := fixture.engine.CreateEdge(t.Context(), &Edge{ID: EdgeID("r-" + fixture.values[0]), StartNode: NodeID(fixture.values[0]), EndNode: NodeID(fixture.values[1]), Type: "R"}); err != nil {
			t.Fatalf("seed edge in %s: %v", fixture.values[0], err)
		}
	}
	healthy := NewCompositeEngine(
		map[string]Engine{"a": a, "b": b},
		map[string]string{"a": "a", "b": "b"},
		map[string]string{"a": "read", "b": "read"},
	)
	denied := healthy.WithConstituentAccess(nil, func(alias string, engine Engine, _ bool) (Engine, error) {
		if alias == "b" {
			return nil, &constituentAccessError{alias: alias}
		}
		return engine, nil
	})
	return healthy, denied
}

func nodeValues(nodes []*Node) []string {
	values := make([]string, 0, len(nodes))
	for _, node := range nodes {
		value, _ := node.Properties["value"].(string)
		values = append(values, value)
	}
	return values
}

// TestCompositeHealthyConstituentAccessIsComplete is the healthy control for
// the audit matrix: two available constituents keep their complete results,
// so a failure case cannot be explained by a fixture that was partial anyway.
func TestCompositeHealthyConstituentAccessIsComplete(t *testing.T) {
	healthy, _ := newConstituentAccessAudit(t)
	ctx := t.Context()

	nodes, err := healthy.GetNodesByLabel(ctx, "Doc")
	if err != nil {
		t.Fatalf("GetNodesByLabel: %v", err)
	}
	if got, want := sortedValues(nodeValues(nodes)), []string{"a-1", "a-2", "b-1", "b-2"}; !equalValues(got, want) {
		t.Fatalf("GetNodesByLabel values = %v, want %v", got, want)
	}
	all, err := healthy.AllNodes(ctx)
	if err != nil || len(all) != 4 {
		t.Fatalf("AllNodes = %d, %v, want 4, nil", len(all), err)
	}
	edges, err := healthy.AllEdges(ctx)
	if err != nil || len(edges) != 2 {
		t.Fatalf("AllEdges = %d, %v, want 2, nil", len(edges), err)
	}
	if count, err := healthy.NodeCount(ctx); err != nil || count != 4 {
		t.Fatalf("NodeCount = %d, %v, want 4, nil", count, err)
	}
	if count, err := healthy.EdgeCount(ctx); err != nil || count != 2 {
		t.Fatalf("EdgeCount = %d, %v, want 2, nil", count, err)
	}
	if count, err := healthy.EdgeCountByType(ctx, "R"); err != nil || count != 2 {
		t.Fatalf("EdgeCountByType = %d, %v, want 2, nil", count, err)
	}
	node, err := healthy.GetNode(ctx, "4:b:b-2")
	if err != nil || node == nil || node.Properties["value"] != "b-2" {
		t.Fatalf("GetNode(b-2) = %v, %v", node, err)
	}
	iterated := 0
	if err := healthy.IterateNodes(func(*Node) bool { iterated++; return true }); err != nil || iterated != 4 {
		t.Fatalf("IterateNodes = %d, %v, want 4, nil", iterated, err)
	}
	streamed := 0
	if err := healthy.StreamNodes(ctx, func(*Node) error { streamed++; return nil }); err != nil || streamed != 4 {
		t.Fatalf("StreamNodes = %d, %v, want 4, nil", streamed, err)
	}
	ids := 0
	if err := healthy.ForEachNodeIDByLabel(ctx, "Doc", func(NodeID) bool { ids++; return true }); err != nil || ids != 4 {
		t.Fatalf("ForEachNodeIDByLabel = %d, %v, want 4, nil", ids, err)
	}
	batch, err := healthy.BatchGetNodes(ctx, []NodeID{"4:a:a-1", "4:b:b-1"})
	if err != nil || len(batch) != 2 {
		t.Fatalf("BatchGetNodes = %d, %v, want 2, nil", len(batch), err)
	}
	if degree, err := healthy.GetInDegree(ctx, "4:b:b-2"); err != nil || degree != 1 {
		t.Fatalf("GetInDegree(b-2) = %d, %v, want 1, nil", degree, err)
	}
	if degree, err := healthy.GetOutDegree(ctx, "4:b:b-1"); err != nil || degree != 1 {
		t.Fatalf("GetOutDegree(b-1) = %d, %v, want 1, nil", degree, err)
	}
	if edge, err := healthy.GetEdge(ctx, "5:b:r-b-1"); err != nil || edge == nil {
		t.Fatalf("GetEdge(b:r-b-1) = %v, %v", edge, err)
	}
	if schema := healthy.GetSchema(); schema == nil {
		t.Fatal("GetSchema returned nil for available constituents")
	}
}

// TestCompositeCapabilityAccessFailuresReachCaller is the corrected NOR-312
// contract for the four capability APIs that had no error channel. The
// release-base tree returned their partial success while a constituent was
// unavailable — measured on this fixture, the recorded audit values were
// ListNamespaces healthy=[a b] denied=[a], GraphMutationVersion healthy=6/true
// denied=3/true, PendingEmbeddingsCount healthy=0 denied=0 with no error, and a
// non-nil LifecycleStatus — and the former audit test passed by asserting that
// shape. Each read must now report the participant-open failure and return no
// partial value.
func TestCompositeCapabilityAccessFailuresReachCaller(t *testing.T) {
	healthy, denied := newConstituentAccessAudit(t)

	t.Run("available participants keep complete values", func(t *testing.T) {
		namespaces, err := healthy.ListNamespaces()
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"a", "b"}, namespaces)
		version, supported, err := healthy.GraphMutationVersion()
		require.NoError(t, err)
		require.True(t, supported)
		require.NotZero(t, version)
		pending, err := healthy.PendingEmbeddingsCount()
		require.NoError(t, err)
		require.Zero(t, pending)
		schema, err := healthy.GetSchemaForNamespace("b")
		require.NoError(t, err)
		require.NotNil(t, schema)
	})

	t.Run("an unavailable participant fails the aggregate with no partial value", func(t *testing.T) {
		var accessErr *constituentAccessError

		namespaces, err := denied.ListNamespaces()
		require.ErrorAs(t, err, &accessErr)
		require.Equal(t, "b", accessErr.alias)
		require.Nil(t, namespaces, "a list that omits the failed participant must not be reported")

		version, supported, err := denied.GraphMutationVersion()
		require.ErrorAs(t, err, &accessErr)
		require.Zero(t, version, "a revision that omits the failed participant must not be reported")
		require.False(t, supported)

		pending, err := denied.PendingEmbeddingsCount()
		require.ErrorAs(t, err, &accessErr)
		require.Zero(t, pending, "a count that omits the failed participant must not be reported")

		schema, err := denied.GetSchemaForNamespace("b")
		require.ErrorAs(t, err, &accessErr)
		require.Nil(t, schema, "the owning participant's schema must not be reported as absent")
	})

	t.Run("a qualified lookup ignores an unrelated unavailable participant", func(t *testing.T) {
		schema, err := denied.GetSchemaForNamespace("a")
		require.NoError(t, err)
		require.NotNil(t, schema)
	})
}

// TestCompositeLifecycleAccessFailuresReachCaller verifies that the four
// lifecycle operations report an unavailable participant instead of returning
// a partial status, registration or control success. Legacy event callback
// registration has a separate no-error contract.
func TestCompositeLifecycleAccessFailuresReachCaller(t *testing.T) {
	healthy, denied := newConstituentAccessAudit(t)

	status, err := healthy.LifecycleStatus()
	require.NoError(t, err)
	require.NotNil(t, status)
	var accessErr *constituentAccessError
	status, err = denied.LifecycleStatus()
	require.ErrorAs(t, err, &accessErr)
	require.Nil(t, status)
	require.ErrorAs(t, denied.PauseLifecycle(), &accessErr)
	require.ErrorAs(t, denied.ResumeLifecycle(), &accessErr)
	release, err := denied.RegisterSnapshotReader(SnapshotReaderInfo{ReaderID: "nor312-audit"})
	require.ErrorAs(t, err, &accessErr)
	require.Nil(t, release)
	// A legacy registration must not silently omit the unavailable participant.
	require.ErrorAs(t, denied.OnNodeCreated(func(*Node) {}), &accessErr)
}

func TestCompositeLifecyclePreflightsBeforeSideEffects(t *testing.T) {
	first := &lifecycleAdmissionSpy{Engine: newTestMemoryEngine(t)}
	second := newTestMemoryEngine(t)
	composite := NewCompositeEngine(
		map[string]Engine{"first": first, "second": second},
		map[string]string{"first": "first", "second": "second"},
		map[string]string{"first": "read", "second": "read"},
	).WithConstituentAccess(nil, func(alias string, engine Engine, _ bool) (Engine, error) {
		if alias == "second" {
			return nil, &constituentAccessError{alias: alias}
		}
		return engine, nil
	})
	_, err := composite.RegisterSnapshotReader(SnapshotReaderInfo{ReaderID: "preflight"})
	require.Error(t, err)
	require.Error(t, composite.PauseLifecycle())
	require.Error(t, composite.ResumeLifecycle())
	require.Zero(t, first.registrations, "failed admission cannot leave a reader behind")
	require.Zero(t, first.pauses, "failed admission cannot pause an earlier constituent")
	require.Zero(t, first.resumes, "failed admission cannot resume an earlier constituent")
}

func TestCompositeEventSubscriptionReportsParticipantFailure(t *testing.T) {
	healthy, denied := newConstituentAccessAudit(t)
	var delivered int
	var accessErr *constituentAccessError
	require.ErrorAs(t, SubscribeEvents(denied, EventHandlers{
		NodeCreated: func(*Node) { delivered++ },
	}), &accessErr)
	require.ErrorAs(t, denied.OnNodeCreated(func(*Node) { delivered++ }), &accessErr)
	first, err := healthy.GetConstituentByAlias("a")
	require.NoError(t, err)
	_, err = first.CreateNode(t.Context(), &Node{ID: "a-3", Labels: []string{"Doc"}})
	require.NoError(t, err)
	require.Zero(t, delivered, "failed admission must not leave a partial subscription")

	require.NoError(t, SubscribeEvents(healthy, EventHandlers{
		NodeCreated: func(*Node) { delivered++ },
	}))
	second, err := healthy.GetConstituentByAlias("b")
	require.NoError(t, err)
	_, err = second.CreateNode(t.Context(), &Node{ID: "b-3", Labels: []string{"Doc"}})
	require.NoError(t, err)
	require.Equal(t, 1, delivered, "healthy participants still deliver events")
}

func TestLegacyEventRegistrationsReportParticipantFailure(t *testing.T) {
	_, denied := newConstituentAccessAudit(t)
	for _, owner := range []struct {
		name   string
		engine StorageEventNotifier
	}{
		{"composite", denied},
		{"namespace", NewNamespacedEngine(denied, "outer")},
		{"wal", NewWALEngine(denied, nil)},
	} {
		for _, registration := range []struct {
			name string
			run  func(StorageEventNotifier) error
		}{
			{"node created", func(n StorageEventNotifier) error { return n.OnNodeCreated(func(*Node) {}) }},
			{"node updated", func(n StorageEventNotifier) error { return n.OnNodeUpdated(func(*Node) {}) }},
			{"node deleted", func(n StorageEventNotifier) error { return n.OnNodeDeleted(func(NodeID) {}) }},
			{"edge created", func(n StorageEventNotifier) error { return n.OnEdgeCreated(func(*Edge) {}) }},
			{"edge updated", func(n StorageEventNotifier) error { return n.OnEdgeUpdated(func(*Edge) {}) }},
			{"edge deleted", func(n StorageEventNotifier) error { return n.OnEdgeDeleted(func(EdgeID) {}) }},
		} {
			t.Run(owner.name+"/"+registration.name, func(t *testing.T) {
				var accessErr *constituentAccessError
				require.ErrorAs(t, registration.run(owner.engine), &accessErr)
				require.Equal(t, "b", accessErr.alias)
			})
		}
	}
}

func TestCompositeEventSubscriptionDeduplicatesSharedPublisher(t *testing.T) {
	base := newTestMemoryEngine(t)
	first := NewNamespacedEngine(base, "first")
	second := NewNamespacedEngine(base, "second")
	composite := NewCompositeEngine(
		map[string]Engine{"first": first, "second": second},
		map[string]string{"first": "first", "second": "second"},
		map[string]string{"first": "read", "second": "read"},
	)
	var delivered []NodeID
	require.NoError(t, SubscribeEvents(composite, EventHandlers{
		NodeCreated: func(node *Node) { delivered = append(delivered, node.ID) },
	}))
	_, err := first.CreateNode(t.Context(), &Node{ID: "first-1", Labels: []string{"Doc"}})
	require.NoError(t, err)
	_, err = second.CreateNode(t.Context(), &Node{ID: "second-1", Labels: []string{"Doc"}})
	require.NoError(t, err)
	require.ElementsMatch(t, []NodeID{"first-1", "second-1"}, delivered)
}

func sortedValues(values []string) []string {
	out := append([]string(nil), values...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func equalValues(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestCompositePendingEmbeddingCountReportsConstituentFailure(t *testing.T) {
	healthy, denied := newConstituentAccessAudit(t)
	_, err := ReadPendingEmbeddingCount(t.Context(), healthy, nil)
	require.NoError(t, err)
	_, err = ReadPendingEmbeddingCount(t.Context(), denied, nil)
	var accessErr *constituentAccessError
	require.ErrorAs(t, err, &accessErr)
}
