package storage

import (
	"context"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/stretchr/testify/require"
)

// labelChangeDecayFixture stands up a BadgerEngine with decay enabled and a
// single binding "doc_binding" that targets label "Doc" via a strongly
// suppressing exponential profile. Any label outside that binding has no
// decay attached, so a labels=["Untargeted"] node should never be
// suppressed.
//
// Returns the engine and the absolute time used to backdate "old" entities
// far past the half-life so a single Score evaluation produces a value below
// the visibility threshold.
func labelChangeDecayFixture(t *testing.T) (*BadgerEngine, time.Time) {
	t.Helper()
	eng := newTestEngine(t)
	eng.SetDecayEnabled(true)

	schema := eng.GetSchemaForNamespace("test")
	require.NoError(t, schema.CreateDecayProfileBundle(knowledgepolicy.DecayProfileBundle{
		Name:                "doc_decay",
		Scope:               knowledgepolicy.ScopeNode,
		Function:            knowledgepolicy.DecayFunctionExponential,
		HalfLifeSeconds:     1,
		VisibilityThreshold: 0.10,
		ScoreFrom:           knowledgepolicy.ScoreFromCreated,
		Enabled:             true,
		DecayEnabled:        true,
	}))
	require.NoError(t, schema.CreateDecayProfileBinding(knowledgepolicy.DecayProfileBinding{
		Name:         "doc_binding",
		ProfileRef:   "doc_decay",
		TargetLabels: []string{"Doc"},
	}))

	old := time.Now().Add(-72 * time.Hour)
	return eng, old
}

func createStaleLabelChangeNode(t *testing.T, eng *BadgerEngine, id NodeID, label string, old time.Time) {
	t.Helper()
	_, err := eng.CreateNode(t.Context(), &Node{ID: id, Labels: []string{label}, Properties: map[string]any{"title": "stale"}, CreatedAt: old, UpdatedAt: old})
	require.NoError(t, err)
}

// TestLabelChange_TargetedToUntargeted_RescoresAndUnsuppresses pins down the
// Cypher SET label semantics: a node that was suppressed by a Doc-only
// decay binding must become visible again after its labels change to
// "Untargeted" (no binding). Mirrors `MATCH (n:Doc) SET n:Untargeted
// REMOVE n:Doc`.
func TestLabelChange_TargetedToUntargeted_RescoresAndUnsuppresses(t *testing.T) {
	eng, old := labelChangeDecayFixture(t)

	// Step 1: create as "Doc" and let decay drop it below threshold.
	createStaleLabelChangeNode(t, eng, "test:n1", "Doc", old)

	// Force the suppression evaluator. Confirms the test setup is
	// suppression-eligible before we move labels.
	became, err := eng.EnqueueDeindexIfSuppressed(context.Background(), "test:n1", false)
	require.NoError(t, err)
	require.True(t, became, "precondition: node must start suppressed under Doc binding")

	_, err = eng.GetNode(t.Context(), "test:n1")
	require.ErrorIs(t, err, ErrNotFound, "Doc-bound stale node must read as not-found")

	// Step 2: relabel away from Doc. Cypher: MATCH (n) SET n:Untargeted
	// REMOVE n:Doc — which translates to UpdateNode with new labels.
	require.NoError(t, eng.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{
		ID:         "test:n1",
		Labels:     []string{"Untargeted"},
		Properties: map[string]any{"title": "stale"},
		CreatedAt:  old,
		UpdatedAt:  old,
	}}))

	// Step 3: the rescore must clear suppression. Without rebind,
	// the persisted VisibilitySuppressed flag would still be true
	// and filterEntityByDecay short-circuits → not-found.
	got, err := eng.GetNode(t.Context(), "test:n1")
	require.NoError(t, err,
		"rebind: relabeling away from a suppressing binding must un-suppress on next read")
	require.Equal(t, []string{"Untargeted"}, got.Labels)
	require.False(t, got.RuntimeMetadata().VisibilitySuppressed,
		"the suppressed flag must be cleared because the new labels have no binding")
}

// TestLabelChange_UntargetedToTargeted_RescoresAndSuppresses is the
// vice-versa case: a node that was visible under labels with no decay
// binding must become suppressed after relabeling to "Doc" if its age
// already places it below the threshold. Mirrors `MATCH (n:Untargeted)
// SET n:Doc REMOVE n:Untargeted`.
func TestLabelChange_UntargetedToTargeted_RescoresAndSuppresses(t *testing.T) {
	eng, old := labelChangeDecayFixture(t)

	// Untargeted → no decay bound → visible regardless of age.
	createStaleLabelChangeNode(t, eng, "test:n2", "Untargeted", old)
	got, err := eng.GetNode(t.Context(), "test:n2")
	require.NoError(t, err, "precondition: untargeted stale node is visible")
	require.False(t, got.RuntimeMetadata().VisibilitySuppressed)

	// Relabel into Doc — now the binding applies and the age should
	// suppress it on the next read.
	require.NoError(t, eng.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{
		ID:         "test:n2",
		Labels:     []string{"Doc"},
		Properties: map[string]any{"title": "stale"},
		CreatedAt:  old,
		UpdatedAt:  old,
	}}))

	_, err = eng.GetNode(t.Context(), "test:n2")
	require.ErrorIs(t, err, ErrNotFound,
		"rebind: relabeling into a suppressing binding must suppress on next read")
}

// TestLabelChange_TargetedToTargeted_StaysSuppressed sanity-checks that the
// fix doesn't unsuppress a node whose new labels still match a suppressing
// binding.
func TestLabelChange_TargetedToTargeted_StaysSuppressed(t *testing.T) {
	eng, old := labelChangeDecayFixture(t)

	// Add a second binding for "Article" with the same suppressing profile.
	require.NoError(t, eng.GetSchemaForNamespace("test").CreateDecayProfileBinding(
		knowledgepolicy.DecayProfileBinding{
			Name:         "article_binding",
			ProfileRef:   "doc_decay",
			TargetLabels: []string{"Article"},
		}))

	createStaleLabelChangeNode(t, eng, "test:n3", "Doc", old)
	became, err := eng.EnqueueDeindexIfSuppressed(context.Background(), "test:n3", false)
	require.NoError(t, err)
	require.True(t, became)

	require.NoError(t, eng.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{
		ID:         "test:n3",
		Labels:     []string{"Article"},
		Properties: map[string]any{"title": "stale"},
		CreatedAt:  old,
		UpdatedAt:  old,
	}}))

	_, err = eng.GetNode(t.Context(), "test:n3")
	require.ErrorIs(t, err, ErrNotFound,
		"a node moving between two suppressing bindings must remain suppressed")
}

// TestLabelChange_ReadModifyWrite_TargetedToUntargeted is the realistic
// Cypher SET label flow: the application reads the suppressed node out via
// the *unfiltered* path (e.g. an admin reveal query, or via the lower-level
// engine that surfaces the persisted struct), changes its labels, and
// writes it back. The persisted VisibilitySuppressed flag travels along
// in the round-trip.
//
// Without label-change rescore, the rewritten node carries the stale
// "true" flag forever and filterEntityByDecay short-circuits to suppress
// on every future read — even though the new labels don't bind to any
// suppressing profile. That's the actual bug the user is asking about.
func TestLabelChange_ReadModifyWrite_TargetedToUntargeted_RescoresOnUpdate(t *testing.T) {
	eng, old := labelChangeDecayFixture(t)

	createStaleLabelChangeNode(t, eng, "test:rmw", "Doc", old)
	became, err := eng.EnqueueDeindexIfSuppressed(context.Background(), "test:rmw", false)
	require.NoError(t, err)
	require.True(t, became, "precondition: must suppress under Doc binding")

	// Read the persisted node directly through badger to bypass the
	// in-memory cache, so the precondition proves the actual on-disk flag.
	persisted := readLabelChangeStoredNode(t, eng, "test:rmw")
	require.True(t, persisted.RuntimeMetadata().VisibilitySuppressed,
		"the persisted struct must reflect suppressed state for the test to be meaningful")

	// Modify labels (Cypher: REMOVE :Doc SET :Untargeted) and write back.
	// VisibilitySuppressed=true tags along in the round-trip.
	persisted.Labels = []string{"Untargeted"}
	require.NoError(t, eng.UpdateNode(t.Context(), NodeUpdateRequest{After: persisted}))

	// The new labels have no decay binding, so on the next read the score
	// must NOT be suppressed. We re-fetch the persisted struct directly
	// from badger (bypassing the in-memory cache) to verify the flag has
	// actually been cleared on disk independently of any cached image.
	// Every restart or secondary reader must observe the same transition.
	afterUpdate := readLabelChangeStoredNode(t, eng, "test:rmw")
	require.False(t, afterUpdate.RuntimeMetadata().VisibilitySuppressed,
		"persisted suppression flag must be cleared on disk by UpdateNode after a label rebind")
	require.Equal(t, []string{"Untargeted"}, afterUpdate.Labels)

	// And the GetNode read path must also see the node visible.
	got, err := eng.GetNode(t.Context(), "test:rmw")
	require.NoError(t, err)
	require.False(t, got.RuntimeMetadata().VisibilitySuppressed)
	require.Equal(t, []string{"Untargeted"}, got.Labels)
}

// TestLabelChange_ReadModifyWrite_UntargetedToTargeted_RescoresOnUpdate
// is the vice-versa case: a node with no binding (visible, flag=false on
// disk) is round-tripped, relabeled to a suppressing binding, and written
// back. The persisted flag must flip to true on the same Update so the
// node is suppressed on the very next read.
func TestLabelChange_ReadModifyWrite_UntargetedToTargeted_RescoresOnUpdate(t *testing.T) {
	eng, old := labelChangeDecayFixture(t)

	createStaleLabelChangeNode(t, eng, "test:rmw2", "Untargeted", old)

	// Read persisted struct directly — flag should be false to start.
	persisted := readLabelChangeStoredNode(t, eng, "test:rmw2")
	require.False(t, persisted.RuntimeMetadata().VisibilitySuppressed)

	// Cypher SET label :Doc REMOVE label :Untargeted — labels move INTO
	// the suppressing binding; the rescore on UpdateNode must flip the
	// persisted flag immediately.
	persisted.Labels = []string{"Doc"}
	require.NoError(t, eng.UpdateNode(t.Context(), NodeUpdateRequest{After: persisted}))

	afterUpdate := readLabelChangeStoredNode(t, eng, "test:rmw2")
	require.True(t, afterUpdate.RuntimeMetadata().VisibilitySuppressed,
		"label change INTO a suppressing binding must mark the persisted flag suppressed")
	require.Equal(t, []string{"Doc"}, afterUpdate.Labels)

	_, err := eng.GetNode(t.Context(), "test:rmw2")
	require.ErrorIs(t, err, ErrNotFound,
		"GetNode must return not-found because the node is now suppressed under the Doc binding")
}

// TestLabelChange_NoDecayLabelToNoDecayLabel_StaysVisible is the trivial
// vice-versa companion: untargeted on both sides, must stay visible.
func TestLabelChange_NoDecayLabelToNoDecayLabel_StaysVisible(t *testing.T) {
	eng, old := labelChangeDecayFixture(t)

	createStaleLabelChangeNode(t, eng, "test:n4", "Untargeted", old)

	require.NoError(t, eng.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{
		ID:         "test:n4",
		Labels:     []string{"Other"},
		Properties: map[string]any{"title": "stale"},
		CreatedAt:  old,
		UpdatedAt:  old,
	}}))

	got, err := eng.GetNode(t.Context(), "test:n4")
	require.NoError(t, err)
	require.False(t, got.RuntimeMetadata().VisibilitySuppressed)
	require.Equal(t, []string{"Other"}, got.Labels)
}

// readLabelChangeStoredNode keeps the persisted-state oracle independent of
// caches and visibility filters, including the full body needed for updates.
func readLabelChangeStoredNode(t *testing.T, engine *BadgerEngine, id NodeID) *Node {
	t.Helper()
	var node *Node
	require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(nodeKey(id))
		if err != nil {
			return err
		}
		return item.Value(func(value []byte) error {
			var err error
			node, err = engine.decodeNodeWithEmbeddings(txn, value, id)
			return err
		})
	}))
	return node
}

// A metadata scan still needs the complete scoring image when decay rules
// choose a promotion profile from the row's property values.
func TestPropertyKeysRespectDecayPolicy(t *testing.T) {
	db, old := labelChangeDecayFixture(t)
	schema := db.GetSchemaForNamespace("test")
	profile := validPromoProfile("retain")
	profile.ScoreFloor = .5
	require.NoError(t, schema.CreatePromotionProfile(profile))
	require.NoError(t, schema.CreatePromotionPolicy(knowledgepolicy.PromotionPolicyDef{
		Name: "priority", TargetLabels: []string{"Doc"}, Enabled: true,
		WhenClauses: []knowledgepolicy.PromotionPolicyWhenClause{{Predicate: "n.priority >= 3", ProfileRef: profile.Name}},
	}))
	ctx := t.Context()
	ids := []NodeID{"test:low", "test:high"}
	for i, id := range ids {
		_, err := db.CreateNode(ctx, &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"priority": int64(2 + i)}, CreatedAt: old, UpdatedAt: old})
		require.NoError(t, err)
	}
	for _, cold := range []bool{false, true} {
		for _, keys := range []bool{false, true} {
			if cold {
				for _, id := range ids {
					db.cacheDeleteNode(id, nodeCacheAllForms)
				}
			}
			var seen []NodeID
			require.NoError(t, db.StreamNodesWithOptions(ctx, StreamNodesOptions{
				Label: "Doc", ApplyDecayFilter: true, QueryNodes: true, StripEmbeddings: true, PropertyKeysOnly: keys,
			}, func(node *Node) error {
				require.Contains(t, node.Properties, "priority")
				seen = append(seen, node.ID)
				return nil
			}))
			require.Equal(t, []NodeID{ids[1]}, seen, "cold=%v, keysOnly=%v", cold, keys)
		}
	}
}
