package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func newMutationEqualityFixture(t *testing.T) *ownKeyFixture {
	t.Helper()
	f := newOwnKeyFixture(t, 0, 0)
	require.NoError(t, f.schema.DropIndex("person_id"))
	require.NoError(t, f.schema.AddUniqueConstraint("person_unique", "Person", "id"))
	f.schema.MarkPropertyIndexesFilled()
	f.create(t, "Person", "person", 2)
	return f
}

func mutationEqualityTestScratch(t *testing.T, key string) (*mutationEqualityScratch, *int64) {
	t.Helper()
	held := new(int64)
	request := &MutationNodePopulationEquality{Property: "id", Value: key,
		Reserve: func(n int64) error { *held += n; return nil },
		Release: func(n int64) { *held -= n }}
	scratch := &mutationEqualityScratch{request: request}
	t.Cleanup(func() { scratch.close(); require.Zero(t, *held) })
	return scratch, held
}

func mutationEqualityTestIndex(t *testing.T, f *ownKeyFixture, tx *BadgerTransaction, scratch *mutationEqualityScratch) *CompositeIndex {
	t.Helper()
	index, err := tx.populationEqualityIndex(f.ctx, []string{"Person"}, scratch.request)
	require.NoError(t, err)
	require.NotNil(t, index, "the control must actually admit the equality proof")
	return index
}

// The original transaction alone cannot retain an entry born after its cut.
// A second hold must protect the current image after capture and before lookup.
func TestMutationEqualityPopulationKeepsCapturedCurrentEntry(t *testing.T) {
	f := newMutationEqualityFixture(t)
	tx := f.begin(t)
	scratch, held := mutationEqualityTestScratch(t, "wanted")
	index := mutationEqualityTestIndex(t, f, tx, scratch)
	f.commit(t, setting("id", "wanted"), "pd:person-00000")
	tx.mu.Lock()
	defer tx.mu.Unlock()
	require.NoError(t, tx.withPopulationEqualityView(f.ctx, scratch, func(current *badger.Txn, known bool) error {
		require.True(t, known)
		// This removes the only current posting AFTER the read cut is captured.
		f.commit(t, setting("id", "gone"), "pd:person-00000")
		before, after, complete, err := tx.populationEqualityCandidates(f.ctx, current, index, scratch)
		require.NoError(t, err)
		require.True(t, complete)
		require.Empty(t, before)
		require.Equal(t, []NodeID{"pd:person-00000"}, after)
		return nil
	}))
	require.Positive(t, *held)
	scratch.close()
	require.Zero(t, *held)
	listed, err := index.currentEntries(f.ctx, "wanted")
	require.NoError(t, err)
	require.Empty(t, listed, "the assertion must depend on history, not the live index")
}

func TestMutationEqualityPopulationRepairsStoredUnpublishedCuts(t *testing.T) {
	for _, operation := range []string{"insert", "update", "delete"} {
		for _, publishBeforeLookup := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/publish_before_lookup=%v", operation, publishBeforeLookup), func(t *testing.T) {
				f := newMutationEqualityFixture(t)
				if operation == "delete" {
					f.commit(t, setting("id", "wanted"), "pd:person-00000")
				}
				tx := f.begin(t)
				scratch, _ := mutationEqualityTestScratch(t, "wanted")
				index := mutationEqualityTestIndex(t, f, tx, scratch)
				peer := f.begin(t)
				expected := NodeID("pd:person-00000")
				switch operation {
				case "insert":
					expected = "pd:born"
					_, err := peer.CreateNode(f.ctx, &Node{ID: expected, Labels: []string{"Person"}, Properties: map[string]any{"id": "wanted"}})
					require.NoError(t, err)
				case "update":
					node, err := peer.GetNode(f.ctx, expected)
					require.NoError(t, err)
					after := copyNode(node)
					after.Properties["id"] = "wanted"
					require.NoError(t, peer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: node, After: after}))
				case "delete":
					require.NoError(t, peer.DeleteGraphNode(f.ctx, expected, CascadeEdges))
				}
				publish := f.storeOnly(t, peer.Commit)
				tx.mu.Lock()
				defer tx.mu.Unlock()
				require.NoError(t, tx.withPopulationEqualityView(f.ctx, scratch, func(current *badger.Txn, known bool) error {
					require.True(t, known)
					if publishBeforeLookup {
						publish()
					}
					before, after, complete, err := tx.populationEqualityCandidates(f.ctx, current, index, scratch)
					require.NoError(t, err)
					require.True(t, complete)
					if operation == "delete" {
						require.Equal(t, []NodeID{expected}, before)
						require.Empty(t, after)
					} else {
						require.Empty(t, before)
						require.Equal(t, []NodeID{expected}, after)
					}
					return nil
				}))
				publish()
			})
		}
	}
}

func TestMutationEqualityPopulationTransferAndABA(t *testing.T) {
	f := newMutationEqualityFixture(t)
	f.commit(t, setting("id", "wanted"), "pd:person-00000")
	tx := f.begin(t)
	scratch, _ := mutationEqualityTestScratch(t, "wanted")
	index := mutationEqualityTestIndex(t, f, tx, scratch)
	f.commit(t, setting("id", "away"), "pd:person-00000")
	f.commit(t, setting("id", "wanted"), "pd:person-00001")
	tx.mu.Lock()
	defer tx.mu.Unlock()
	require.NoError(t, tx.withPopulationEqualityView(f.ctx, scratch, func(current *badger.Txn, known bool) error {
		require.True(t, known)
		// Transfer back after capture: the union still names BOTH cut identities.
		f.commit(t, setting("id", "other"), "pd:person-00001")
		f.commit(t, setting("id", "wanted"), "pd:person-00000")
		before, after, complete, err := tx.populationEqualityCandidates(f.ctx, current, index, scratch)
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:person-00000"}, before)
		require.Equal(t, []NodeID{"pd:person-00001"}, after)
		return nil
	}))
}

func TestMutationEqualityPopulationDeclinesChangedIndexAuthority(t *testing.T) {
	for _, change := range []string{"drop", "recreate", "recreate_unfilled", "refill", "unknown_scope", "incomplete_value"} {
		t.Run(change, func(t *testing.T) {
			f := newMutationEqualityFixture(t)
			tx := f.begin(t)
			scratch, _ := mutationEqualityTestScratch(t, "person-00000")
			index := mutationEqualityTestIndex(t, f, tx, scratch)
			switch change {
			case "drop":
				require.NoError(t, f.schema.DropConstraint("person_unique"))
			case "recreate", "recreate_unfilled":
				require.NoError(t, f.schema.DropConstraint("person_unique"))
				require.NoError(t, f.schema.AddUniqueConstraint("person_unique", "Person", "id"))
				if change == "recreate" {
					f.fillPropertyIndex(t)
				}
			case "refill":
				f.fillPropertyIndex(t)
			case "incomplete_value":
				require.NoError(t, f.schema.PropertyIndexDelete("Person", "id", "pd:person-00000", "person-00000"))
			case "unknown_scope":
				// Canonical unscoped physical write, not a manually forged floor.
				require.NoError(t, f.engine.withUpdate(f.ctx, updateRequest{}, func(w *badger.Txn) error {
					return w.Set([]byte("equality-proof-unclassified"), []byte("changed"))
				}))
			}
			tx.mu.Lock()
			defer tx.mu.Unlock()
			require.NoError(t, tx.withPopulationEqualityView(f.ctx, scratch, func(current *badger.Txn, known bool) error {
				require.True(t, known)
				_, _, complete, err := tx.populationEqualityCandidates(f.ctx, current, index, scratch)
				require.NoError(t, err)
				require.False(t, complete)
				return nil
			}))
			admitted, err := tx.populationEqualityIndex(f.ctx, []string{"Person"}, scratch.request)
			require.NoError(t, err)
			require.Nil(t, admitted)
		})
	}
}

func TestMutationEqualityPopulationReservationFailureCannotCommit(t *testing.T) {
	for _, failAt := range []int{1, 2, 3, 4, 5} {
		t.Run(fmt.Sprint(failAt), func(t *testing.T) {
			f := newMutationEqualityFixture(t)
			tx := f.begin(t)
			// A prior actual snapshot read prevents MERGE from advancing the
			// whole transaction; its newer unique holder alone becomes current.
			pinned, err := tx.GetNode(f.ctx, "pd:person-00000")
			require.NoError(t, err)
			require.Equal(t, int64(0), pinned.Properties["n"])
			finish := tx.BeginMutationReads(nil)
			f.commit(t, setting("n", int64(1)), "pd:person-00000", "pd:person-00001")
			require.NoError(t, tx.PrepareMergeNodeForWrite(f.ctx, []string{"Person"}, map[string]any{"id": "person-00001"}))
			require.True(t, tx.mixedReadCut.Load(), "actual later lock authority")
			denied := errors.New("equality scratch quota")
			calls := 0
			var held int64
			request := MutationNodePopulationEquality{Property: "id", Value: "person-00000",
				Reserve: func(n int64) error {
					calls++
					if calls == failAt {
						return denied
					}
					held += n
					return nil
				},
				Release: func(n int64) { held -= n }}
			err = tx.ValidateMutationNodePopulation(f.ctx, []string{"Person"}, []string{"id"}, func(n *Node) bool { return n.Properties["id"] == "person-00000" }, request)
			require.ErrorIs(t, err, denied)
			require.Equal(t, failAt, calls)
			require.Zero(t, held)
			_ = finish(f.ctx) // an ignored failure never authorizes publication
			require.Error(t, tx.Commit())
		})
	}
}

func TestMutationEqualityPopulationCanceledViewReleasesScratch(t *testing.T) {
	f := newMutationEqualityFixture(t)
	tx := f.begin(t)
	scratch, held := mutationEqualityTestScratch(t, "person-00000")
	mutationEqualityTestIndex(t, f, tx, scratch)
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	entered := false
	tx.mu.Lock()
	err := tx.withPopulationEqualityView(ctx, scratch, func(*badger.Txn, bool) error { entered = true; return nil })
	tx.mu.Unlock()
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, entered)
	scratch.close()
	require.Zero(t, *held)
	// Managed admission and history leases must have been released: ordinary
	// current reads and rollback still work after the canceled helper.
	_, err = f.engine.GetNode(f.ctx, "pd:person-00000")
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
}

// A transaction can begin after storage publication but before index
// publication. Both cuts then need the same physical repair, independently.
func TestMutationEqualityPopulationRepairsOriginalUnpublishedCut(t *testing.T) {
	f := newMutationEqualityFixture(t)
	peer := f.begin(t)
	node, err := peer.GetNode(f.ctx, "pd:person-00000")
	require.NoError(t, err)
	after := copyNode(node)
	after.Properties["id"] = "wanted"
	require.NoError(t, peer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: node, After: after}))
	publish := f.storeOnly(t, peer.Commit)
	tx := f.begin(t)
	scratch, _ := mutationEqualityTestScratch(t, "wanted")
	index := mutationEqualityTestIndex(t, f, tx, scratch)
	tx.mu.Lock()
	defer tx.mu.Unlock()
	require.NoError(t, tx.withPopulationEqualityView(f.ctx, scratch, func(current *badger.Txn, known bool) error {
		require.True(t, known)
		before, after, complete, err := tx.populationEqualityCandidates(f.ctx, current, index, scratch)
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:person-00000"}, before)
		require.Equal(t, []NodeID{"pd:person-00000"}, after)
		require.Nil(t, tx.unpublished, "temporary proof does not create a retained original-cut repair cache")
		return nil
	}))
	publish()
}
