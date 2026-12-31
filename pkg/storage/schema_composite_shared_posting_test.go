package storage

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// indexPosting is one list of nodes of an index, read anew at every call.
type indexPosting struct {
	name      string
	ids       func() []NodeID
	positions *postingPositions
}

func indexPostings(idx *CompositeIndex) (postings []indexPosting) {
	for key := range idx.values {
		postings = append(postings, indexPosting{"single property", func() []NodeID { return idx.values[key] }, idx.sharedValues[key]})
	}
	for hash := range idx.fullIndex {
		postings = append(postings, indexPosting{"full key", func() []NodeID { return idx.fullIndex[hash] }, idx.sharedFull[hash]})
	}
	for hash := range idx.prefixIndex {
		postings = append(postings, indexPosting{"leading part", func() []NodeID { return idx.prefixIndex[hash] }, idx.sharedPrefixes[hash]})
	}
	return postings
}

// TestFilingANodeDoesNotCompareEveryNodeWithItsKey counts the entries of a long
// posting that filing one more node looks at. The test uses a node whose home
// slot is empty, so the membership table can reject it without inspecting IDs.
// For each entry in turn, the test puts the new ID in the entry's place. A
// filing that scans the ordered list would mistake it for an existing member.
func TestFilingANodeDoesNotCompareEveryNodeWithItsKey(t *testing.T) {
	const nodes = 4 * sharedPostingThreshold
	for _, properties := range [][]string{{"state"}, {"state", "kind"}, {"state", "kind", "owner"}} {
		t.Run(fmt.Sprintf("%d properties", len(properties)), func(t *testing.T) {
			idx := &CompositeIndex{Label: "Job", Properties: properties, fullIndex: map[string][]NodeID{}, prefixIndex: map[string][]NodeID{}}
			common := map[string]interface{}{}
			for _, property := range properties {
				common[property] = "same"
			}
			for i := range nodes {
				require.NoError(t, idx.ReplaceNode(t.Context(), NodeID(fmt.Sprintf("test:n%d", i)), nil, common))
			}
			for _, posting := range indexPostings(idx) {
				require.Len(t, posting.ids(), nodes)
				require.NotNil(t, posting.positions)
				var id NodeID
				for probe := range nodes * 4 {
					candidate := NodeID(fmt.Sprintf("test:probe%d", probe))
					if posting.positions.slots[posting.positions.home(candidate)] == 0 {
						id = candidate
						break
					}
				}
				require.NotEmpty(t, id, "could not find an empty home slot")
				compared := 0
				for i := range nodes {
					require.Zero(t, posting.positions.slots[posting.positions.home(id)])
					entry := posting.ids()[i]
					posting.ids()[i] = id
					require.NoError(t, idx.ReplaceNode(t.Context(), id, nil, common))
					if len(posting.ids()) == nodes {
						compared++
					}
					posting.ids()[i] = entry
					idx.RemoveNode(id, common)
					require.Len(t, posting.ids(), nodes)
				}
				require.Zero(t, compared, "%s: filing one node compared it with this many of the %d nodes that have its key", posting.name, nodes)
			}
		})
	}
}

// TestCompositePostingsMatchPlainListsAfterRandomChanges files, moves and
// removes nodes of a few keys, so that the postings pass the size from which
// they have a membership set in both directions, and compares every lookup with
// plain lists kept in filing order.
func TestCompositePostingsMatchPlainListsAfterRandomChanges(t *testing.T) {
	random := rand.New(rand.NewSource(1074))
	idx := &CompositeIndex{Label: "Job", Properties: []string{"state", "kind"}, fullIndex: map[string][]NodeID{}, prefixIndex: map[string][]NodeID{}}
	type image struct{ state, kind int }
	stored, lists := map[NodeID]image{}, map[string][]NodeID{}
	properties := func(i image) map[string]interface{} {
		return map[string]interface{}{"state": int64(i.state), "kind": int64(i.kind)}
	}
	keys := func(i image) []string { return []string{fmt.Sprint(i.state), fmt.Sprint(i.state, i.kind)} }
	for step := range 12000 {
		id := NodeID(fmt.Sprintf("test:n%d", random.Intn(600)))
		old, exists := stored[id]
		var before, after map[string]interface{}
		var next image
		remove := step%4000 > 3000 || random.Intn(4) == 0 // the lists shrink again and again
		if exists {
			before = properties(old)
		}
		if !remove {
			next = image{random.Intn(2), random.Intn(3)}
			after = properties(next)
		}
		for i, key := range keys(old) {
			if exists && (remove || keys(next)[i] != key) {
				lists[key] = removeNodeID(lists[key], id)
			}
		}
		if remove {
			delete(stored, id)
		} else {
			stored[id] = next
			for _, key := range keys(next) {
				lists[key] = appendUnique(lists[key], id)
			}
		}
		require.NoError(t, idx.ReplaceNode(t.Context(), id, before, after))
		if step%250 != 0 {
			continue
		}
		for state := range 2 {
			require.True(t, slices.Equal(lists[fmt.Sprint(state)], compositePosting(t, idx, state)), "step %d: the leading part %d", step, state)
			for kind := range 3 {
				require.True(t, slices.Equal(lists[fmt.Sprint(state, kind)], compositePosting(t, idx, state, kind)), "step %d: the full key %d, %d", step, state, kind)
			}
		}
	}
	for id, i := range stored {
		idx.RemoveNode(id, properties(i))
	}
	require.Empty(t, idx.prefixIndex)
	require.Empty(t, idx.fullIndex)
}

// compositePosting looks up the nodes of a full key or of its leading part.
func compositePosting(t *testing.T, idx *CompositeIndex, values ...int) []NodeID {
	t.Helper()
	keys := make([]interface{}, len(values))
	for i, value := range values {
		keys[i] = int64(value)
	}
	if len(keys) == len(idx.Properties) {
		return checkedIndexRead[[]NodeID](t)(idx.LookupFull(t.Context(), keys...))
	}
	return checkedIndexRead[[]NodeID](t)(idx.LookupPrefix(t.Context(), keys...))
}

// TestCompositePostingsAfterRebuildAndClone files nodes again after the index
// was emptied, as a restore does, and into copied lists, as a transaction that
// changes the schema does: no membership may outlive the list it describes.
func TestCompositePostingsAfterRebuildAndClone(t *testing.T) {
	engine := newTestEngine(t)
	schema := engine.GetSchema()
	require.NoError(t, schema.AddCompositeIndex("job_state", "Job", []string{"state", "kind"}))
	idx, _ := schema.GetCompositeIndex("job_state")
	common := map[string]interface{}{"state": int64(1), "kind": int64(1)}
	var ids []NodeID
	for i := range 2 * sharedPostingThreshold {
		ids = append(ids, NodeID(fmt.Sprintf("test:n%d", i)))
		require.NoError(t, idx.ReplaceNode(t.Context(), ids[i], nil, common))
	}
	copied := &CompositeIndex{Label: idx.Label, Properties: idx.Properties, fullIndex: cloneSchemaIndexValues(idx.fullIndex), prefixIndex: cloneSchemaIndexValues(idx.prefixIndex)}
	for _, id := range append(slices.Clone(ids[:3]), "test:new") {
		require.NoError(t, copied.ReplaceNode(t.Context(), id, nil, common))
	}
	want := append(slices.Clone(ids), "test:new")
	require.Equal(t, want, compositePosting(t, copied, 1))
	require.Equal(t, want, compositePosting(t, copied, 1, 1))
	require.Equal(t, ids, compositePosting(t, idx, 1), "the copy is independent")

	require.NoError(t, engine.rebuildUniqueConstraintValues("test", schema))
	require.Empty(t, compositePosting(t, idx, 1))
	require.NoError(t, idx.ReplaceNode(t.Context(), ids[1], common, common))
	require.Equal(t, ids[1:2], compositePosting(t, idx, 1))
	require.Equal(t, ids[1:2], compositePosting(t, idx, 1, 1))
}
