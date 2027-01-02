package storage

import (
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// requireTablesFit checks that the table of each posting finds every member at its place.
func requireTablesFit(t *testing.T, idx *CompositeIndex) {
	t.Helper()
	for _, posting := range indexPostings(idx) {
		if posting.positions == nil {
			require.LessOrEqual(t, len(posting.ids()), sharedPostingThreshold, posting.name)
			continue
		}
		for at, id := range posting.ids() {
			_, found := posting.positions.find(posting.ids(), id)
			require.Equal(t, at, found, "%s: %s", posting.name, id)
		}
	}
}

// A posting whose order has changed still finds, files and removes each of its members.
func TestOrderedPostingKeepsItsTable(t *testing.T) {
	for _, properties := range [][]string{{"k"}, {"k", "v"}} {
		for _, count := range []int{1, 63, 64, 65, 200} {
			t.Run(fmt.Sprintf("%d properties, %d members", len(properties), count), func(t *testing.T) {
				idx := &CompositeIndex{Properties: properties, fullIndex: map[string][]NodeID{}, prefixIndex: map[string][]NodeID{}}
				value := map[string]any{"k": "same", "v": "same"}
				file := func(id NodeID) { require.NoError(t, idx.IndexNode(t.Context(), id, value)) }
				lists := func() (all [][]NodeID) {
					for _, posting := range indexPostings(idx) {
						all = append(all, posting.ids())
					}
					return all
				}
				var want []NodeID
				for i := range count + count/4 {
					id := NodeID(fmt.Sprintf("test:%d", i))
					file(id)
					want = append(want, id)
				}
				for _, id := range want[count:] { // the table knows deletions when it is ordered
					idx.RemoveNode(id, value)
				}
				want = want[:count]
				slices.Reverse(want)
				require.NoError(t, idx.orderPostings(func(ids []NodeID) error { slices.Reverse(ids); return nil }))
				requireTablesFit(t, idx)
				for _, id := range want {
					file(id)
				}
				for _, list := range lists() {
					require.Equal(t, want, list, "filed again")
				}
				file("test:new")
				want = append(want, "test:new")
				for len(want) > 0 {
					at := len(want) / 2
					idx.RemoveNode(want[at], value)
					want = slices.Delete(slices.Clone(want), at, at+1)
					for _, list := range lists() {
						require.Equal(t, want, list)
					}
					requireTablesFit(t, idx)
				}
				require.Empty(t, lists())
			})
		}
	}
}

// An order that is given up leaves every posting with a table that fits.
func TestOrderedPostingAfterAnError(t *testing.T) {
	idx := &CompositeIndex{Properties: []string{"k"}}
	for i := range 300 {
		require.NoError(t, idx.IndexNode(t.Context(), NodeID(fmt.Sprintf("test:%d", i)), map[string]any{"k": int64(i % 3)}))
	}
	asked, stop := 0, errors.New("stop")
	require.ErrorIs(t, idx.orderPostings(func(ids []NodeID) error {
		if asked++; asked == 2 {
			return stop
		}
		slices.Reverse(ids)
		return nil
	}), stop)
	requireTablesFit(t, idx)
}

// relationshipIndexStore is a store with relationships of one type and an index on them.
type relationshipIndexStore struct {
	*BadgerEngine
	dir        string
	properties []string
}

func newRelationshipIndexStore(t *testing.T, properties []string) *relationshipIndexStore {
	t.Helper()
	s := &relationshipIndexStore{dir: t.TempDir(), properties: properties}
	s.BadgerEngine = openReadingTestStore(t, s.dir)
	for _, id := range []NodeID{"db:a", "db:b"} {
		_, err := s.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"N"}})
		require.NoError(t, err)
	}
	require.NoError(t, s.GetSchemaForNamespace("db").AddRangeIndexForEntity("rel", "REL", properties, ConstraintEntityRelationship))
	return s
}

func (s *relationshipIndexStore) create(t *testing.T, name string, k int) {
	t.Helper()
	require.NoError(t, s.CreateEdge(t.Context(), &Edge{ID: EdgeID("db:" + name), Type: "REL", StartNode: "db:a", EndNode: "db:b", Properties: map[string]any{"k": int64(k), "v": int64(2)}}))
}

func (s *relationshipIndexStore) change(t *testing.T, name string, properties map[string]any) {
	t.Helper()
	before, err := s.GetEdge(t.Context(), EdgeID("db:"+name))
	require.NoError(t, err)
	after := *before
	after.Properties = map[string]any{"k": before.Properties["k"], "v": before.Properties["v"]}
	for name, value := range properties {
		after.Properties[name] = value
	}
	require.NoError(t, s.UpdateEdge(t.Context(), EdgeUpdateRequest{Before: before, After: &after}))
}

func (s *relationshipIndexStore) restart(t *testing.T) {
	t.Helper()
	require.NoError(t, s.Close())
	s.BadgerEngine = openReadingTestStore(t, s.dir)
}

func (s *relationshipIndexStore) restore(t *testing.T) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "backup")
	require.NoError(t, s.Backup(file))
	require.NoError(t, s.Close())
	s.dir = t.TempDir()
	s.BadgerEngine = openReadingTestStore(t, s.dir)
	require.NoError(t, s.Restore(file))
}

// requireRight compares what the index gives for each value, and what it lists, with the
// stored relationships.
func (s *relationshipIndexStore) requireRight(t *testing.T, step string, values int) {
	t.Helper()
	stored, err := s.GetStoredEdgesByType(t.Context(), "REL")
	require.NoError(t, err)
	want, all := make([][]EdgeID, values), []NodeID{}
	for _, edge := range stored {
		k := edge.Properties["k"].(int64)
		want[k], all = append(want[k], edge.ID), append(all, NodeID(edge.ID))
	}
	for k := range values {
		given := []any{int64(k), int64(2)}[:len(s.properties)]
		edges, handled, err := s.LookupEdgesByPropertyEqualityInNamespace(t.Context(), "db", "REL", s.properties, given)
		require.NoError(t, err)
		require.True(t, handled)
		var got []EdgeID
		for _, edge := range edges {
			got = append(got, edge.ID)
		}
		require.ElementsMatch(t, want[k], got, "%s: value %d", step, k)
	}
	// A deleted relationship that is still listed is read in vain and not seen above.
	idx, err := s.relationshipUniqueRetainedIndex(t.Context(), relationshipUniqueIndexKey{"db", "REL", relationshipPropertyKey(s.properties)})
	require.NoError(t, err)
	require.NotNil(t, idx)
	listed := map[string][]NodeID{}
	for _, posting := range indexPostings(idx.index) {
		if posting.name != "leading part" {
			listed[posting.name] = append(listed[posting.name], posting.ids()...)
		}
	}
	for name, ids := range listed {
		require.ElementsMatch(t, all, ids, "%s: %s", step, name)
	}
	requireTablesFit(t, idx.index)
}

func TestRelationshipIndexAfterAStart(t *testing.T) {
	for _, properties := range [][]string{{"k"}, {"k", "v"}} {
		for _, count := range []int{63, 64, 65, 200} {
			for way, again := range map[string]func(*relationshipIndexStore, *testing.T){"restart": (*relationshipIndexStore).restart, "restore": (*relationshipIndexStore).restore} {
				t.Run(fmt.Sprintf("%s, %d properties, %d relationships", way, len(properties), count), func(t *testing.T) {
					s := newRelationshipIndexStore(t, properties)
					name := func(i int) string { return fmt.Sprintf("r%04d", 9999-i) } // the keys run against the numbers
					for i := range count {
						s.create(t, name(i), 1)
					}
					again(s, t)
					s.requireRight(t, "after the start", 2)
					for i := range 16 {
						s.change(t, name(i), map[string]any{"note": "x"})
					}
					s.requireRight(t, "16 written", 2)
					for i := range 16 {
						s.change(t, name(i+16), map[string]any{"k": int64(0)})
					}
					s.requireRight(t, "16 with another value", 2)
					for i := range 16 {
						require.NoError(t, s.DeleteEdge(t.Context(), EdgeID("db:"+name(i))))
					}
					s.requireRight(t, "16 deleted", 2)
					for i := range 16 {
						s.create(t, name(i), 1)
					}
					s.requireRight(t, "16 created again", 2)
				})
			}
		}
	}
}

// Random writes, deletions, starts and restores: the index gives what the store holds.
func TestRelationshipIndexAtRandom(t *testing.T) {
	for seed := range int64(4) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()
			random, values := rand.New(rand.NewSource(seed)), 3
			s := newRelationshipIndexStore(t, [][]string{{"k"}, {"k", "v"}}[seed%2])
			var names []string
			next := 0
			for step := range 8 {
				for range 150 {
					switch what := random.Intn(10); {
					case what < 5 || len(names) == 0:
						name := fmt.Sprintf("r%03x-%d", random.Intn(4096), next)
						next++
						s.create(t, name, random.Intn(values))
						names = append(names, name)
					case what < 7:
						s.change(t, names[random.Intn(len(names))], map[string]any{"note": int64(random.Intn(100))})
					case what < 8:
						s.change(t, names[random.Intn(len(names))], map[string]any{"k": int64(random.Intn(values))})
					default:
						at := random.Intn(len(names))
						require.NoError(t, s.DeleteEdge(t.Context(), EdgeID("db:"+names[at])))
						names = slices.Delete(names, at, at+1)
					}
				}
				s.requireRight(t, fmt.Sprintf("step %d", step), values)
				if random.Intn(3) == 0 {
					s.restore(t)
				} else {
					s.restart(t)
				}
				s.requireRight(t, fmt.Sprintf("step %d, started again", step), values)
			}
		})
	}
}
