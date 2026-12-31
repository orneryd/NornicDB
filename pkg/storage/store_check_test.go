package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// killedTestStore is a store whose owner was never stopped in order, and what is known of
// everything that was written into it.
type killedTestStore struct {
	dir      string
	kept     int
	entities []*killedTestEntity
}

// killedTestEntity is one node or relationship. Its state is a number, or -1 when it was
// deleted.
type killedTestEntity struct {
	kind     headKind
	id       string
	shape    string
	versions []MVCCVersion
	states   []int64
}

func (e *killedTestEntity) now() int64 { return e.states[len(e.states)-1] }

func openKilledTestStore(t testing.TB, dir string, kept int) (*BadgerEngine, error) {
	t.Helper()
	b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, HighPerformance: true, VerifyNodeIndexes: true,
		EngineOptions: EngineOptions{RetentionPolicy: RetentionPolicy{MaxVersionsPerKey: kept}}}))
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = b.Close() })
	return b, nil
}

// finishStart does what the server does with a store before it answers.
func finishStart(t testing.TB, b *BadgerEngine) error {
	t.Helper()
	clean, err := b.ConsumeCleanShutdownMarker(t.Context())
	require.NoError(t, err)
	require.False(t, clean)
	require.NoError(t, b.RebuildTemporalIndexes(t.Context()))
	return b.RebuildMVCCHeads(t.Context())
}

func startKilledTestStore(t testing.TB, dir string, kept int) *BadgerEngine {
	t.Helper()
	b, err := openKilledTestStore(t, dir, kept)
	require.NoError(t, err)
	require.NoError(t, finishStart(t, b))
	return b
}

func newKilledTestStore(t testing.TB, kept int, temporal bool) *killedTestStore {
	t.Helper()
	ctx := t.Context()
	s := &killedTestStore{dir: t.TempDir(), kept: kept}
	b := startKilledTestStore(t, s.dir, kept)
	if temporal {
		schema := b.GetSchemaForNamespace("a")
		require.NoError(t, schema.AddConstraint(Constraint{Name: "facts", Type: ConstraintTemporal, Label: "Fact", Properties: []string{"key", "valid_from", "valid_to"}}))
	}
	write := func(e *killedTestEntity, state int64) {
		var err error
		existed := len(e.states) > 0 && e.now() >= 0
		from, now := time.Unix(state*1000, 0).UTC(), time.Now() // as Cypher does
		properties := map[string]any{"v": state, "text": "the same in all versions", "key": e.id, "valid_from": from, "valid_to": from.Add(time.Second)}
		switch {
		case e.kind == nodeHeads && state < 0:
			err = b.DeleteNode(ctx, NodeID(e.id))
		case e.kind == nodeHeads && existed:
			err = b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: NodeID(e.id), Labels: []string{"Fact", fmt.Sprint("L", state%2)}, Properties: properties, UpdatedAt: now}})
		case e.kind == nodeHeads:
			_, err = b.CreateNode(ctx, &Node{ID: NodeID(e.id), Labels: []string{"Fact", "L1"}, Properties: properties, UpdatedAt: now})
		case state < 0:
			err = b.DeleteEdge(ctx, EdgeID(e.id))
		default:
			namespace := namespaceForNodeID(NodeID(e.id))
			edge := &Edge{ID: EdgeID(e.id), StartNode: NodeID(namespace + ":end0"), EndNode: NodeID(namespace + ":end1"), Type: "KNOWS", Properties: properties, UpdatedAt: now}
			if existed {
				err = b.UpdateEdge(ctx, EdgeUpdateRequest{After: edge})
			} else {
				err = b.CreateEdge(ctx, edge)
			}
		}
		require.NoError(t, err)
		head, headErr := s.head(b, e)
		require.NoError(t, headErr)
		require.Equal(t, state < 0, head.Tombstoned)
		if n := len(e.versions); n > 0 {
			require.True(t, head.Version.CommitTimestamp.After(e.versions[n-1].CommitTimestamp), "every state has a time of its own")
		}
		e.versions, e.states = append(e.versions, head.Version), append(e.states, state)
	}
	for _, namespace := range []string{"a", "b"} {
		for i := range 2 {
			_, err := b.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("%s:end%d", namespace, i)), Labels: []string{"End", fmt.Sprint("E", i)}})
			require.NoError(t, err)
		}
	}
	shapes := []struct {
		name   string
		states []int64
	}{
		{"created once", []int64{1}},
		{"changed", []int64{1, 2, 3}},
		{"deleted", []int64{1, 2, -1}},
		{"created again", []int64{1, -1, 2}},
		{"created again and changed", []int64{1, 2, -1, 3, 4}},
	}
	for round := range 5 {
		for _, shape := range shapes {
			for kind := range headKinds {
				for _, namespace := range []string{"a", "b"} {
					s.entities = append(s.entities, &killedTestEntity{kind: kind, shape: shape.name, id: fmt.Sprintf("%s:%s-%d-%s", namespace, kind, round, shape.name)})
				}
			}
		}
	}
	for step := range 5 {
		for i, e := range s.entities {
			if states := shapes[i/4%len(shapes)].states; step < len(states) {
				write(e, states[step])
			}
		}
	}
	// Every start folds what the last commits added to the counts. It is no part of this.
	require.NoError(t, b.foldAllLabelCountDeltas(ctx))
	require.NoError(t, b.foldAllEdgeTypeCountDeltas(ctx))
	require.NoError(t, b.Close())
	return s
}

func (s *killedTestStore) head(b *BadgerEngine, e *killedTestEntity) (MVCCHead, error) {
	if e.kind == nodeHeads {
		return b.GetNodeCurrentHead(context.Background(), NodeID(e.id))
	}
	return b.GetEdgeCurrentHead(context.Background(), EdgeID(e.id))
}

// answers are the state at each of the versions, asked for by its time, then the newest
// one, then the stored one. What was not kept is not asked for.
func (s *killedTestStore) answers(b *BadgerEngine, e *killedTestEntity) []string {
	ctx := context.Background()
	describe := func(properties map[string]any, err error) string {
		switch {
		case errors.Is(err, ErrNotFound), errors.Is(err, ErrNotVisibleAtSnapshot):
			return "none"
		case err != nil:
			return "error: " + err.Error()
		}
		return fmt.Sprint(properties["v"])
	}
	read := func(node func() (*Node, error), edge func() (*Edge, error)) string {
		if e.kind == nodeHeads {
			found, err := node()
			if found == nil {
				return describe(nil, err)
			}
			return describe(found.Properties, err)
		}
		found, err := edge()
		if found == nil {
			return describe(nil, err)
		}
		return describe(found.Properties, err)
	}
	var all []string
	for i, version := range e.versions {
		if s.kept == 0 && i < len(e.versions)-1 {
			continue
		}
		version.CommitSequence = maxMVCCCommitSequence
		all = append(all, read(func() (*Node, error) { return b.GetNodeVisibleAt(ctx, NodeID(e.id), version) },
			func() (*Edge, error) { return b.GetEdgeVisibleAt(ctx, EdgeID(e.id), version) }))
	}
	all = append(all, read(func() (*Node, error) { return b.GetNodeLatestVisible(ctx, NodeID(e.id)) },
		func() (*Edge, error) { return b.GetEdgeLatestVisible(ctx, EdgeID(e.id)) }))
	return append(all, read(func() (*Node, error) { return b.GetNode(ctx, NodeID(e.id)) },
		func() (*Edge, error) { return b.GetEdge(ctx, EdgeID(e.id)) }))
}

func (s *killedTestStore) truth(e *killedTestEntity) []string {
	var all []string
	describe := func(state int64) string {
		if state < 0 {
			return "none"
		}
		return fmt.Sprint(state)
	}
	for i, state := range e.states {
		if s.kept > 0 || i == len(e.states)-1 {
			all = append(all, describe(state))
		}
	}
	return append(all, describe(e.now()), describe(e.now()))
}

// truthAfterRepair is the truth, but for the time of the last version if this was lost with
// its head: what is stored is then a new version, and nobody knows since when it is there.
func (s *killedTestStore) truthAfterRepair(t testing.TB, b *BadgerEngine, e *killedTestEntity) []string {
	t.Helper()
	truth := s.truth(e)
	head, err := s.head(b, e)
	require.NoError(t, err)
	if head.Version.Compare(e.versions[len(e.versions)-1]) > 0 {
		truth[len(truth)-3] = "none"
	}
	return truth
}

func (s *killedTestStore) copy(t testing.TB) *killedTestStore {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS(s.dir)))
	return &killedTestStore{dir: dir, kept: s.kept, entities: s.entities}
}

// storedKeys is everything the store holds.
func storedKeys(t testing.TB, b *BadgerEngine) map[string]string {
	t.Helper()
	all := make(map[string]string)
	require.NoError(t, b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			value, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			all[fmt.Sprintf("%x", it.Item().Key())] = fmt.Sprintf("%x", value)
		}
		return nil
	}))
	return all
}

func requireSameKeys(t testing.TB, want, got map[string]string) {
	t.Helper()
	var different []string
	for key, value := range want {
		if now, stored := got[key]; !stored {
			different = append(different, "gone: "+key+" = "+value)
		} else if now != value {
			different = append(different, "changed: "+key+" = "+value+" -> "+now)
		}
	}
	for key, value := range got {
		if _, stored := want[key]; !stored {
			different = append(different, "new: "+key+" = "+value)
		}
	}
	slices.Sort(different)
	require.Empty(t, different)
}

// wrongHeads names what a reading has found, after looking at it again.
func wrongHeads(t testing.TB, b *BadgerEngine, found *headFindings) []string {
	t.Helper()
	var wrong []string
	for kind := range headKinds {
		require.NoError(t, found.of[kind].err)
		require.False(t, found.of[kind].unnumbered.Load())
		for number, some := found.of[kind].wrong.from(0, anyNumber); some; number, some = found.of[kind].wrong.from(number+1, anyNumber) {
			id, _ := kind.idOf(b.idDict, number)
			wrong = append(wrong, id)
		}
	}
	return wrong
}

func requireRightHeads(t testing.TB, b *BadgerEngine) {
	t.Helper()
	reading, err := b.checkStore(t.Context(), storeChecks{heads: true})
	require.NoError(t, err)
	require.Empty(t, wrongHeads(t, b, reading.heads))
}

// A kill damages nothing by itself. The starts after it leave every key as it was, byte
// for byte, and every kept version can be read. The rebuild of the releases before gave
// nearly everything another version, and the kept versions of what had been changed could
// not be read any more.
func TestStartAfterAKillLeavesAnUndamagedStoreAsItIs(t *testing.T) {
	for _, kept := range []int{0, 3, 10} {
		for _, temporal := range []bool{false, true} {
			t.Run(fmt.Sprintf("kept=%d/temporal=%v", kept, temporal), func(t *testing.T) {
				s := newKilledTestStore(t, kept, temporal)
				b, err := openKilledTestStore(t, s.dir, kept)
				require.NoError(t, err)
				// What the opening finds is what the repair will look at.
				require.Empty(t, wrongHeads(t, b, b.headsAtOpening.Load()))
				before := storedKeys(t, b)
				require.NoError(t, b.Close())
				for range 2 {
					b = startKilledTestStore(t, s.dir, kept)
					requireSameKeys(t, before, storedKeys(t, b))
					for _, e := range s.entities {
						require.Equal(t, s.truth(e), s.answers(b, e), e.id)
						head, err := s.head(b, e)
						require.NoError(t, err)
						require.Equal(t, e.versions[len(e.versions)-1], head.Version, e.id)
					}
					require.NoError(t, b.Close())
				}
			})
		}
	}
}

// A store whose heads were rebuilt by an older release after an earlier kill: without
// history it opens without a finding. With history the rebuild had set the heads of
// everything that was changed back to its newest record. They are put back, so every kept
// version can be read again, and the starts after that find nothing.
func TestStartAfterAKillPutsBackHeadsThatAnOlderReleaseSetBack(t *testing.T) {
	for _, kept := range []int{0, 10} {
		t.Run(fmt.Sprintf("kept=%d", kept), func(t *testing.T) {
			s := newKilledTestStore(t, kept, false)
			b, err := openKilledTestStore(t, s.dir, kept)
			require.NoError(t, err)
			require.NoError(t, b.referenceRebuildHeads(t))
			// Numbers that were given since that start.
			for i := range 5 {
				_, err := b.CreateNode(t.Context(), &Node{ID: NodeID(fmt.Sprintf("a:since%d", i))})
				require.NoError(t, err)
			}
			require.NoError(t, b.foldAllLabelCountDeltas(t.Context()))
			var setBack []string
			for _, e := range s.entities {
				if kept > 0 && (e.shape == "changed" || e.shape == "created again and changed") {
					setBack = append(setBack, e.id)
					require.NotEqual(t, s.truth(e), s.answers(b, e), "the older release loses the kept versions")
				}
			}
			keys := storedKeys(t, b)
			require.NoError(t, b.Close())
			for start := range 3 {
				b, err = openKilledTestStore(t, s.dir, kept)
				require.NoError(t, err)
				found := wrongHeads(t, b, b.headsAtOpening.Load())
				if start == 0 {
					require.ElementsMatch(t, setBack, found)
				} else {
					require.Empty(t, found)
				}
				var text bytes.Buffer
				b.log = slog.New(slog.NewTextHandler(&text, nil))
				require.NoError(t, finishStart(t, b))
				if start == 0 && kept > 0 {
					require.Contains(t, text.String(), fmt.Sprintf("kind=node put_back=%d earlier_states_lost=0 left_alone=0", len(setBack)/2))
					require.Contains(t, text.String(), fmt.Sprintf("kind=relationship put_back=%d earlier_states_lost=0 left_alone=0", len(setBack)/2))
					keys = storedKeys(t, b)
				} else {
					require.NotContains(t, text.String(), "put_back")
					requireSameKeys(t, keys, storedKeys(t, b))
				}
				times := make(map[string]time.Time) // of each number
				for _, e := range s.entities {
					require.Equal(t, s.truth(e), s.answers(b, e), e.id)
					head, err := s.head(b, e)
					require.NoError(t, err)
					if slices.Contains(setBack, e.id) {
						require.Equal(t, e.versions[len(e.versions)-1], head.Version, e.id)
					}
					number := fmt.Sprint(namespaceForNodeID(NodeID(e.id)), head.Version.CommitSequence)
					if at, given := times[number]; given {
						require.Equal(t, at, head.Version.CommitTimestamp, "a number is given once")
					}
					times[number] = head.Version.CommitTimestamp
				}
				for i := range 5 {
					head, err := b.GetNodeCurrentHead(t.Context(), NodeID(fmt.Sprintf("a:since%d", i)))
					require.NoError(t, err)
					require.NotContains(t, times, fmt.Sprint("a", head.Version.CommitSequence))
				}
				require.NoError(t, b.Close())
			}
		})
	}
}

// A start after an orderly stop compares the heads as well, with the time of the last change.
// So it also finds what an older release set back long ago, however often the store was
// stopped in order since: neither those starts nor the mark say anything about it.
func TestFirstOrderlyStartPutsBackHeadsThatAnOlderReleaseSetBack(t *testing.T) {
	ctx := t.Context()
	s := newKilledTestStore(t, 10, false)
	b := startKilledTestStore(t, s.dir, 10)
	require.NoError(t, b.referenceRebuildHeads(t))
	require.NoError(t, b.MarkCleanShutdown(ctx))
	require.NoError(t, b.Close())
	for start := range 3 {
		b, err := openKilledTestStore(t, s.dir, 10)
		require.NoError(t, err)
		require.Equal(t, start == 0, len(wrongHeads(t, b, b.headsAtOpening.Load())) > 0)
		clean, err := b.ConsumeCleanShutdownMarker(ctx)
		require.NoError(t, err)
		require.True(t, clean)
		requireRightHeads(t, b)
		for _, e := range s.entities {
			require.Equal(t, s.truth(e), s.answers(b, e), e.id)
		}
		require.NoError(t, b.MarkCleanShutdown(ctx))
		requireStoredByteMarker(t, b, cleanShutdownMarkerKey, cleanWithNodeIndexesAndLiveEdgeHeads)
		require.NoError(t, b.Close())
	}
}

// A head that was set back is found by the record of its own version, and put back if nothing
// was written since, whatever the stored state says about its last change: the time can be
// copied, or be of a clock that was wrong. What is not stored and has lost its head is found
// as well.
func TestOrderlyStartFindsWhatTheTimeOfChangeHides(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	b := startKilledTestStore(t, dir, 10)
	first := time.Now().UTC()
	times := map[NodeID]time.Time{"a:same": first, "a:earlier": first.Add(-time.Hour), "a:later": first.Add(time.Hour), "a:none": {}}
	states := make(map[NodeID][2]MVCCHead)
	for id, at := range times {
		_, err := b.CreateNode(ctx, &Node{ID: id, CreatedAt: first, UpdatedAt: first, Properties: map[string]any{"v": int64(1)}})
		require.NoError(t, err)
		before, err := b.GetNodeCurrentHead(ctx, id)
		require.NoError(t, err)
		require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: id, CreatedAt: first, UpdatedAt: at, Properties: map[string]any{"v": int64(2)}}}))
		after, err := b.GetNodeCurrentHead(ctx, id)
		require.NoError(t, err)
		states[id] = [2]MVCCHead{before, after}
	}
	_, err := b.CreateNode(ctx, &Node{ID: "a:gone"})
	require.NoError(t, err)
	require.NoError(t, b.DeleteNode(ctx, "a:gone"))
	gone, err := b.GetNodeCurrentHead(ctx, "a:gone")
	require.NoError(t, err)
	require.NoError(t, b.referenceRebuildHeads(t))
	putHeadFault(t, b, &killedTestEntity{kind: nodeHeads, id: "a:gone"}, headFaultMissing)
	require.NoError(t, b.MarkCleanShutdown(ctx))
	require.NoError(t, b.Close())

	b, err = openKilledTestStore(t, dir, 10)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"a:same", "a:earlier", "a:later", "a:none", "a:gone"}, wrongHeads(t, b, b.headsAtOpening.Load()))
	clean, err := b.ConsumeCleanShutdownMarker(ctx)
	require.NoError(t, err)
	require.True(t, clean)
	requireRightHeads(t, b)
	head, err := b.GetNodeCurrentHead(ctx, "a:gone")
	require.NoError(t, err)
	require.Equal(t, gone.Version, head.Version)
	require.True(t, head.Tombstoned)
	for id, written := range states {
		for i := range written {
			node, err := b.GetNodeVisibleAt(ctx, id, written[i].Version)
			require.NoError(t, err)
			require.EqualValues(t, i+1, node.Properties["v"], id)
		}
		head, err := b.GetNodeCurrentHead(ctx, id)
		require.NoError(t, err)
		require.Equal(t, written[1], head)
	}
}

// idsGivenUp are those that the lines of the log name, at most a hundred in each.
func idsGivenUp(t testing.TB, log string) map[string]bool {
	t.Helper()
	all := make(map[string]bool)
	for _, line := range strings.Split(log, "\n") {
		if !strings.Contains(line, "the earlier states of these are lost") {
			continue
		}
		_, list, found := strings.Cut(line, "ids=")
		require.True(t, found, line)
		ids := strings.Fields(strings.Trim(list, "\"[]"))
		require.LessOrEqual(t, len(ids), givenUpPerLine)
		for _, id := range ids {
			require.NotContains(t, all, id)
			all[id] = true
		}
	}
	return all
}

// More than the log names are counted in its last line.
func TestTheLogNamesWhatWasGivenUp(t *testing.T) {
	ctx := t.Context()
	b := startKilledTestStore(t, t.TempDir(), 10)
	const nodes, relationships = givenUpNamed + 150, 120
	var made []*Node
	for i := range nodes {
		made = append(made, &Node{ID: NodeID(fmt.Sprintf("a:n%d", i)), Properties: map[string]any{"v": int64(1)}})
	}
	require.NoError(t, b.BulkCreateNodes(ctx, made))
	var edges []*Edge
	for i := range relationships {
		edges = append(edges, &Edge{ID: EdgeID(fmt.Sprintf("a:r%d", i)), StartNode: "a:n0", EndNode: "a:n1", Type: "T"})
	}
	require.NoError(t, b.BulkCreateEdges(ctx, edges))
	// Each has a record that names a version after its head, but of another commit.
	batch := b.db.NewWriteBatch(ctx)
	defer batch.Cancel()
	for i := range nodes {
		head, err := b.GetNodeCurrentHead(ctx, made[i].ID)
		require.NoError(t, err)
		next := head.Version
		next.CommitSequence++
		record, err := encodeMVCCUndo(&mvccNodeUndo{Next: next, Meta: &Node{ID: made[i].ID}})
		require.NoError(t, err)
		number, _ := b.idDict.lookupNodeNumID(made[i].ID)
		require.NoError(t, batch.Set(mvccNodeVersionKey(number, head.Version), record))
	}
	for i := range relationships {
		head, err := b.GetEdgeCurrentHead(ctx, edges[i].ID)
		require.NoError(t, err)
		next := head.Version
		next.CommitSequence++
		record, err := encodeMVCCUndo(&mvccEdgeUndo{Next: next, Meta: &Edge{ID: edges[i].ID}})
		require.NoError(t, err)
		number, _ := b.idDict.lookupEdgeNumID(edges[i].ID)
		require.NoError(t, batch.Set(mvccEdgeVersionKey(number, head.Version), record))
	}
	require.NoError(t, batch.Flush())
	var text bytes.Buffer
	b.log = slog.New(slog.NewTextHandler(&text, nil))
	require.NoError(t, b.RebuildMVCCHeads(ctx))
	require.Len(t, idsGivenUp(t, text.String()), givenUpNamed+relationships)
	require.Equal(t, givenUpNamed/givenUpPerLine+2, strings.Count(text.String(), "the earlier states of these are lost"))
	require.Equal(t, 1, strings.Count(text.String(), "not_named"))
	require.Contains(t, text.String(), fmt.Sprintf("kind=node named=%d not_named=%d", givenUpNamed, nodes-givenUpNamed))
	text.Reset()
	require.NoError(t, b.RebuildMVCCHeads(ctx))
	require.NotContains(t, text.String(), "lost")
}

// Whoever writes back what was read may keep the time of the last change that came with it.
// So this time does not tell which version is stored, and neither do the properties: only
// that nothing was written since the record does. Asked for the time of the version that the
// record names, the store must not give the state that was written later.
func TestStartDoesNotTakeACopiedTimeForAVersion(t *testing.T) {
	ctx := t.Context()
	for _, orderly := range []bool{false, true} {
		for _, fault := range []headFault{"", headFaultMissing} {
			t.Run(fmt.Sprintf("orderly=%v/%s", orderly, map[headFault]string{"": "set back", headFaultMissing: "missing"}[fault]), func(t *testing.T) {
				s := &killedTestStore{dir: t.TempDir(), kept: 10}
				node, relationship := &killedTestEntity{kind: nodeHeads, id: "a:n"}, &killedTestEntity{kind: relationshipHeads, id: "a:r"}
				s.entities = []*killedTestEntity{node, relationship}
				b := startKilledTestStore(t, s.dir, 10)
				_, err := b.CreateNode(ctx, &Node{ID: "a:n", Properties: map[string]any{"v": int64(1)}})
				require.NoError(t, err)
				require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "a:r", StartNode: "a:n", EndNode: "a:n", Type: "T", Properties: map[string]any{"v": int64(1)}}))
				note := func(state int64) {
					for _, e := range s.entities {
						head, err := s.head(b, e)
						require.NoError(t, err)
						e.versions, e.states = append(e.versions, head.Version), append(e.states, state)
					}
				}
				note(1)
				require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: "a:n", Properties: map[string]any{"v": int64(2)}}}))
				require.NoError(t, b.UpdateEdge(ctx, EdgeUpdateRequest{After: &Edge{ID: "a:r", StartNode: "a:n", EndNode: "a:n", Type: "T", UpdatedAt: time.Now(), Properties: map[string]any{"v": int64(2)}}}))
				note(2)
				readNode, err := b.GetNode(ctx, "a:n")
				require.NoError(t, err)
				readEdge, err := b.GetEdge(ctx, "a:r")
				require.NoError(t, err)
				require.False(t, readNode.UpdatedAt.IsZero())
				require.False(t, readEdge.UpdatedAt.IsZero())
				require.NoError(t, b.Close())

				b = startKilledTestStore(t, s.dir, 0) // no history is kept
				readNode.Properties, readEdge.Properties = map[string]any{"v": int64(3)}, map[string]any{"v": int64(3)}
				require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: readNode}))
				require.NoError(t, b.UpdateEdge(ctx, EdgeUpdateRequest{After: readEdge}))
				note(3)
				if fault == "" {
					require.NoError(t, b.referenceRebuildHeads(t))
				} else {
					for _, e := range s.entities {
						putHeadFault(t, b, e, fault)
					}
				}
				if orderly {
					require.NoError(t, b.MarkCleanShutdown(ctx))
				}
				require.NoError(t, b.Close())

				b, err = openKilledTestStore(t, s.dir, 10)
				require.NoError(t, err)
				if clean, err := b.ConsumeCleanShutdownMarker(ctx); true {
					require.NoError(t, err)
					require.Equal(t, orderly, clean)
				}
				require.NoError(t, finishStart(t, b))
				requireRightHeads(t, b)
				for _, e := range s.entities {
					require.Equal(t, []string{"none", "none", "none", "3", "3"}, s.answers(b, e), e.id)
				}
			})
		}
	}
}

// A save that is larger than one commit of Badger's has its records in the first of them and
// most states in later ones. What lies in the same is put back. The others look like something
// that was changed after the save: they get no answer for the time before, and never a wrong
// one. A later change in an ordinary save proves them all.
func TestStartAfterALargeSaveThatWasSetBack(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	const nodes = 3000
	b := startKilledTestStore(t, dir, 10)
	for state := range int64(2) {
		tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		for i := range nodes {
			node := &Node{ID: NodeID(fmt.Sprintf("a:n%d", i)), Properties: map[string]any{"v": state, "text": strings.Repeat("x", 4000)}}
			if state == 0 {
				_, err = tx.CreateNode(ctx, node)
			} else {
				err = tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node})
			}
			require.NoError(t, err)
		}
		require.NoError(t, tx.Commit())
	}
	commits := make(map[uint64]bool)
	require.NoError(t, b.db.View(func(txn *badger.Txn) error {
		for i := range nodes {
			item, err := txn.Get(nodeKey(NodeID(fmt.Sprintf("a:n%d", i))))
			if err != nil {
				return err
			}
			commits[item.Version()] = true
		}
		return nil
	}))
	require.Greater(t, len(commits), 1, "the save fits into one commit")
	saved, err := b.GetNodeCurrentHead(ctx, "a:n0")
	require.NoError(t, err)
	const changed = 10 // these once more, in a save of their own
	for i := range changed {
		require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: NodeID(fmt.Sprintf("a:n%d", i)), Properties: map[string]any{"v": int64(2)}}}))
	}
	require.NoError(t, b.referenceRebuildHeads(t))
	require.NoError(t, b.Close())
	b, err = openKilledTestStore(t, dir, 10)
	require.NoError(t, err)
	var text bytes.Buffer
	b.log = slog.New(slog.NewTextHandler(&text, nil))
	require.NoError(t, finishStart(t, b))
	requireRightHeads(t, b)
	put, lost := 0, 0
	givenUp := idsGivenUp(t, text.String())
	for i := range nodes {
		id := NodeID(fmt.Sprintf("a:n%d", i))
		node, err := b.GetNodeVisibleAt(ctx, id, saved.Version)
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotVisibleAtSnapshot) {
			require.GreaterOrEqual(t, i, changed)
			require.Contains(t, givenUp, string(id))
			lost++
		} else {
			require.NoError(t, err)
			require.EqualValues(t, 1, node.Properties["v"], id)
			put++
		}
		node, err = b.GetNodeLatestVisible(ctx, id)
		require.NoError(t, err)
		require.EqualValues(t, map[bool]int{true: 2, false: 1}[i < changed], node.Properties["v"], id)
	}
	require.Len(t, givenUp, lost)
	t.Logf("of %d nodes in %d commits %d were put back, %d have lost their earlier states", nodes, len(commits), put, lost)
	require.Contains(t, text.String(), fmt.Sprintf("kind=node put_back=%d earlier_states_lost=%d left_alone=0", put, lost))
}

// Histories that are longer than what the comparison passes record by record.
func TestHeadsWithALongHistory(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	b := startKilledTestStore(t, dir, 1000)
	const nodes, versions = 7, 3*recordSteps + 2
	var entities []*killedTestEntity
	for i := range nodes {
		e := &killedTestEntity{kind: nodeHeads, id: fmt.Sprintf("a:n%d", i)}
		for v := range int64(versions + i) {
			node := &Node{ID: NodeID(e.id), Properties: map[string]any{"v": v}}
			var err error
			if v == 0 {
				_, err = b.CreateNode(ctx, node)
			} else {
				err = b.UpdateNode(ctx, NodeUpdateRequest{After: node})
			}
			require.NoError(t, err)
			head, err := b.GetNodeCurrentHead(ctx, NodeID(e.id))
			require.NoError(t, err)
			e.versions, e.states = append(e.versions, head.Version), append(e.states, v)
		}
		entities = append(entities, e)
	}
	s := &killedTestStore{dir: dir, kept: 1000, entities: entities}
	requireRightHeads(t, b)
	before := storedVersionKeys(t, b, prefixMVCCNodeHead, prefixMVCCNode)
	require.NoError(t, b.referenceRebuildHeads(t))
	putHeadFault(t, b, entities[1], headFaultMissing)
	putHeadFault(t, b, entities[3], headFaultOlder)
	putHeadFault(t, b, entities[5], headFaultOpposite)
	reading, err := b.checkStore(ctx, storeChecks{heads: true})
	require.NoError(t, err)
	require.Len(t, wrongHeads(t, b, reading.heads), nodes)
	require.NoError(t, b.RebuildMVCCHeads(ctx))
	requireSameKeys(t, before, storedVersionKeys(t, b, prefixMVCCNodeHead, prefixMVCCNode))
	for _, e := range entities {
		require.Equal(t, s.truth(e), s.answers(b, e))
	}
}

// The records of the versions can be many more than the heads. The parts that are read side
// by side are divided by the tables of both, and find the same as one reader alone.
func TestHeadsAreDividedByTheirRecords(t *testing.T) {
	ctx, dir, rng := t.Context(), t.TempDir(), rand.New(rand.NewSource(3))
	const nodes, versions = 60, 300
	b := openReadingTestStore(t, dir)
	var wrong []string
	batch := b.db.NewWriteBatch(ctx)
	defer batch.Cancel()
	for i := range nodes {
		id := NodeID(fmt.Sprintf("a:n%02d", i))
		_, err := b.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
		head, err := b.GetNodeCurrentHead(ctx, id)
		require.NoError(t, err)
		number, known := b.idDict.lookupNodeNumID(id)
		require.True(t, known)
		at := func(v int) MVCCVersion {
			return MVCCVersion{CommitTimestamp: head.Version.CommitTimestamp.Add(time.Duration(v-versions) * time.Minute), CommitSequence: 1}
		}
		for v := range versions {
			text := make([]byte, 700)
			for j := range text {
				text[j] = byte('a' + rng.Intn(26))
			}
			record, err := encodeMVCCUndo(&mvccNodeUndo{Next: at(v + 1), Meta: &Node{ID: id}, Restore: map[string]any{"text": string(text)}})
			require.NoError(t, err)
			require.NoError(t, batch.Set(mvccNodeVersionKey(number, at(v)), record))
		}
		switch i % 3 {
		case 1:
			encoded, err := encodeMVCCHead(MVCCHead{Version: at(versions - 1), FloorVersion: at(0)})
			require.NoError(t, err)
			require.NoError(t, batch.Set(mvccNodeHeadKey(number), encoded))
			wrong = append(wrong, string(id))
		case 2:
			if i%2 == 0 {
				require.NoError(t, batch.Delete(mvccNodeHeadKey(number)))
				wrong = append(wrong, string(id))
			}
		}
	}
	require.NoError(t, batch.Flush())
	require.NoError(t, b.Close())
	b = openReadingTestStore(t, dir)
	for _, readers := range []int{1, 8} {
		previous := runtime.GOMAXPROCS(readers)
		r, err := b.readStore(ctx, nil, newStoreReaderPool(readers, storeReadingBytes), storeChecks{heads: true})
		runtime.GOMAXPROCS(previous)
		require.NoError(t, err)
		if readers > 1 {
			require.Greater(t, len(r.storedKeyParts(storedKeyPart{prefix: []byte{prefixMVCCNode}, from: []byte{prefixMVCCNode}})), 1)
			require.Len(t, r.storedKeyParts(storedKeyPart{prefix: []byte{prefixMVCCNodeHead}, from: []byte{prefixMVCCNodeHead}}), 1)
		}
		require.Equal(t, wrong, wrongHeads(t, b, r.heads), "%d readers", readers)
	}
}

// Each deleted node looks for what is stored up to its own number, not to the end: after a
// large deletion that would be the square of it.
func TestNumbersAreLookedForInTheirIntervalOnly(t *testing.T) {
	const numbers = 1 << 26
	set := newNumberSet(numbers)
	set.add(numbers - 1)
	began := time.Now()
	for number := uint64(0); number < 1<<20; number++ {
		_, some := set.from(number, number+1)
		require.False(t, some)
	}
	require.Less(t, time.Since(began), 20*time.Second, "to the end each time it takes a trillion steps")
	last, some := set.from(1, anyNumber)
	require.True(t, some)
	require.EqualValues(t, numbers-1, last)
	_, some = set.from(0, numbers-1)
	require.False(t, some)
	last, some = set.from(numbers-1, numbers)
	require.True(t, some)
	require.EqualValues(t, numbers-1, last)
}

// After many deletions the numbers can be far above how many nodes there are. Nothing that
// is right is written again because of that.
func TestStartWithNumbersFarAboveTheOthers(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	b := startKilledTestStore(t, dir, 10)
	create := func(from int) {
		for i := range 6 {
			id := NodeID(fmt.Sprintf("a:n%d", from+i))
			_, err := b.CreateNode(ctx, &Node{ID: id, Labels: []string{"L", fmt.Sprint("L", i%2)}, Properties: map[string]any{"v": int64(1)}})
			require.NoError(t, err)
			require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: id, Labels: []string{"L", fmt.Sprint("L", i%2)}, Properties: map[string]any{"v": int64(2)}}}))
			require.NoError(t, b.CreateEdge(ctx, &Edge{ID: EdgeID(fmt.Sprintf("a:e%d", from+i)), StartNode: id, EndNode: "a:n0", Type: "R"}))
		}
	}
	create(0)
	b.idDict.nextNode.Store(90_000_000)
	b.idDict.nextEdge.Store(90_000_000)
	create(100)
	number, _ := b.idDict.lookupNodeNumID("a:n100")
	highest, _ := b.idDict.numberRanges()
	require.Greater(t, number, highest)
	require.NoError(t, b.foldAllLabelCountDeltas(ctx))
	require.NoError(t, b.foldAllEdgeTypeCountDeltas(ctx))
	reading, err := b.checkStore(ctx, storeChecks{labels: true, labelIndex: true, types: true, heads: true})
	require.NoError(t, err)
	require.Equal(t, reading.labels.labels, reading.labels.entries)
	require.Equal(t, b.referenceLabelCounts(t), reading.labels.counts)
	require.Equal(t, b.referenceTypeCounts(t), reading.types)
	before := storedKeys(t, b)
	putHeadFault(t, b, &killedTestEntity{kind: nodeHeads, id: "a:n101"}, headFaultMissing)
	require.NoError(t, b.Close())
	for range 2 {
		b = startKilledTestStore(t, dir, 10)
		requireSameKeys(t, before, storedKeys(t, b))
		require.NoError(t, b.Close())
	}
}

// Two starts of an older release after a kill, one after the other, with history kept all the
// time. What was not changed between them is put back. What was changed between them, and not
// since, has lost its earlier states: a question for them gets no answer instead of the
// present state. The changes save what was read, with its old time, and one of them the values
// of the first state: neither may make the present state one of the earlier versions.
func TestHeadsThatAnOlderReleaseSetBackTwice(t *testing.T) {
	ctx := t.Context()
	s := newKilledTestStore(t, 10, false)
	b := startKilledTestStore(t, s.dir, 10)
	require.NoError(t, b.referenceRebuildHeads(t))
	changedOnce, changedBack, changedTwice := NodeID("a:node-0-changed"), NodeID("a:node-2-changed"), NodeID("a:node-1-changed")
	for id, values := range map[NodeID][]int64{changedOnce: {100}, changedBack: {1}, changedTwice: {100, 101}} {
		for _, value := range values {
			node, err := b.GetNode(ctx, id)
			require.NoError(t, err)
			require.False(t, node.UpdatedAt.IsZero())
			node.Properties["v"] = value
			require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: node}))
		}
	}
	between, err := b.GetNodeCurrentHead(ctx, changedTwice)
	require.NoError(t, err)
	require.NoError(t, b.referenceRebuildHeads(t))
	require.NoError(t, b.Close())
	b, err = openKilledTestStore(t, s.dir, 10)
	require.NoError(t, err)
	var text bytes.Buffer
	b.log = slog.New(slog.NewTextHandler(&text, nil))
	require.NoError(t, finishStart(t, b))
	require.Contains(t, text.String(), "earlier_states_lost=2 left_alone=0")
	require.Equal(t, map[string]bool{string(changedOnce): true, string(changedBack): true}, idsGivenUp(t, text.String()))
	for _, e := range s.entities {
		switch id := NodeID(e.id); id {
		case changedOnce:
			require.Equal(t, []string{"none", "none", "none", "100", "100"}, s.answers(b, e))
		case changedBack:
			require.Equal(t, []string{"none", "none", "none", "1", "1"}, s.answers(b, e))
		case changedTwice:
			head, err := b.GetNodeCurrentHead(ctx, id)
			require.NoError(t, err)
			require.Equal(t, between.Version, head.Version)
			require.Equal(t, []string{"none", "none", "none", "101", "101"}, s.answers(b, e))
		default:
			require.Equal(t, s.truth(e), s.answers(b, e), e.id)
		}
	}
}

// What is stored need not be the version that the record names: here it was changed again
// while no history was kept. The head is wrong for certain, but which version it was nobody
// knows, nor since when. What is stored becomes a new version from this start on. A question
// for the time before gets no answer, no longer the present state.
func TestStartGivesWhatWasChangedLaterANewVersion(t *testing.T) {
	dir := t.TempDir()
	b := startKilledTestStore(t, dir, 10)
	e := &killedTestEntity{kind: nodeHeads, id: "a:n"}
	s := &killedTestStore{dir: dir, kept: 10, entities: []*killedTestEntity{e}}
	write := func(v int64) {
		node := &Node{ID: NodeID(e.id), Properties: map[string]any{"v": v}}
		var err error
		if v == 1 {
			_, err = b.CreateNode(t.Context(), node)
		} else {
			err = b.UpdateNode(t.Context(), NodeUpdateRequest{After: node})
		}
		require.NoError(t, err)
		head, err := s.head(b, e)
		require.NoError(t, err)
		e.versions, e.states = append(e.versions, head.Version), append(e.states, v)
	}
	write(1)
	write(2)
	require.NoError(t, b.Close())
	b = startKilledTestStore(t, dir, 0)
	write(3)
	require.NoError(t, b.Close())
	b = startKilledTestStore(t, dir, 10)
	requireRightHeads(t, b)
	require.NoError(t, b.referenceRebuildHeads(t))
	require.Equal(t, []string{"3", "3", "3", "3", "3"}, s.answers(b, e), "the older release gives the present state for every time")
	records := storedVersionKeys(t, b, nodeHeads.records())
	require.NoError(t, b.Close())
	var given MVCCHead
	for start := range 3 {
		started := time.Now()
		var err error
		b, err = openKilledTestStore(t, dir, 10)
		require.NoError(t, err)
		var text bytes.Buffer
		b.log = slog.New(slog.NewTextHandler(&text, nil))
		require.NoError(t, finishStart(t, b))
		head, err := s.head(b, e)
		require.NoError(t, err)
		if start == 0 {
			require.Contains(t, text.String(), "kind=node put_back=0 earlier_states_lost=1 left_alone=0")
			given = head
		} else {
			require.NotContains(t, text.String(), "earlier_states_lost")
			require.Equal(t, given, head)
		}
		if start == 0 {
			require.False(t, head.Version.CommitTimestamp.Before(started))
		}
		require.Greater(t, head.Version.CommitSequence, e.versions[2].CommitSequence)
		require.Equal(t, []string{"none", "none", "none", "3", "3"}, s.answers(b, e))
		requireSameKeys(t, records, storedVersionKeys(t, b, nodeHeads.records()))
		require.NoError(t, b.Close())
	}
}

func storedVersionKeys(t testing.TB, b *BadgerEngine, prefixes ...byte) map[string]string {
	t.Helper()
	of := make(map[string]string)
	for key, value := range storedKeys(t, b) {
		for _, prefix := range prefixes {
			if key[:2] == fmt.Sprintf("%02x", prefix) {
				of[key] = value
			}
		}
	}
	return of
}

// Nothing that a store does by itself leaves a head that is wrong, or as new as the newest
// record of something that is stored.
func TestOrdinaryWritesLeaveNoWrongHead(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	b := startKilledTestStore(t, dir, 10)
	right := func(after string) {
		t.Helper()
		reading, err := b.checkStore(ctx, storeChecks{heads: true})
		require.NoError(t, err)
		require.Empty(t, wrongHeads(t, b, reading.heads), after)
	}
	round := 0
	writes := func(setting string) {
		round++
		id := func(name string) NodeID { return NodeID(fmt.Sprintf("a:%s-%d", name, round)) }
		put := func(node NodeID, v int64, create bool) {
			var err error
			properties := map[string]any{"v": v, "same": "text"}
			if create {
				_, err = b.CreateNode(ctx, &Node{ID: node, Labels: []string{"L"}, Properties: properties})
			} else {
				err = b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: node, Labels: []string{"L"}, Properties: properties}})
			}
			require.NoError(t, err)
		}
		edge := func(v int64) *Edge {
			return &Edge{ID: EdgeID(id("edge")), StartNode: id("n"), EndNode: id("m"), Type: "R", Properties: map[string]any{"v": v}, UpdatedAt: time.Now()}
		}
		put(id("n"), 1, true)
		put(id("m"), 1, true)
		require.NoError(t, b.CreateEdge(ctx, edge(1)))
		for v := int64(2); v < 5; v++ {
			put(id("n"), v, false)
			require.NoError(t, b.UpdateEdge(ctx, EdgeUpdateRequest{After: edge(v)}))
		}
		if round > 1 {
			put(NodeID(fmt.Sprintf("a:n-%d", round-1)), 9, false) // written under another setting
		}
		right(setting + ": changes")

		// One transaction that changes the same node several times, and one that changes
		// nothing in it.
		tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		for v := int64(5); v < 8; v++ {
			require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: id("n"), Labels: []string{"L"}, Properties: map[string]any{"v": v}}}))
		}
		require.NoError(t, tx.Commit())
		put(id("m"), 1, false)
		right(setting + ": several changes in one commit")

		tx, err = b.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: id("n"), Properties: map[string]any{"v": int64(99)}}}))
		_, err = tx.CreateNode(ctx, &Node{ID: id("never")})
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		right(setting + ": a rollback")

		require.NoError(t, b.DeleteEdge(ctx, EdgeID(id("edge"))))
		require.NoError(t, b.CreateEdge(ctx, edge(7)))
		put(id("gone"), 1, true)
		require.NoError(t, b.DeleteNode(ctx, id("gone")))
		put(id("gone"), 2, true)
		put(id("gone"), 3, false)
		require.NoError(t, b.DeleteNode(ctx, id("gone")))
		right(setting + ": deleted and created again")

		// A save that does not fit one batch of the store.
		var many []*Node
		for i := range 3000 {
			many = append(many, &Node{ID: NodeID(fmt.Sprintf("%s-%d", id("many"), i)), Labels: []string{"L"}, Properties: map[string]any{"v": int64(i), "text": strings.Repeat("x", 2000)}})
		}
		tx, err = b.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		for _, node := range many {
			_, err := tx.CreateNode(ctx, node)
			require.NoError(t, err)
		}
		require.NoError(t, tx.Commit())
		tx, err = b.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		for _, node := range many {
			require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: node.ID, Labels: []string{"L"}, Properties: map[string]any{"v": int64(-1)}}}))
		}
		require.NoError(t, tx.Commit())
		right(setting + ": a large save")

		_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{MaxVersionsPerKey: 2})
		require.NoError(t, err)
		right(setting + ": the clean-up of old versions")
		put(id("n"), 20, false)
		right(setting + ": a change after it")
	}
	for _, kept := range []int{10, 0, 3} {
		if round > 0 {
			require.NoError(t, b.Close())
			b = startKilledTestStore(t, dir, kept)
		}
		writes(fmt.Sprintf("%d versions kept", kept))
	}
	backup := filepath.Join(t.TempDir(), "backup")
	require.NoError(t, b.Backup(backup))
	restored := startKilledTestStore(t, t.TempDir(), 3)
	require.NoError(t, restored.Restore(backup))
	require.NoError(t, b.Close())
	b = restored
	right("a restore")
	writes("after a restore")
}

type headFault string

const (
	headFaultMissing    headFault = "missing"
	headFaultUnreadable headFault = "unreadable"
	headFaultOpposite   headFault = "says the opposite"
	headFaultOlder      headFault = "older"
	headFaultBodyLost   headFault = "body lost"
)

func putHeadFault(t testing.TB, b *BadgerEngine, e *killedTestEntity, fault headFault) {
	t.Helper()
	require.NoError(t, b.db.Update(func(txn *badger.Txn) error {
		number, known := e.kind.numberOf(b.idDict, e.id)
		require.True(t, known, e.id)
		key := binary.BigEndian.AppendUint64([]byte{e.kind.heads()}, number)
		set := func(change func(head *MVCCHead)) error {
			item, err := txn.Get(key)
			if err != nil {
				return err
			}
			var head MVCCHead
			if err := item.Value(func(value []byte) error { head, err = decodeMVCCHead(value); return err }); err != nil {
				return err
			}
			change(&head)
			encoded, err := encodeMVCCHead(head)
			if err != nil {
				return err
			}
			return txn.Set(key, encoded)
		}
		switch fault {
		case headFaultMissing:
			return txn.Delete(key)
		case headFaultUnreadable:
			return txn.Set(key, []byte{mvccHeadCompactVersion, 0, 7})
		case headFaultOpposite:
			return set(func(head *MVCCHead) { head.Tombstoned = !head.Tombstoned })
		case headFaultOlder:
			return set(func(head *MVCCHead) {
				*head = MVCCHead{Version: MVCCVersion{CommitTimestamp: e.versions[0].CommitTimestamp.Add(-time.Hour), CommitSequence: 1}}
			})
		}
		return txn.Delete(e.kind.body(e.id))
	}))
}

// Damaged heads, many at once, of everything there can be: what is stored is found at the
// present and at every kept version as it was written, except at the last one if this was lost
// with its head. The rebuild of the releases before is run on a copy; where it answers
// differently with kept versions, its answer is the wrong one.
func TestStartAfterAKillRepairsWrongHeads(t *testing.T) {
	for _, kept := range []int{0, 10} {
		t.Run(fmt.Sprintf("kept=%d", kept), func(t *testing.T) {
			whole := newKilledTestStore(t, kept, false)
			wrongBefore := make(map[string]int)
			for seed := range int64(4) {
				rng := rand.New(rand.NewSource(seed))
				s := whole.copy(t)
				b, err := openKilledTestStore(t, s.dir, kept)
				require.NoError(t, err)
				faults := make(map[string]headFault)
				for _, e := range s.entities {
					all := []headFault{"", headFaultMissing, headFaultUnreadable, headFaultOpposite, headFaultOlder}
					if fault := all[rng.Intn(len(all))]; fault != "" {
						putHeadFault(t, b, e, fault)
						faults[e.id] = fault
					}
				}
				// After an orderly stop the same is found and repaired.
				orderly := seed%2 == 1
				if orderly {
					require.NoError(t, b.MarkCleanShutdown(t.Context()))
				}
				require.NoError(t, b.Close())
				rebuilt := s.copy(t)

				if b, err = openKilledTestStore(t, s.dir, kept); orderly {
					require.NoError(t, err)
					clean, err := b.ConsumeCleanShutdownMarker(t.Context())
					require.NoError(t, err)
					require.True(t, clean)
				} else {
					require.NoError(t, err)
					require.NoError(t, finishStart(t, b))
				}
				requireRightHeads(t, b)
				for _, e := range s.entities {
					last := e.versions[len(e.versions)-1]
					head, err := s.head(b, e)
					require.NoError(t, err)
					require.Equal(t, s.truthAfterRepair(t, b, e), s.answers(b, e), "%s, head %s", e.id, faults[e.id])
					require.Equal(t, e.now() < 0, head.Tombstoned)
					if faults[e.id] == "" {
						require.Equal(t, last, head.Version, e.id)
					} else if head.Version != last {
						require.NotContains(t, []int64{-1}, e.now(), "a deletion is recorded")
						if faults[e.id] != headFaultOlder {
							require.Greater(t, head.Version.CommitSequence, last.CommitSequence, "%s, head %s", e.id, faults[e.id])
						}
					}
				}
				// The next write is newer than everything.
				for _, namespace := range []string{"a", "b"} {
					id := NodeID(namespace + ":afterwards")
					_, err := b.CreateNode(t.Context(), &Node{ID: id})
					require.NoError(t, err)
					next, err := b.GetNodeCurrentHead(t.Context(), id)
					require.NoError(t, err)
					for _, e := range s.entities {
						if namespaceForNodeID(NodeID(e.id)) == namespace {
							head, err := s.head(b, e)
							require.NoError(t, err)
							require.Greater(t, next.Version.CommitSequence, head.Version.CommitSequence)
							require.Positive(t, next.Version.Compare(head.Version))
						}
					}
				}
				// A second start has nothing to do.
				repaired := storedKeys(t, b)
				require.NoError(t, b.Close())
				b = startKilledTestStore(t, s.dir, kept)
				requireSameKeys(t, foldedCounts(t, b, repaired), storedKeys(t, b))
				require.NoError(t, b.Close())

				b, err = openKilledTestStore(t, rebuilt.dir, kept)
				require.NoError(t, err)
				require.NoError(t, b.referenceRebuildHeads(t))
				for _, e := range s.entities {
					truth, before := s.truth(e), s.answers(b, e)
					for i := range truth {
						if before[i] != truth[i] {
							what := "a kept version"
							if i >= len(truth)-2 {
								what = "the present"
							}
							wrongBefore[fmt.Sprintf("%s of a %s %s, head %q", what, e.kind, e.shape, faults[e.id])]++
						}
					}
				}
				require.NoError(t, b.Close())
			}
			var list []string
			for what, times := range wrongBefore {
				list = append(list, fmt.Sprintf("%4d x %s", times, what))
			}
			slices.Sort(list)
			for _, line := range list {
				t.Log("wrong after the rebuild of the releases before: ", line)
			}
			if kept == 0 {
				require.Empty(t, list, "without kept versions it answered rightly")
			} else {
				require.NotEmpty(t, list)
			}
		})
	}
}

// foldedCounts takes the counts from b: a start folds the changes of the last commits
// into them.
func foldedCounts(t testing.TB, b *BadgerEngine, keys map[string]string) map[string]string {
	t.Helper()
	now := storedKeys(t, b)
	of := func(key string) bool {
		for _, kind := range []byte{prefixMVCCMetaLabelCount, prefixMVCCMetaEdgeTypeCount, countDeltaKindLabel, countDeltaKindEdgeType} {
			if len(key) >= 4 && key[:4] == fmt.Sprintf("%02x%02x", prefixMVCCMeta, kind) {
				return true
			}
		}
		return false
	}
	folded := make(map[string]string)
	for key, value := range keys {
		if !of(key) {
			folded[key] = value
		}
	}
	for key, value := range now {
		if of(key) {
			folded[key] = value
		}
	}
	return folded
}

// A node or relationship that is gone although its head says it is there: the head becomes
// "deleted" in the same version, the kept versions behind a whole record stay, and the
// clean-up can take it away.
func TestStartAfterAKillMarksWhatIsNotStoredAsDeleted(t *testing.T) {
	for _, kept := range []int{0, 10} {
		t.Run(fmt.Sprintf("kept=%d", kept), func(t *testing.T) {
			s := newKilledTestStore(t, kept, false)
			b, err := openKilledTestStore(t, s.dir, kept)
			require.NoError(t, err)
			var lost []*killedTestEntity
			for _, e := range s.entities {
				if e.now() >= 0 {
					putHeadFault(t, b, e, headFaultBodyLost)
					lost = append(lost, e)
				}
			}
			require.NoError(t, b.Close())
			b = startKilledTestStore(t, s.dir, kept)
			requireRightHeads(t, b)
			for _, e := range lost {
				head, err := s.head(b, e)
				require.NoError(t, err)
				require.True(t, head.Tombstoned, e.id)
				require.Equal(t, e.versions[len(e.versions)-1], head.Version, e.id)
				answers := s.answers(b, e)
				require.Equal(t, []string{"none", "none"}, answers[len(answers)-2:], e.id)
				if kept > 0 && e.shape == "created again" {
					require.Equal(t, "1", answers[0], "before its first deletion")
				}
			}
			_, err = b.PruneMVCCVersions(t.Context(), MVCCPruneOptions{MaxVersionsPerKey: 1})
			require.NoError(t, err)
		})
	}
}

// The start after a kill is killed itself in the middle of the repair. The one after that
// repairs the rest and leaves the first part as it is.
func TestStartAfterAKillIsKilledInTheRepair(t *testing.T) {
	const nodes = 3*headRepairBatch + 40
	dir := t.TempDir()
	b := startKilledTestStore(t, dir, 0)
	var made []*Node
	for i := range nodes {
		made = append(made, &Node{ID: NodeID(fmt.Sprintf("a:%05d", i)), Labels: []string{"L"}, Properties: map[string]any{"v": int64(i)}})
	}
	require.NoError(t, b.BulkCreateNodes(t.Context(), made))
	require.NoError(t, b.clearBadgerPrefix(t.Context(), prefixMVCCNodeHead))
	require.NoError(t, b.Close())

	b, err := openKilledTestStore(t, dir, 0)
	require.NoError(t, err)
	clean, err := b.ConsumeCleanShutdownMarker(t.Context())
	require.NoError(t, err)
	require.False(t, clean)
	ctx, kill := context.WithCancel(t.Context())
	defer kill()
	batches := 0
	restore := setMaintenancePauseHook(func(point string) {
		if point == pauseHeadRepair {
			if batches++; batches == 2 {
				kill()
			}
		}
	})
	err = b.RebuildMVCCHeads(ctx)
	restore()
	require.ErrorIs(t, err, context.Canceled)
	heads := func() map[NodeID]MVCCHead {
		all := make(map[NodeID]MVCCHead)
		for _, node := range made {
			head, err := b.GetNodeCurrentHead(t.Context(), node.ID)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			require.NoError(t, err)
			all[node.ID] = head
		}
		return all
	}
	first := heads()
	require.Len(t, first, headRepairBatch)
	require.NoError(t, b.Close())

	b = startKilledTestStore(t, dir, 0)
	requireRightHeads(t, b)
	all := heads()
	require.Len(t, all, nodes)
	given := make(map[uint64]bool)
	for id, head := range all {
		require.False(t, given[head.Version.CommitSequence], "every number is given once")
		given[head.Version.CommitSequence] = true
		if before, had := first[id]; had {
			require.Equal(t, before, head)
		}
	}
}

// A record that cannot be read keeps only its own head from being repaired. The start
// says so, and the next one looks again.
func TestStartAfterAKillReportsAnUnreadableVersionRecord(t *testing.T) {
	s := newKilledTestStore(t, 10, false)
	b, err := openKilledTestStore(t, s.dir, 10)
	require.NoError(t, err)
	var damaged *killedTestEntity
	for _, e := range s.entities {
		if e.shape != "deleted" {
			continue
		}
		if damaged == nil {
			damaged = e
			number, _ := e.kind.numberOf(b.idDict, e.id)
			record := append(binary.BigEndian.AppendUint64([]byte{e.kind.records()}, number), encodeMVCCSortVersion(e.versions[2])...)
			writeRawValue(t, b, record, []byte("no record"))
		}
		putHeadFault(t, b, e, headFaultMissing)
	}
	require.NoError(t, b.Close())
	for range 2 {
		b, err = openKilledTestStore(t, s.dir, 10)
		require.NoError(t, err)
		err = finishStart(t, b)
		require.ErrorContains(t, err, damaged.id)
		for _, e := range s.entities {
			head, err := s.head(b, e)
			if e == damaged {
				require.ErrorIs(t, err, ErrNotFound)
				continue
			}
			require.NoError(t, err)
			require.Equal(t, e.versions[len(e.versions)-1], head.Version, e.id)
		}
		require.NoError(t, b.Close())
	}
}

// The journal is applied between the reading and the repair. What it writes is right, and
// the repair decides from what is stored then.
func TestStartAfterAKillAppliesTheJournalToWrongHeads(t *testing.T) {
	for _, fault := range []headFault{headFaultMissing, headFaultUnreadable, headFaultOpposite} {
		t.Run(string(fault), func(t *testing.T) {
			dir := t.TempDir()
			options := writeBehindTestOptions{dataDir: dir, wal: true}
			engine := newWriteBehindTestEngine(t, time.Hour, options)
			change := func(id NodeID, v int64) {
				tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				require.NoError(t, tx.SetImplicit(true))
				require.NoError(t, tx.SetNamespace("test"))
				node := &Node{ID: id, Labels: []string{"L"}, Properties: map[string]any{"v": v}}
				if v == 1 {
					_, err = tx.CreateNode(t.Context(), node)
				} else {
					err = tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node})
				}
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
			}
			change("test:journal", 1)
			change("test:other", 1)
			require.NoError(t, engine.FlushWriteBehind(t.Context()))
			change("test:journal", 2)
			for _, id := range []string{"test:journal", "test:other"} {
				putHeadFault(t, engine, &killedTestEntity{kind: nodeHeads, id: id}, fault)
			}
			crashClose(t, engine, engine.bufferedCommitWAL)

			engine = newWriteBehindTestEngine(t, time.Hour, options)
			_, err := RecoverBufferedCommits(engine, engine.bufferedCommitWAL)
			require.NoError(t, err)
			require.NoError(t, finishStart(t, engine))
			requireRightHeads(t, engine)
			for id, v := range map[NodeID]int64{"test:journal": 2, "test:other": 1} {
				for _, read := range []func(context.Context, NodeID) (*Node, error){engine.GetNode, engine.GetNodeLatestVisible} {
					node, err := read(t.Context(), id)
					require.NoError(t, err)
					require.Equal(t, v, node.Properties["v"])
				}
			}
			count, err := engine.NodeCountByLabelInNamespace(t.Context(), "test", "L")
			require.NoError(t, err)
			require.EqualValues(t, 2, count)
		})
	}
}

// After a kill the stored counts and the label index are compared with what is stored,
// and written again when they are wrong.
func TestStartAfterAKillCorrectsCountsAndLabelIndex(t *testing.T) {
	s := newKilledTestStore(t, 0, false)
	b, err := openKilledTestStore(t, s.dir, 0)
	require.NoError(t, err)
	before := storedKeys(t, b)
	var changed *killedTestEntity
	for _, e := range s.entities {
		if e.kind == nodeHeads && e.shape == "changed" {
			changed = e
			break
		}
	}
	number, known := b.idDict.lookupNodeNumID(NodeID(changed.id))
	require.True(t, known)
	for name, damage := range map[string]func(txn *badger.Txn) error{
		"a label is missing in the index": func(txn *badger.Txn) error { return txn.Delete(labelIndexKey("Fact", number)) },
		"a label count is wrong":          func(txn *badger.Txn) error { return txn.Set(labelCountKey("a", "Fact"), encodeDerivedCount(3)) },
		"a label count is missing":        func(txn *badger.Txn) error { return txn.Delete(labelCountKey("b", "Fact")) },
		"a label count is left":           func(txn *badger.Txn) error { return txn.Set(labelCountKey("b", "Gone"), encodeDerivedCount(3)) },
		"a type count is wrong": func(txn *badger.Txn) error {
			return txn.Set(edgeTypeCountKey("a", "KNOWS"), encodeDerivedCount(3))
		},
		"a type count by label is wrong": func(txn *badger.Txn) error {
			return txn.Set(edgeTypeLabelCountKey(prefixMVCCMetaEdgeTypeEndLabelCount, "a", "E1", "KNOWS"), encodeDerivedCount(3))
		},
	} {
		require.NoError(t, b.db.Update(damage), name)
		require.NotEqual(t, before, storedKeys(t, b), name)
		require.NoError(t, b.Close())
		b = startKilledTestStore(t, s.dir, 0)
		requireSameKeys(t, before, storedKeys(t, b))
	}
}

// After an orderly stop, too, a head that cannot be read is repaired. Before, it refused
// the store.
func TestUnreadableHeadAfterAnOrderlyStop(t *testing.T) {
	s := newKilledTestStore(t, 10, false)
	b := startKilledTestStore(t, s.dir, 10)
	for _, e := range s.entities[:12] {
		putHeadFault(t, b, e, headFaultUnreadable)
	}
	require.NoError(t, b.MarkCleanShutdown(t.Context()))
	require.NoError(t, b.Close())
	b, err := openKilledTestStore(t, s.dir, 10)
	require.NoError(t, err)
	clean, err := b.ConsumeCleanShutdownMarker(t.Context())
	require.NoError(t, err)
	require.True(t, clean)
	requireRightHeads(t, b)
	for _, e := range s.entities {
		require.Equal(t, s.truthAfterRepair(t, b, e), s.answers(b, e), e.id)
	}
}

// A restore brings heads and version records back byte for byte. Heads that an older
// release had set back before the backup, or that cannot be read, are repaired as at a
// start.
func TestRestoreKeepsEveryVersion(t *testing.T) {
	versionKeys := func(b *BadgerEngine) map[string]string {
		return storedVersionKeys(t, b, prefixMVCCNodeHead, prefixMVCCNode, prefixMVCCEdgeHead, prefixMVCCEdge)
	}
	s := newKilledTestStore(t, 10, false)
	b := startKilledTestStore(t, s.dir, 10)
	sound := versionKeys(b)
	for _, tc := range []struct {
		name   string
		damage func()
	}{
		{"sound", func() {}}, // the first: the rebuild gives what has no history another version
		{"set back", func() { require.NoError(t, b.referenceRebuildHeads(t)) }},
		{"unreadable", func() {
			for _, e := range s.entities {
				if e.shape == "changed" || e.shape == "deleted" {
					putHeadFault(t, b, e, headFaultUnreadable)
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.damage()
			backup := filepath.Join(t.TempDir(), "backup")
			require.NoError(t, b.Backup(backup))
			restored := startKilledTestStore(t, t.TempDir(), 10)
			require.NoError(t, restored.Restore(backup))
			require.NoError(t, restored.RebuildTemporalIndexes(t.Context()))
			require.NoError(t, restored.RebuildMVCCHeads(t.Context()))
			for _, e := range s.entities {
				require.Equal(t, s.truth(e), s.answers(restored, e), e.id)
			}
			if tc.name == "sound" {
				requireSameKeys(t, sound, versionKeys(restored))
			}
			requireRightHeads(t, restored)
			require.NoError(t, b.RebuildMVCCHeads(t.Context()))
		})
	}
}

// What is stored without a number in the dictionary is found one by one, and what has a
// record with its name in the key as well.
func TestHeadsOfWhatHasNoNumberAreRepaired(t *testing.T) {
	b := createMVCCBadgerEngine(t)
	for _, id := range []NodeID{"a:0", "a:1", "a:2"} {
		_, err := b.CreateNode(t.Context(), &Node{ID: id})
		require.NoError(t, err)
	}
	b.idDict.forgetNodeCache("a:1")
	reading, err := b.checkStore(t.Context(), storeChecks{heads: true})
	require.NoError(t, err)
	require.True(t, reading.heads.of[nodeHeads].unnumbered.Load())
	require.NoError(t, b.RebuildMVCCHeads(t.Context()))
	for _, id := range []NodeID{"a:0", "a:1", "a:2"} {
		head, err := b.GetNodeCurrentHead(t.Context(), id)
		require.NoError(t, err)
		require.False(t, head.Tombstoned)
	}
	requireRightHeads(t, b)
}

// Whatever is wrong with a head and however it was found out, its node or relationship is
// repaired once: it gets one new version, and the log counts it once. That holds for numbers
// far above all others, and for something stored without a number.
func TestEachWrongHeadIsRepairedOnce(t *testing.T) {
	ctx := t.Context()
	faults := []headFault{headFaultMissing, headFaultUnreadable, headFaultOpposite, "set back"}
	for _, far := range []bool{false, true} {
		t.Run(fmt.Sprintf("far=%v", far), func(t *testing.T) {
			b := startKilledTestStore(t, t.TempDir(), 10)
			_, err := b.CreateNode(ctx, &Node{ID: "a:end"})
			require.NoError(t, err)
			if far {
				b.idDict.nextNode.Store(2 << 20)
				b.idDict.nextEdge.Store(2 << 20)
			}
			var entities []*killedTestEntity
			add := func(kind headKind, fault headFault) {
				entities = append(entities, &killedTestEntity{kind: kind, shape: string(fault), id: fmt.Sprintf("a:%s-%s", kind, strings.ReplaceAll(string(fault), " ", "-"))})
			}
			for _, fault := range faults {
				add(nodeHeads, fault)
				add(relationshipHeads, fault)
			}
			add(nodeHeads, "no number")
			write := func(state int64) {
				for _, e := range entities {
					properties := map[string]any{"v": state}
					edge := &Edge{ID: EdgeID(e.id), StartNode: "a:end", EndNode: "a:end", Type: "T", Properties: properties, UpdatedAt: time.Now()}
					var err error
					switch {
					case e.kind == nodeHeads && state == 1:
						_, err = b.CreateNode(ctx, &Node{ID: NodeID(e.id), Properties: properties})
					case e.kind == nodeHeads:
						err = b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: NodeID(e.id), Properties: properties}})
					case state == 1:
						err = b.CreateEdge(ctx, edge)
					default:
						err = b.UpdateEdge(ctx, EdgeUpdateRequest{After: edge})
					}
					require.NoError(t, err)
				}
			}
			write(1)
			write(2)
			require.NoError(t, b.referenceRebuildHeads(t))
			write(3) // the record of the state before is there already: nobody can tell this version
			require.NoError(t, b.referenceRebuildHeads(t))
			for _, e := range entities {
				switch fault := headFault(e.shape); fault {
				case headFaultMissing, headFaultUnreadable, headFaultOpposite:
					putHeadFault(t, b, e, fault)
				case "no number":
					b.idDict.forgetNodeCache(NodeID(e.id))
				}
			}
			numberOf := func(id NodeID) uint64 {
				_, err := b.CreateNode(ctx, &Node{ID: id})
				require.NoError(t, err)
				head, err := b.GetNodeCurrentHead(ctx, id)
				require.NoError(t, err)
				return head.Version.CommitSequence
			}
			before := numberOf("a:before")
			var text bytes.Buffer
			b.log = slog.New(slog.NewTextHandler(&text, nil))
			require.NoError(t, b.RebuildMVCCHeads(ctx))
			require.Contains(t, text.String(), "kind=node put_back=0 earlier_states_lost=1 left_alone=0")
			require.Contains(t, text.String(), "kind=relationship put_back=0 earlier_states_lost=1 left_alone=0")
			require.Contains(t, text.String(), "kind=node version_recovered=0 new_version=4 ")
			require.Contains(t, text.String(), "kind=relationship version_recovered=0 new_version=3 ")
			require.Equal(t, map[string]bool{"a:node-set-back": true, "a:relationship-set-back": true}, idsGivenUp(t, text.String()))
			require.EqualValues(t, len(entities), numberOf("a:after")-before-1, "one new version for each")
			requireRightHeads(t, b)
			text.Reset()
			require.NoError(t, b.RebuildMVCCHeads(ctx))
			require.Empty(t, text.String())
		})
	}
}

// A number leads to a node, but the node has another number by now, or none. No folder can
// hold this: the opening makes both directions of the dictionary from the same keys. So it is
// put into the memory by hand. The repair must not depend on it: the node is taken by its own
// number, or as something stored without one, and not a second time by the old number.
func TestAnOldNumberDoesNotBringItsNodeTwice(t *testing.T) {
	ctx, id := t.Context(), NodeID("a:n")
	for _, tc := range []struct {
		name  string
		upset func(t *testing.T, b *BadgerEngine)
	}{
		{"it has another one", func(t *testing.T, b *BadgerEngine) {
			head, err := b.GetNodeCurrentHead(ctx, id)
			require.NoError(t, err)
			encoded, err := encodeMVCCHead(head)
			require.NoError(t, err)
			old := b.idDict.nextNode.Add(1)
			b.idDict.nodes[nodeReverseShard(old)].reverse[old] = id
			require.NoError(t, b.db.Update(func(txn *badger.Txn) error { return txn.Set(mvccNodeHeadKey(old), encoded) }))
			putHeadFault(t, b, &killedTestEntity{kind: nodeHeads, id: string(id)}, headFaultMissing)
		}},
		{"it has none", func(t *testing.T, b *BadgerEngine) {
			delete(b.idDict.nodes[nodeForwardShard(id)].forward, id)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := startKilledTestStore(t, t.TempDir(), 0)
			_, err := b.CreateNode(ctx, &Node{ID: id})
			require.NoError(t, err)
			tc.upset(t, b)
			var text bytes.Buffer
			b.log = slog.New(slog.NewTextHandler(&text, nil))
			require.NoError(t, b.RebuildMVCCHeads(ctx))
			require.Equal(t, 1, strings.Count(text.String(), "new_version"))
			require.Contains(t, text.String(), "new_version=1 ")
			head, err := b.GetNodeCurrentHead(ctx, id)
			require.NoError(t, err)
			require.False(t, head.Tombstoned)
			text.Reset()
			require.NoError(t, b.RebuildMVCCHeads(ctx))
			require.Empty(t, text.String())
		})
	}
}

// A set has a place for every number, and each number once.
func TestNumberSetHasEveryNumberOnce(t *testing.T) {
	set := newNumberSet(200)
	numbers := []uint64{0, 63, 64, 199, 255, 256, 5000, 1 << 40, anyNumber - 1}
	for _, i := range []int{4, 8, 0, 6, 2, 7, 1, 5, 3} {
		require.False(t, set.has(numbers[i]))
		require.True(t, set.add(numbers[i]))
		require.False(t, set.add(numbers[i]))
		require.True(t, set.has(numbers[i]))
	}
	var found []uint64
	for number, some := set.from(0, anyNumber); some; number, some = set.from(number+1, anyNumber) {
		found = append(found, number)
	}
	require.Equal(t, numbers, found)
	for i := 1; i < len(numbers); i++ {
		_, some := set.from(numbers[i-1]+1, numbers[i])
		require.False(t, some, numbers[i])
	}
}

// storedVersions.repair, row by row.
func TestWhatAWrongHeadBecomes(t *testing.T) {
	at := func(n int) MVCCVersion {
		return MVCCVersion{CommitTimestamp: time.Unix(int64(n), 0).UTC(), CommitSequence: uint64(n)}
	}
	live := func(n int) MVCCHead { return MVCCHead{Version: at(n), FloorVersion: at(1)} }
	deleted := func(n int) MVCCHead { return MVCCHead{Version: at(n), FloorVersion: at(1), Tombstoned: true} }
	unknown := MVCCHead{FloorVersion: at(1)} // the number and the time are those of the repair
	fromRecord := recordedVersion{}
	deletion := recordedVersion{deleted: true}
	replacedBy := func(n int) recordedVersion { return recordedVersion{next: at(n), nextIsStored: true} }
	writtenAfter := func(n int) recordedVersion { return recordedVersion{next: at(n)} }
	for _, tc := range []struct {
		name    string
		stored  bool
		state   headState
		head    MVCCHead
		last    int // the newest record, 0 without any
		newest  recordedVersion
		repair  headRepair
		becomes MVCCHead
	}{
		{name: "stored, nothing recorded", stored: true, state: headRead, head: live(5), repair: headIsRight},
		{name: "stored, newer than the records", stored: true, state: headRead, head: live(5), last: 4, repair: headIsRight},
		{name: "stored, set back by an older release", stored: true, state: headRead, head: live(4), last: 4, newest: replacedBy(6), repair: headIsPutBack, becomes: live(6)},
		{name: "stored, set back, written after the version that the record names", stored: true, state: headRead, head: live(4), last: 4, newest: writtenAfter(6), repair: headOfLaterChange, becomes: unknown},
		{name: "stored, set back, the record names an older version", stored: true, state: headRead, head: live(4), last: 4, newest: replacedBy(3), repair: headOfLaterChange, becomes: unknown},
		{name: "stored, a record of it: before v1.1.0", stored: true, state: headRead, head: live(4), last: 4, newest: recordedVersion{asStored: true}, repair: headIsRight},
		{name: "stored, as new as a whole copy of another state", stored: true, state: headRead, head: live(4), last: 4, newest: fromRecord, repair: headIsLeft},
		{name: "stored, missing, nothing recorded", stored: true, repair: headOfNewVersion, becomes: unknown},
		{name: "stored, unreadable, nothing recorded", stored: true, state: headUnreadable, repair: headOfNewVersion, becomes: unknown},
		{name: "stored, says deleted, nothing recorded", stored: true, state: headRead, head: deleted(5), repair: headOfNewVersion, becomes: unknown},
		{name: "stored, missing, the record names the version", stored: true, last: 4, newest: replacedBy(6), repair: headIsKnown, becomes: live(6)},
		{name: "stored, unreadable, the record names the version", stored: true, state: headUnreadable, last: 4, newest: replacedBy(6), repair: headIsKnown, becomes: live(6)},
		{name: "stored, says deleted, the record names the version", stored: true, state: headRead, head: deleted(6), last: 4, newest: replacedBy(6), repair: headIsKnown, becomes: live(6)},
		{name: "stored, older, the record names the version", stored: true, state: headRead, head: live(2), last: 4, newest: replacedBy(6), repair: headIsKnown, becomes: live(6)},
		{name: "stored, missing, written after the version that the record names", stored: true, last: 4, newest: writtenAfter(6), repair: headOfNewVersion, becomes: unknown},
		{name: "stored, older, written after the version that the record names", stored: true, state: headRead, head: live(2), last: 4, newest: writtenAfter(6), repair: headOfNewVersion, becomes: unknown},
		{name: "stored, says deleted in a newer version than the record names", stored: true, state: headRead, head: deleted(9), last: 4, newest: replacedBy(6), repair: headOfNewVersion, becomes: unknown},
		{name: "stored, missing, a whole copy", stored: true, last: 4, newest: fromRecord, repair: headOfNewVersion, becomes: unknown},
		{name: "stored, missing after a deletion", stored: true, last: 4, newest: deletion, repair: headOfNewVersion, becomes: unknown},
		{name: "stored, says deleted, as recorded", stored: true, state: headRead, head: deleted(6), last: 6, newest: deletion, repair: headOfNewVersion, becomes: unknown},
		{name: "not stored, deleted, the clean-up has taken the records", state: headRead, head: deleted(5), repair: headIsRight},
		{name: "not stored, deleted", state: headRead, head: deleted(5), last: 5, newest: deletion, repair: headIsRight},
		{name: "not stored, deleted, newer than the records", state: headRead, head: deleted(5), last: 4, newest: fromRecord, repair: headIsRight},
		{name: "not stored, only a version record", state: headRead, head: live(5), last: 5, newest: fromRecord, repair: headIsRight},
		{name: "not stored, says it is there, recorded as deleted", state: headRead, head: live(5), last: 5, newest: deletion, repair: headIsKnown, becomes: deleted(5)},
		{name: "not stored, older than its deletion", state: headRead, head: live(3), last: 5, newest: deletion, repair: headIsKnown, becomes: deleted(5)},
		{name: "not stored, missing, deleted", last: 5, newest: deletion, repair: headIsKnown, becomes: deleted(5)},
		{name: "not stored, unreadable, only a version record", state: headUnreadable, last: 5, newest: fromRecord, repair: headIsKnown, becomes: live(5)},
		{name: "not stored, says it is there, nothing recorded", state: headRead, head: live(5), repair: headOfDeletion, becomes: deleted(5)},
		{name: "not stored, says it is there, newer than the records", state: headRead, head: live(5), last: 3, newest: replacedBy(5), repair: headOfDeletion, becomes: deleted(5)},
		{name: "not stored, unreadable, nothing recorded", state: headUnreadable, repair: headIsRemoved},
		{name: "nothing at all", repair: headIsRight},
	} {
		t.Run(tc.name, func(t *testing.T) {
			versions := storedVersions{stored: tc.stored, head: tc.head, headState: tc.state}
			if tc.last > 0 {
				versions.recorded, versions.first, versions.last = true, at(1), at(tc.last)
			}
			repair, head, err := versions.repair(func([]byte) (recordedVersion, error) { return tc.newest, nil })
			require.NoError(t, err)
			require.Equal(t, tc.repair, repair)
			if tc.repair == headIsRight || tc.repair == headIsLeft || tc.repair == headIsRemoved {
				return
			}
			if tc.last == 0 {
				tc.becomes.FloorVersion = head.FloorVersion
			}
			require.Equal(t, tc.becomes, head)
			if tc.state == headRead && !head.Version.IsZero() {
				require.GreaterOrEqual(t, head.Version.Compare(tc.head.Version), 0, "a version does not go backwards")
			}
		})
	}
}

// After a kill the temporal indexes are built from the nodes that a temporal rule applies
// to. No other node is looked at, and none at all where there is no rule.
func TestStartAfterAKillBuildsTemporalIndexesOnlyForRuledNodes(t *testing.T) {
	const nodes = temporalRebuildBatch + 30
	dir := t.TempDir()
	b := startKilledTestStore(t, dir, 0)
	schema := b.GetSchemaForNamespace("a")
	rule := Constraint{Name: "facts", Type: ConstraintTemporal, Label: "Fact", Properties: []string{"key", "valid_from", "valid_to"}}
	require.NoError(t, schema.AddConstraint(rule))
	require.NoError(t, MarkNewTemporalConstraintsForEngine(b, schema, []Constraint{rule}))
	for _, namespace := range []string{"a", "b"} {
		var made []*Node
		for i := range nodes {
			from := time.Unix(int64(i), 0).UTC()
			made = append(made,
				&Node{ID: NodeID(fmt.Sprintf("%s:fact%d", namespace, i)), Labels: []string{"Fact"}, Properties: map[string]any{"key": int64(i % 7), "valid_from": from, "valid_to": from.Add(time.Second), "own": []float32{1, 2}}},
				&Node{ID: NodeID(fmt.Sprintf("%s:other%d", namespace, i)), Labels: []string{"Other"}, Properties: map[string]any{"key": int64(i)}})
		}
		require.NoError(t, b.BulkCreateNodes(t.Context(), made))
	}
	temporalKeys := func() map[string]string {
		of := make(map[string]string)
		for key, value := range storedKeys(t, b) {
			if key[:2] == fmt.Sprintf("%02x", prefixTemporalIndex) || key[:2] == fmt.Sprintf("%02x", prefixTemporalHead) {
				of[key] = value
			}
		}
		return of
	}
	want := temporalKeys()
	require.GreaterOrEqual(t, len(want), nodes)
	restart := func() (looked int) {
		restore := setMaintenancePauseHook(func(point string) {
			if point == pauseTemporalRebuildNode {
				looked++
			}
		})
		defer restore()
		require.NoError(t, b.Close())
		b = startKilledTestStore(t, dir, 0)
		return looked
	}
	for name, damage := range map[string]func(){
		"nothing":      func() {},
		"all gone":     func() { require.NoError(t, b.clearBadgerPrefix(t.Context(), prefixTemporalIndex)) },
		"one too many": func() { writeRawValue(t, b, []byte{prefixTemporalIndex, 1, 2, 3}, []byte{}) },
	} {
		damage()
		require.Equal(t, nodes, restart(), name)
		requireSameKeys(t, want, temporalKeys())
		require.True(t, b.temporalIndexAuthoritative(b.GetSchemaForNamespace("a"), rule))
	}
	require.NoError(t, b.GetSchemaForNamespace("a").DropConstraint(rule.Name))
	require.Zero(t, restart(), "no rule, no node is looked at")
	require.Empty(t, temporalKeys())
	require.True(t, b.temporalIndexReady.Load())
}
