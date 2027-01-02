package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/orneryd/hbdb"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// readingTestStore is a store of several databases, reopened from the disk: nodes with no,
// one and several labels, shared values, lists, dates, vectors of their own, deleted and
// hidden ones, old versions that were cleaned up, and relationships of indexed and other
// types.
type readingTestStore struct {
	*BadgerEngine
	dir         string
	definitions []loadedSchema // without managers
}

func openReadingTestStore(t testing.TB, dir string) *BadgerEngine {
	t.Helper()
	b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, HighPerformance: true}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func readingTestDefinition(rng *rand.Rand) *SchemaDefinition {
	def := &SchemaDefinition{Version: schemaDefinitionVersion,
		PropertyIndexes:  []SchemaPropertyIndexDef{{Name: "by_kind", Label: "Item", Properties: []string{"kind"}}, {Name: "by_when", Label: "Other", Properties: []string{"when"}}},
		CompositeIndexes: []SchemaCompositeIndexDef{{Name: "by_pair", Label: "Item", Properties: []string{"kind", "key"}}},
		RangeIndexes: []SchemaRangeIndexDef{
			{Name: "rel_weight", Label: "NEAR", Property: "weight", Properties: []string{"weight"}, EntityType: ConstraintEntityRelationship},
			{Name: "rel_both", Label: "NEAR", Property: "weight", Properties: []string{"weight", "note"}, EntityType: ConstraintEntityRelationship},
		}}
	if rng.Intn(2) == 0 {
		def.RangeIndexes = append(def.RangeIndexes, SchemaRangeIndexDef{Name: "rel_far", Label: "FAR", Property: "note", Properties: []string{"note"}, EntityType: ConstraintEntityRelationship})
	}
	return def
}

func newReadingTestStore(t testing.TB, seed int64, nodes, text int) *readingTestStore {
	t.Helper()
	ctx, rng := context.Background(), rand.New(rand.NewSource(seed))
	s := &readingTestStore{dir: t.TempDir()}
	b := openReadingTestStore(t, s.dir)
	filler := func() string {
		raw := make([]byte, text)
		for i := range raw {
			raw[i] = byte('a' + rng.Intn(26))
		}
		return string(raw)
	}
	value := func() any {
		switch rng.Intn(9) {
		case 0:
			return int64(rng.Intn(5))
		case 1:
			return float64(rng.Intn(5))
		case 2:
			return []any{"a", int64(rng.Intn(3)), nil}
		case 3:
			return time.Unix(int64(rng.Intn(5)), 0).UTC()
		case 4:
			return rng.Intn(2) == 0
		case 5:
			return map[string]any{"x": int64(rng.Intn(3)), "y": []any{1.5}}
		case 6:
			return []byte{1, byte(rng.Intn(3))}
		default:
			return fmt.Sprintf("kind %d", rng.Intn(6))
		}
	}
	// The name of the second sorts before "a:" among the keys and behind "a" among the
	// definitions. The last has no definition.
	namespaces := []string{"a", "a-b", "b", "none"}
	for _, namespace := range namespaces {
		var made []*Node
		for i := range nodes {
			node := &Node{ID: NodeID(fmt.Sprintf("%s:%08x-%d", namespace, rng.Uint32(), i)), Properties: map[string]any{"key": int64(rng.Intn(nodes)), "kind": value(), "text": filler()}}
			node.Labels = [][]string{nil, {"Item"}, {"Item", "Other"}, {"Other"}, {"Else"}}[rng.Intn(5)]
			if rng.Intn(3) == 0 {
				node.Properties["when"] = time.Unix(int64(i%7), 5).UTC()
			}
			if rng.Intn(4) == 0 {
				vector := make([]float32, 64)
				for j := range vector {
					vector[j] = rng.Float32()
				}
				node.Properties["own"] = vector
			}
			made = append(made, node)
		}
		for from := 0; from < len(made); from += 500 {
			require.NoError(t, b.BulkCreateNodes(ctx, made[from:min(from+500, len(made))]))
		}
		var edges []*Edge
		for i := range nodes {
			edge := &Edge{ID: EdgeID(fmt.Sprintf("%s:%08x-%d", namespace, rng.Uint32(), i)), StartNode: made[rng.Intn(nodes)].ID, EndNode: made[rng.Intn(nodes)].ID,
				Type: []string{"NEAR", "FAR", "ELSE"}[rng.Intn(3)], Properties: map[string]any{"weight": value(), "note": fmt.Sprint(rng.Intn(9))}}
			if rng.Intn(5) == 0 {
				delete(edge.Properties, "weight")
			}
			edges = append(edges, edge)
		}
		for from := 0; from < len(edges); from += 500 {
			require.NoError(t, b.BulkCreateEdges(ctx, edges[from:min(from+500, len(edges))]))
		}
		for range nodes / 20 {
			changed := CopyNode(made[rng.Intn(nodes)])
			changed.Properties["kind"] = value()
			require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: changed}))
		}
		for i := range nodes / 40 {
			require.NoError(t, b.DeleteEdge(ctx, edges[i].ID))
		}
		require.NoError(t, b.SetManualSuppression(ctx, StoredEntityNodeKind, string(made[0].ID), true))
		if namespace == "b" {
			_, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
			require.NoError(t, err)
		}
		require.NoError(t, b.DeleteNode(ctx, made[1].ID)) // the newest version
		if namespace != "none" {
			s.definitions = append(s.definitions, loadedSchema{namespace: namespace, definition: readingTestDefinition(rng)})
		}
	}
	require.NoError(t, b.Close())
	s.BadgerEngine = openReadingTestStore(t, s.dir)
	return s
}

// schemas are new managers of the definitions, with a uniqueness rule that stored values break.
func (s *readingTestStore) schemas(t testing.TB) []loadedSchema {
	t.Helper()
	var loaded []loadedSchema
	for _, definition := range s.definitions {
		definition.schema = NewSchemaManager()
		require.NoError(t, definition.schema.ReplaceFromDefinition(context.Background(), definition.definition))
		require.NoError(t, definition.schema.AddUniqueConstraint("one_key", "Item", "key"))
		loaded = append(loaded, definition)
	}
	return loaded
}

type readingTestIndex struct {
	Values                       map[any][]NodeID
	Full, Prefix                 map[string][]NodeID
	Shared                       int
	Unfilled, Complete, Unsorted bool
}

func readingTestIndexOf(idx *CompositeIndex) readingTestIndex {
	return readingTestIndex{idx.values, idx.fullIndex, idx.prefixIndex, len(idx.sharedValues) + len(idx.sharedFull) + len(idx.sharedPrefixes), idx.unfilled.Load(), idx.uniqueValuesComplete.Load(), idx.keysDirty}
}

func TestStoreReadingFindsWhatThePassesFound(t *testing.T) {
	for _, tc := range []struct {
		name        string
		nodes, text int
		parts       bool // the store has enough tables to be read in parts
	}{{"small", 300, 10, false}, {"tables", 6000, 1500, true}} {
		t.Run(tc.name, func(t *testing.T) {
			s := newReadingTestStore(t, int64(tc.nodes), tc.nodes, tc.text)
			reference := s.schemas(t)
			nodes, edges, err := s.referenceCounts()
			require.NoError(t, err)
			labels, types := s.referenceLabelCounts(t), s.referenceTypeCounts(t)
			for _, loaded := range reference {
				require.NoError(t, s.referenceUniqueValues(loaded.namespace, loaded.schema))
			}
			for _, readers := range []int{1, 4, 8} {
				previous := runtime.GOMAXPROCS(readers)
				pool := newStoreReaderPool(readers, storeReadingBytes)
				loaded := s.schemas(t)
				r, err := s.readStore(t.Context(), loaded, pool, storeChecks{labels: true, labelIndex: true, types: true, heads: true})
				runtime.GOMAXPROCS(previous)
				require.NoError(t, err)
				if tc.parts && readers > 1 {
					require.Greater(t, len(r.storedKeyParts(storedKeyPart{prefix: []byte{prefixNode}, from: []byte{prefixNode}})), 4)
				}
				require.Equal(t, nodes, r.nodes)
				require.Equal(t, edges, r.edges)
				require.Nil(t, r.labels.fault)
				require.Equal(t, labels, r.labels.counts)
				require.Equal(t, r.labels.labels, r.labels.entries)
				require.Equal(t, types, r.types)
				require.Empty(t, wrongHeads(t, s.BadgerEngine, r.heads))
				for i, want := range reference {
					for name, idx := range want.schema.compositeIndexes {
						require.Equal(t, readingTestIndexOf(idx), readingTestIndexOf(loaded[i].schema.compositeIndexes[name]), "%s in %s with %d readers", name, want.namespace, readers)
					}
				}
				require.NotEmpty(t, r.relationships.indexes)
				for _, idx := range r.relationships.indexes {
					want, err := s.referenceRelationshipIndex(t, idx.key, idx.properties)
					require.NoError(t, err)
					require.Equal(t, readingTestIndexOf(want.index), readingTestIndexOf(idx.index), "%v with %d readers", idx.key, readers)
					requireTablesFit(t, idx.index)
				}
				for _, namespace := range []string{"a", "a-b", "b", "none"} {
					sequence, nanos, err := s.referenceVersions(namespace)
					require.NoError(t, err)
					found := r.versions[namespace]
					require.NoError(t, found.err)
					// The last write was a deletion. The passes did not look at the records of
					// deleted nodes; the reading does, as long as the clean-up has left them.
					persisted, err := s.loadPersistedNamespaceSequence(namespace)
					require.NoError(t, err)
					require.GreaterOrEqual(t, found.sequence, sequence)
					require.LessOrEqual(t, found.sequence, persisted)
					require.GreaterOrEqual(t, found.nanos, nanos)
				}
				require.Zero(t, pool.bytes)
				require.Zero(t, pool.readers)
			}
		})
	}
}

// damageBody overwrites a stored body with one that no decoder takes.
func damageBody(t testing.TB, b *BadgerEngine, key []byte, change func(body []byte) []byte) {
	t.Helper()
	require.NoError(t, b.db.Update(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		body, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		return txn.Set(key, change(body))
	}))
}

func TestStoreReadingRefusesDamageAsThePassesDid(t *testing.T) {
	s := newReadingTestStore(t, 5, 4000, 1500)
	ids := func(kind byte, namespace string) (keys [][]byte) {
		require.NoError(t, s.db.View(func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions(append([]byte{kind}, namespace+":"...)))
			defer it.Close()
			for it.Rewind(); it.Valid(); it.Next() {
				keys = append(keys, it.Item().KeyCopy(nil))
			}
			return nil
		}))
		return keys
	}
	previous := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(previous)
	read := func(ctx context.Context, pool *storeReaderPool) error {
		_, err := s.readStore(ctx, s.schemas(t), pool, storeChecks{})
		require.Zero(t, pool.bytes)
		require.Zero(t, pool.readers)
		return err
	}
	pool := newStoreReaderPool(8, storeReadingBytes)
	require.NoError(t, read(t.Context(), pool))

	// Relationships first: the first type of the first definition decides, and in it the
	// lowest number, not the first key.
	edges := ids(prefixEdge, "a")
	for i, at := range []int{len(edges) - 1, len(edges) / 2, 3, len(edges) / 3, 7, 11, 13} {
		damageBody(t, s.BadgerEngine, edges[at], func(body []byte) []byte { return append(body, byte(i), 0xc1) })
	}
	referenceEdges := func() error {
		for _, loaded := range s.definitions {
			for _, declaration := range declaredRelationshipEqualityIndexes(loaded.namespace, loaded.definition) {
				if _, err := s.referenceRelationshipIndex(t, declaration.key, declaration.properties); err != nil {
					return fmt.Errorf("schema: rebuild relationship equality index %q in %q: %w", declaration.key.relType, loaded.namespace, err)
				}
			}
		}
		return nil
	}
	want := referenceEdges()
	require.Error(t, want)
	for range 5 {
		require.EqualError(t, read(t.Context(), pool), want.Error())
	}

	// Two nodes in different parts, the first in the database whose keys come later.
	first, second := ids(prefixNode, "a"), ids(prefixNode, "a-b")
	for i, key := range [][]byte{second[2], first[len(first)-2], first[len(first)/2]} {
		damageBody(t, s.BadgerEngine, key, func(body []byte) []byte { return body[:len(body)-2-i] })
	}
	want = nil
	for _, loaded := range s.schemas(t) {
		if want = s.referenceUniqueValues(loaded.namespace, loaded.schema); want != nil {
			break
		}
	}
	require.Error(t, want)
	for range 5 {
		require.EqualError(t, read(t.Context(), pool), want.Error())
	}

	// An opening that is cancelled leaves no reader behind.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, read(ctx, pool), context.Canceled)
}

// The decoder of the reading takes a body, or refuses it, exactly when the decoder of
// whole bodies does, with the same error.
func TestCheckedSelectionRefusesWhatTheWholeDecoderRefuses(t *testing.T) {
	s := newReadingTestStore(t, 9, 60, 20)
	include := map[string]struct{}{"key": {}, "when": {}}
	rng, refused, accepted := rand.New(rand.NewSource(2)), 0, 0
	require.NoError(t, s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{prefixNode, 'b', ':'}))
		defer it.Close()
		checked := &projectedNodeDecoder{b: s.BadgerEngine, txn: txn, include: include, checked: true, namespace: "b", bindings: map[uint64]projectedProperty{}}
		for it.Rewind(); it.Valid(); it.Next() {
			whole, err := it.Item().ValueCopy(nil)
			require.NoError(t, err)
			envelope, err := SplitNodeEnvelope(whole)
			require.NoError(t, err)
			metadata := len(whole) - len(envelope.metadata)
			for try := range 400 {
				body := append([]byte(nil), whole...)
				if try > 0 {
					for range 1 + rng.Intn(3) {
						at, damage := rng.Intn(len(body)), byte(rng.Intn(256))
						if at >= metadata && (damage == msgpcode.Array32 || damage == msgpcode.Map32) {
							// Both read the metadata with the same decoder, which reserves room
							// for as many vectors as the damaged length says: up to 65 GB.
							damage = msgpcode.Array16
						}
						body[at] = damage
					}
				}
				if try%5 == 4 {
					body = body[:rng.Intn(len(body))]
				}
				want, wantErr := s.decodeNodeProjected(txn, "b", body, nil)
				got, gotErr := s.decodeStoredNodeProjection(txn, "b", body, include, nil, nil, checked)
				if wantErr != nil {
					require.EqualError(t, gotErr, wantErr.Error())
					refused++
					continue
				}
				require.NoError(t, gotErr)
				accepted++
				require.Equal(t, want.ID, got.ID)
				require.Equal(t, want.Labels, got.Labels)
				selected := map[string]any{}
				for name := range include {
					if value, ok := want.Properties[name]; ok {
						selected[name] = value
					}
				}
				require.Equal(t, fmt.Sprintf("%#v", selected), fmt.Sprintf("%#v", got.Properties)) // NaN as well
			}
		}
		return nil
	}))
	require.Greater(t, refused, 1000)
	require.Greater(t, accepted, 1000)
}

func TestReadInOrder(t *testing.T) {
	previous := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(previous)
	run := func(ctx context.Context, pool *storeReaderPool, parts int, read func(ctx context.Context, part int, out *partOutput[int]) error) (got []int, err error) {
		err = readInOrder(ctx, pool, parts, read, func(_, value int) error {
			got = append(got, value)
			return nil
		})
		require.Zero(t, pool.bytes)
		require.Zero(t, pool.readers)
		require.Zero(t, pool.stores)
		return got, err
	}
	t.Run("the order of the parts, within the memory", func(t *testing.T) {
		pool := newStoreReaderPool(8, 1000)
		var reading, most atomic.Int64
		got, err := run(t.Context(), pool, 50, func(ctx context.Context, part int, out *partOutput[int]) error {
			most.Store(max(most.Load(), reading.Add(1)))
			defer reading.Add(-1)
			for i := range 20 {
				if i%7 == 0 {
					if err := out.hold(400); err != nil {
						return err
					}
				}
				time.Sleep(time.Duration(rand.Intn(50)) * time.Microsecond)
				if err := out.send(part*100+i, 90+int64(i%7/6)*300); err != nil {
					return err
				}
			}
			return nil
		})
		require.NoError(t, err)
		require.Len(t, got, 1000)
		require.IsIncreasing(t, got)
		require.LessOrEqual(t, pool.peak, int64(1400), "the part whose turn it is may exceed the limit by one record")
		require.LessOrEqual(t, most.Load(), int64(8))
		require.Greater(t, most.Load(), int64(1))
	})
	t.Run("the first part that fails decides", func(t *testing.T) {
		for range 200 {
			got, err := run(t.Context(), newStoreReaderPool(8, 1000), 40, func(ctx context.Context, part int, out *partOutput[int]) error {
				if part == 11 {
					time.Sleep(time.Millisecond)
				}
				if part >= 11 {
					return fmt.Errorf("part %d", part)
				}
				return out.send(part, 10)
			})
			require.EqualError(t, err, "part 11")
			require.Len(t, got, 11)
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := run(ctx, newStoreReaderPool(8, 100), 40, func(ctx context.Context, part int, out *partOutput[int]) error {
			if part == 5 {
				cancel()
			}
			return out.send(part, 60)
		})
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("a panic is the caller's", func(t *testing.T) {
		pool := newStoreReaderPool(8, 1000)
		require.PanicsWithValue(t, "broken", func() {
			_ = readInOrder(t.Context(), pool, 40, func(ctx context.Context, part int, out *partOutput[int]) error {
				if part == 9 {
					panic("broken")
				}
				time.Sleep(time.Millisecond)
				return out.send(part, 10)
			}, func(int, int) error { return nil })
		})
		require.Zero(t, pool.readers)
	})
	t.Run("several stores share readers and memory", func(t *testing.T) {
		pool := newStoreReaderPool(8, 1000)
		var reading, most atomic.Int64
		done := make(chan error, 3)
		for range 3 {
			go func() {
				var got []int
				err := readInOrder(t.Context(), pool, 60, func(ctx context.Context, part int, out *partOutput[int]) error {
					most.Store(max(most.Load(), reading.Add(1)))
					defer reading.Add(-1)
					time.Sleep(200 * time.Microsecond)
					return out.send(part, 200)
				}, func(_, value int) error {
					if len(got) > 0 && got[len(got)-1] >= value {
						return errors.New("out of order")
					}
					got = append(got, value)
					return nil
				})
				if err == nil && len(got) != 60 {
					err = errors.New("parts are missing")
				}
				done <- err
			}()
		}
		for range 3 {
			require.NoError(t, <-done)
		}
		// A store that comes later begins at once, so there is one reader more for each of
		// them until a helper of the others has ended its part.
		require.LessOrEqual(t, most.Load(), int64(8+2))
		require.LessOrEqual(t, pool.peak, int64(1000+3*200))
		require.Zero(t, pool.bytes)
		require.Zero(t, pool.readers)
	})
}

// Records of several MB count by their size, not as one record each.
func TestStoreReadingHoldsItsMemoryWithLargeRecords(t *testing.T) {
	dir := t.TempDir()
	b := openReadingTestStore(t, dir)
	const size = 5 << 20
	for i := range 40 {
		require.NoError(t, b.BulkCreateNodes(t.Context(), []*Node{{ID: NodeID(fmt.Sprintf("big:%03d", i)), Labels: []string{"Big"},
			Properties: map[string]any{"key": int64(i), "body": strings.Repeat("x", size), "a": make([]float32, 2048), "b": make([]float32, 2048), "c": make([]float32, 2048)}}}))
	}
	require.NoError(t, b.Close())
	b = openReadingTestStore(t, dir)
	previous := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(previous)
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("by_key", "Big", []string{"key"}))
	pool := newStoreReaderPool(8, storeReadingBytes)
	r, err := b.readStore(t.Context(), []loadedSchema{{namespace: "big", schema: sm}}, pool, storeChecks{})
	require.NoError(t, err)
	require.EqualValues(t, 40, r.nodes.total)
	require.GreaterOrEqual(t, pool.peak, int64(size))
	require.LessOrEqual(t, pool.peak, int64(storeReadingBytes+size+1<<20))
}

// profileEveryAllocation lets liveBytes see everything that is allocated from now on.
func profileEveryAllocation(t testing.TB) {
	previous := runtime.MemProfileRate
	runtime.MemProfileRate = 1
	t.Cleanup(func() { runtime.MemProfileRate = previous })
}

// liveBytes is what is still in use of the memory that a function, with all it calls, has
// allocated. What Badger takes for its own blocks meanwhile does not count.
func liveBytes(function string) (live int64) {
	for range 3 {
		runtime.GC() // the profile can be two collections old
	}
	var records []runtime.MemProfileRecord
	for n, ok := runtime.MemProfile(nil, false); !ok; {
		records = make([]runtime.MemProfileRecord, n+100)
		n, ok = runtime.MemProfile(records, false)
		if ok {
			records = records[:n]
		}
	}
	for i := range records {
		frames := runtime.CallersFrames(records[i].Stack())
		for frame, more := frames.Next(); ; frame, more = frames.Next() {
			if strings.HasPrefix(frame.Function, "github.com/orneryd/hbdb.") || strings.HasPrefix(frame.Function, "github.com/orneryd/hbdb/") {
				break
			}
			if strings.Contains(frame.Function, function) {
				live += records[i].InUseBytes()
				break
			}
			if !more {
				break
			}
		}
	}
	return live
}

// What a reader counts by the name of a database, by labels or by a relationship type has one
// copy of each name, which the reading owns. Nothing of an ID or a record stays in memory
// with it, however long that is.
func TestCountsKeepNothingOfTheRecords(t *testing.T) {
	const records, size = 4000, 16 << 10
	b := startKilledTestStore(t, t.TempDir(), 0)
	profileEveryAllocation(t)
	reading := func() *storeReading {
		r := &storeReading{b: b, checks: storeChecks{labels: true, types: true}, types: newEdgeTypeCountSnapshot()}
		r.nodes.namespaces, r.labels.counts = make(map[string]int64), make(map[string]int64)
		r.labelSets = newLabelSets(records, &r.names)
		return r
	}
	long := strings.Repeat("x", size)

	t.Run("IDs", func(t *testing.T) {
		r := reading()
		counter, check := storedKeyCounter{r: r, into: &r.nodes}, r.newNodeCheck()
		for i := range records {
			key := nodeKey(NodeID(fmt.Sprintf("a:%s%d", long, i)))
			counter.count(key)
			check.id = NodeID(key[1:])
			database, named := counter.database(key)
			require.True(t, named)
			check.labelled(database, []string{fmt.Sprint("L", i)}, nil)
		}
		held := liveBytes(".TestCountsKeepNothingOfTheRecords")
		require.Len(t, check.counts, records)
		database := r.names.own("a:")
		for counted := range check.counts {
			require.Same(t, unsafe.StringData(database), unsafe.StringData(counted.namespace))
		}
		t.Logf("held %d KiB of %d MiB", held>>10, records*size>>20)
		require.Greater(t, held, int64(records*20), "it was measured")
		require.Less(t, held, int64(4<<20))
		counter.settle()
		check.settle()
		require.Equal(t, map[string]int64{"a:": records}, r.nodes.namespaces)
		require.Len(t, r.labels.counts, records)
		runtime.KeepAlive(r)
	})
	t.Run("relationship types", func(t *testing.T) {
		r := reading()
		check := r.newRelationshipCheck(nil)
		for i := range records {
			r.labelSets.put(uint64(i), check.labels.set([]string{fmt.Sprint("L", i%500)}))
		}
		for i := range records {
			edge := &Edge{ID: EdgeID(fmt.Sprintf("a:%s%d", long, i)), StartNode: "a:s", EndNode: "a:e", Type: fmt.Sprint("T", i%2, long)}
			var body [adjacentHeaderFixedWidth]byte
			binary.BigEndian.PutUint64(body[2:], uint64(i))
			binary.BigEndian.PutUint64(body[10:], uint64(i))
			start, end := compactEdgeEndpoints(body[:])
			require.EqualValues(t, i, start)
			require.EqualValues(t, i, end)
			require.NoError(t, check.count("a", edge, body[:]))
		}
		held := liveBytes(".TestCountsKeepNothingOfTheRecords")
		require.Len(t, check.counts, 2+2*500)
		for counted := range check.counts {
			require.Same(t, unsafe.StringData(r.names.own(counted.edgeType)), unsafe.StringData(counted.edgeType))
		}
		t.Logf("held %d KiB of %d MiB", held>>10, records*size>>20)
		require.Greater(t, held, int64(2*size), "it was measured")
		require.Less(t, held, int64(1<<20))
		check.settle()
		require.Len(t, r.types.types, 2)
		runtime.KeepAlive(r)
	})
}

// While the first part has not been put in, everything that the others have read is held.
// It must not take more than the pool has given out, measured in the heap and not by its
// own count: IDs, values and lists of an index. What is only counted takes no room there, and
// next to none at all.
func TestStoreReadingHoldsNoMoreThanItCounts(t *testing.T) {
	const limit = 3 << 20
	// Each of the three others also has the chunk that it is making.
	const queued = limit + 3*2*storeReadingChunk + 2<<20
	long := strings.Repeat("a value of some length ", 8)
	veryLong := strings.Repeat(long, 40)
	index := func(properties ...string) func(t *testing.T) []loadedSchema {
		return func(t *testing.T) []loadedSchema {
			sm := NewSchemaManager()
			for _, property := range properties {
				require.NoError(t, sm.AddPropertyIndex(property, "L", []string{property}))
			}
			return []loadedSchema{{namespace: "a", schema: sm}}
		}
	}
	for _, tc := range []struct {
		name   string
		what   string // is read while the first part of it stands still
		fill   func(t *testing.T, b *BadgerEngine)
		schema func(t *testing.T) []loadedSchema
		checks storeChecks
		most   int64
	}{
		// What is only counted takes no part in the limit: it must keep nothing of the records.
		{"long IDs, counted", "nodes", func(t *testing.T, b *BadgerEngine) {
			for from := 0; from < 3000; from += 250 {
				var made []*Node
				for i := from; i < from+250; i++ {
					made = append(made, &Node{ID: NodeID(fmt.Sprintf("a:%06d %s", i, veryLong)), Labels: []string{fmt.Sprint("L", i)}})
				}
				require.NoError(t, b.BulkCreateNodes(t.Context(), made))
			}
		}, nil, storeChecks{labels: true, heads: true}, 4 << 20},
		{"long relationship types, counted", "relationships", func(t *testing.T, b *BadgerEngine) {
			var made []*Node
			for i := range 1500 {
				made = append(made, &Node{ID: NodeID(fmt.Sprintf("a:n%d", i)), Labels: []string{fmt.Sprint("L", i)}})
			}
			require.NoError(t, b.BulkCreateNodes(t.Context(), made))
			for from := 0; from < 3000; from += 100 {
				var edges []*Edge
				for i := from; i < from+100; i++ {
					edges = append(edges, &Edge{ID: EdgeID(fmt.Sprintf("a:%06d %s", i, veryLong[:2000])), StartNode: made[i%1500].ID, EndNode: made[i*7%1500].ID, Type: fmt.Sprint("T", i%4, veryLong[:5000])})
				}
				require.NoError(t, b.BulkCreateEdges(t.Context(), edges))
			}
		}, nil, storeChecks{labels: true, types: true, heads: true}, 4 << 20},
		{"long IDs, of an index", "nodes", func(t *testing.T, b *BadgerEngine) {
			for from := 0; from < 3000; from += 250 {
				var made []*Node
				for i := from; i < from+250; i++ {
					made = append(made, &Node{ID: NodeID(fmt.Sprintf("a:%06d %s", i, veryLong)), Labels: []string{"L", fmt.Sprint("L", i)}, Properties: map[string]any{"n": int64(i)}})
				}
				require.NoError(t, b.BulkCreateNodes(t.Context(), made))
			}
		}, index("n"), storeChecks{labels: true}, queued},
		{"many databases", "nodes", func(t *testing.T, b *BadgerEngine) {
			wb := b.db.NewWriteBatch(t.Context())
			defer wb.Cancel()
			for i := range 200_000 {
				require.NoError(t, wb.Set(nodeKey(NodeID(fmt.Sprintf("database%06d:n", i))), []byte(long)))
			}
			require.NoError(t, wb.Flush())
		}, nil, storeChecks{}, 200_000 * 300}, // that is the result: each name once, and its count
		{"lists, of an index", "nodes", func(t *testing.T, b *BadgerEngine) {
			for from := 0; from < 40_000; from += 2000 {
				var made []*Node
				for i := from; i < from+2000; i++ {
					made = append(made, &Node{ID: NodeID(fmt.Sprintf("a:%06d", i)), Labels: []string{"L"}, Properties: map[string]any{"list": []any{long, int64(i), long[:50]}, "when": time.Unix(int64(i), 0)}})
				}
				require.NoError(t, b.BulkCreateNodes(t.Context(), made))
			}
		}, index("list", "when"), storeChecks{}, queued},
		{"values of an index", "nodes", func(t *testing.T, b *BadgerEngine) {
			for from := 0; from < 80_000; from += 2000 {
				var made []*Node
				for i := from; i < from+2000; i++ {
					made = append(made, &Node{ID: NodeID(fmt.Sprintf("a:%06d", i)), Labels: []string{"L"}, Properties: map[string]any{"text": fmt.Sprint(long, i), "n": int64(i)}})
				}
				require.NoError(t, b.BulkCreateNodes(t.Context(), made))
			}
		}, func(t *testing.T) []loadedSchema {
			sm := NewSchemaManager()
			require.NoError(t, sm.AddPropertyIndex("text", "L", []string{"text"}))
			require.NoError(t, sm.AddPropertyIndex("n", "L", []string{"n"}))
			require.NoError(t, sm.AddCompositeIndex("both", "L", []string{"n", "text"}))
			return []loadedSchema{{namespace: "a", schema: sm}}
		}, storeChecks{labels: true}, queued},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			b := openReadingTestStore(t, dir)
			tc.fill(t, b)
			require.NoError(t, b.Close())
			b = openReadingTestStore(t, dir)
			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
			schemas := func() []loadedSchema {
				if tc.schema == nil {
					return nil
				}
				return tc.schema(t)
			}
			pool := newStoreReaderPool(4, limit)
			loaded := schemas()
			var held, counted, parts int64
			hook := func(what string, part int) {
				if what != tc.what || part != 0 {
					return
				}
				// The others go on until there is no room any more, or nothing to read.
				for last, same := int64(-1), 0; same < 100; {
					time.Sleep(10 * time.Millisecond)
					pool.mu.Lock()
					now := pool.bytes
					pool.mu.Unlock()
					if same++; now != last {
						last, same = now, 0
					}
				}
				pool.mu.Lock()
				counted = pool.bytes
				pool.mu.Unlock()
				held = liveBytes("(*storeReading)")
			}
			profileEveryAllocation(t)
			storeReadingPartHook.Store(&hook)
			defer storeReadingPartHook.Store(nil)
			r, err := b.readStore(t.Context(), loaded, pool, tc.checks)
			require.NoError(t, err)
			parts = r.parts.Load()
			t.Logf("held %d KiB, counted %d KiB, limit %d KiB, %d parts", held>>10, counted>>10, int64(limit)>>10, parts)
			require.Greater(t, parts, int64(1))
			if tc.most == queued {
				require.Greater(t, counted, int64(limit)/2, "the others have run into the limit")
				require.Greater(t, held, counted/2, "what they hold was measured")
			} else {
				require.Zero(t, counted)
			}
			require.LessOrEqual(t, held, tc.most)
			require.Zero(t, pool.bytes)
		})
	}
}
