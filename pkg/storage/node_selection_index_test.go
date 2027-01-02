package storage

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// Random writes, with views opened in between: what a read takes from the indexes on its two
// properties is always what the records and buffered writes hold at its view, also for a view from
// before the indexes were filled. Every second seed has fractions, and then no number is taken from there.
func TestNodeSelectionIndexAgainstRecordsAtRandom(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for seed := range int64(6) {
			t.Run(fmt.Sprintf("buffered %v/seed %d", buffered, seed), func(t *testing.T) {
				t.Parallel()
				random := rand.New(rand.NewSource(seed))
				var engine *BadgerEngine
				if buffered {
					engine = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
				} else {
					engine = createTestBadgerEngine(t)
				}
				database := NewNamespacedEngine(engine, "docs")
				value := func() any {
					return []any{nil, "", true, []any{int64(1)}, time.Unix(int64(random.Intn(5)), 0).UTC(), int64(1)<<53 + 1, "text", int64(random.Intn(9)), -int64(random.Intn(9)), fmt.Sprint(random.Intn(99)), float64(random.Intn(9)), random.Float64()}[random.Intn(10+2*int(seed%2))]
				}
				node := func(index int) *Node {
					properties := map[string]any{"other": random.Intn(200)}
					if item := value(); item != nil {
						properties["item"] = item
					}
					labels := [][]string{{"Doc"}, {"Doc"}, {"Doc"}, {"Doc", "Old"}, {"Old"}}[random.Intn(5)]
					return &Node{ID: NodeID(fmt.Sprintf("n%d", index)), Labels: labels, Properties: properties}
				}
				const stored = 1500
				ids, nodes, there := make([]NodeID, stored+50), []*Node{}, map[int]bool{}
				for index := range ids {
					ids[index] = NodeID(fmt.Sprintf("n%d", index))
					if index < stored {
						nodes, there[index] = append(nodes, node(index)), true
					}
				}
				require.NoError(t, database.BulkCreateNodes(context.Background(), nodes))

				asked := slices.Clone(ids) // some nodes are asked for several times
				for range 300 {
					asked = append(asked, ids[random.Intn(len(ids))])
				}
				random.Shuffle(len(asked), func(a, b int) { asked[a], asked[b] = asked[b], asked[a] })
				plain := NodeSelection{IDs: asked, Properties: []string{"item", "other"}}
				indexed := plain
				indexed.ValuesOnly = true
				indexAnswered, inBuffer := 0, 0
				compare := func(when string, reader NodeSelectionReader) {
					items := func(selection NodeSelection) map[int]any {
						engine.invalidateEntityCaches()
						values := map[int]any{}
						nodes := readSelection(t, reader, selection)
						for position, node := range nodes {
							values[position] = node.Properties
							if selection.ValuesOnly && len(node.Labels) == 0 {
								indexAnswered++
							}
						}
						return values
					}
					require.Equal(t, items(plain), items(indexed), when)
				}
				var views []EntityReadSnapshot
				for step := range 120 {
					switch {
					case step == 40: // the views opened so far are older than the index
						if buffered {
							require.NoError(t, engine.FlushWriteBehind(context.Background()))
						}
						for _, property := range []string{"item", "other"} {
							declareFilled(t, engine, property, backfilled, func(schema *SchemaManager) error {
								return schema.AddPropertyIndex("doc_"+property, "Doc", []string{property})
							})
						}
					case step%15 == 7:
						view, err := OpenEntityReadSnapshot(t.Context(), database, false)
						require.NoError(t, err)
						t.Cleanup(view.Close)
						views = append(views, view)
					case buffered && random.Intn(6) == 0:
						require.NoError(t, engine.FlushWriteBehind(context.Background()))
					default:
						index := random.Intn(len(ids))
						exists, remove := there[index], random.Intn(3) == 0
						there[index] = !exists || !remove
						// With write-behind only what implicit transactions commit stays in the
						// buffer; a write of its own goes to the store at once.
						if random.Intn(4) == 0 {
							var err error
							switch {
							case !exists:
								_, err = database.CreateNode(context.Background(), node(index))
							case remove:
								err = database.DeleteNode(context.Background(), ids[index])
							default:
								err = database.UpdateNode(context.Background(), NodeUpdateRequest{After: node(index)})
							}
							require.NoError(t, err)
							break
						}
						tx, err := engine.BeginTransaction(context.Background(), OrdinaryBegin)
						require.NoError(t, err)
						require.NoError(t, tx.SetImplicit(true)) // no other commit stays in the buffer
						written := node(index)
						written.ID = "docs:" + written.ID
						switch {
						case !exists:
							_, err = tx.CreateNode(context.Background(), written)
						case remove:
							err = tx.DeleteGraphNode(context.Background(), written.ID, CascadeEdges)
						default:
							err = tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: written})
						}
						require.NoError(t, err)
						if random.Intn(8) == 0 { // taken back: nothing of it may show
							require.NoError(t, tx.Rollback())
							there[index] = exists
							break
						}
						require.NoError(t, tx.Commit())
						if engine.writeBehind != nil && engine.writeBehind.holdsEntity(mutationSourceKey{kind: bufferedNodeEntity, id: string(written.ID)}) {
							inBuffer++
						}
					}
					if step%4 == 0 || step == 40 {
						compare(fmt.Sprintf("now, step %d", step), database)
						for number, view := range views {
							compare(fmt.Sprintf("view %d, step %d", number, step), view.(NodeSelectionReader))
						}
					}
				}
				require.Equal(t, buffered, inBuffer > 20, "%d commits stayed in the buffer", inBuffer)
				require.Greater(t, indexAnswered, 10*stored, "the comparison was one of the index with the records")
			})
		}
	}
}

// textIndex is a store with count nodes of a label, each with a text of its own as item and one of nine
// as kind, both indexed.
func textIndex(t *testing.T, count int) (*BadgerEngine, *NamespacedEngine, []NodeID) {
	t.Helper()
	engine := createTestBadgerEngine(t)
	database, ids := fillTextIndex(t, engine, count)
	return engine, database, ids
}

func fillTextIndex(t *testing.T, engine *BadgerEngine, count int) (*NamespacedEngine, []NodeID) {
	t.Helper()
	database, schema := NewNamespacedEngine(engine, "docs"), engine.GetSchemaForNamespace("docs")
	for _, property := range []string{"item", "kind"} {
		require.NoError(t, schema.AddPropertyIndex("doc_"+property, "Doc", []string{property}))
	}
	nodes, ids := make([]*Node, count), make([]NodeID, count)
	for index := range nodes {
		ids[index] = NodeID(fmt.Sprintf("n%d", index))
		nodes[index] = &Node{ID: ids[index], Labels: []string{"Doc"}, Properties: map[string]any{"item": fmt.Sprint("item ", index), "kind": fmt.Sprint("kind ", index%9), "plain": "p"}}
	}
	require.NoError(t, database.BulkCreateNodes(t.Context(), nodes))
	return database, ids
}

// indexAnswers reads properties of the nodes and returns how many came from the indexes. All have to be
// right.
func indexAnswers(t *testing.T, engine *BadgerEngine, reader NodeSelectionReader, ids []NodeID, properties ...string) (count int) {
	t.Helper()
	engine.invalidateEntityCaches() // a kept body would answer first
	answers := readSelection(t, reader, NodeSelection{IDs: ids, Properties: properties, ValuesOnly: true})
	records := readSelection(t, reader, NodeSelection{IDs: ids, Properties: properties})
	require.Len(t, answers, len(records))
	for position, node := range answers {
		require.Equal(t, records[position].Properties, node.Properties)
		require.Equal(t, records[position].ID, node.ID)
		if len(node.Labels) == 0 {
			count++
		}
	}
	return count
}

// Where an index may answer, and where it must not.
func TestWhereIndexesAnswerForASelection(t *testing.T) {
	const count = 2000
	set := func(t *testing.T, database *NamespacedEngine, id NodeID, labels []string, item any) {
		properties := map[string]any{"kind": "kind 0", "plain": "p"}
		if item != nil {
			properties["item"] = item
		}
		require.NoError(t, database.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: id, Labels: labels, Properties: properties}}))
	}
	t.Run("both properties", func(t *testing.T) {
		engine, database, ids := textIndex(t, count)
		require.Equal(t, count, indexAnswers(t, engine, database, ids, "item", "kind"))
		require.Equal(t, count, indexAnswers(t, engine, database, ids, "kind", "item", "kind"), "one is named twice")
		require.Zero(t, indexAnswers(t, engine, database, ids, "item", "plain"), "one has no index")
		require.Zero(t, indexAnswers(t, engine, database, ids, "item", "has_embedding"), "one is computed")
		require.Zero(t, indexAnswers(t, engine, database, ids[:indexWalkLeast-1], "item"), "a few")
	})
	t.Run("single nodes", func(t *testing.T) {
		engine, database, ids := textIndex(t, count)
		for index, item := range []any{nil, []any{"a"}, time.Unix(5, 0).UTC(), int64(1)<<53 + 1} {
			set(t, database, ids[index], []string{"Doc"}, item)
		}
		set(t, database, ids[4], []string{"Other"}, "item of another label")
		require.NoError(t, database.DeleteNode(t.Context(), ids[5]))
		set(t, database, ids[6], []string{"Doc"}, int64(6))
		require.Equal(t, count-6, indexAnswers(t, engine, database, ids, "item"), "all but the first six")
	})
	t.Run("a fraction", func(t *testing.T) {
		engine, database, ids := textIndex(t, count)
		for index := range 10 {
			set(t, database, ids[index], []string{"Doc"}, int64(index))
		}
		require.Equal(t, count, indexAnswers(t, engine, database, ids, "item"))
		set(t, database, ids[10], []string{"Doc"}, 3.0)
		set(t, database, ids[10], []string{"Doc"}, "a text again")
		require.Equal(t, count-10, indexAnswers(t, engine, database, ids, "item"), "no number any more")
	})
	t.Run("after a start", func(t *testing.T) {
		directory := t.TempDir()
		start := func() (*BadgerEngine, *NamespacedEngine) {
			engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(directory))
			require.NoError(t, err)
			return engine, NewNamespacedEngine(engine, "docs")
		}
		engine, _ := start()
		database, ids := fillTextIndex(t, engine, count)
		for index := range 10 {
			set(t, database, ids[index], []string{"Doc"}, int64(index))
		}
		set(t, database, ids[10], []string{"Doc"}, 3.0)
		require.NoError(t, engine.Close())

		engine, database = start()
		require.Equal(t, count-11, indexAnswers(t, engine, database, ids, "item"), "3 and 3.0 are stored")
		set(t, database, ids[10], []string{"Doc"}, int64(3))
		require.NoError(t, engine.Close())

		engine, database = start()
		t.Cleanup(func() { require.NoError(t, engine.Close()) })
		require.Equal(t, count, indexAnswers(t, engine, database, ids, "item"), "no fraction is stored any more")
	})
	t.Run("decay", func(t *testing.T) {
		engine, database, ids := textIndex(t, count)
		engine.decayEnabled = true
		require.Zero(t, indexAnswers(t, engine, database, ids, "item"))
	})
	t.Run("changed after the view, and back", func(t *testing.T) {
		engine, database, ids := textIndex(t, count)
		view, err := OpenEntityReadSnapshot(t.Context(), database, false)
		require.NoError(t, err)
		t.Cleanup(view.Close)
		for index := range 20 {
			set(t, database, ids[index], []string{"Doc"}, "changed")
			set(t, database, ids[index], []string{"Doc"}, fmt.Sprint("item ", index))
		}
		require.Equal(t, count-20, indexAnswers(t, engine, view.(NodeSelectionReader), ids, "item"))
		require.Equal(t, count, indexAnswers(t, engine, database, ids, "item"), "a view from after it")
	})
	t.Run("deleted by prefix", func(t *testing.T) {
		engine, database, ids := textIndex(t, count)
		_, _, err := engine.DeleteByPrefix("docs:n1")
		require.NoError(t, err)
		require.Zero(t, indexAnswers(t, engine, database, ids, "item"), "the indexes still list the nodes that are gone")
	})
}

// steppedContext calls step whenever the read below it asks whether it was cancelled.
type steppedContext struct {
	context.Context
	step func()
}

func (c steppedContext) Err() error { c.step(); return c.Context.Err() }

// atEachMoment has something happen in the middle of a read: at the first moment at which the read asks
// whether it was cancelled, in the next read at the second, and so on. In the last one it happens only
// when the read is over. If the read holds a lock that it needs, it goes on beside the read.
func atEachMoment(t *testing.T, read func(ctx context.Context, moment int), prepare func(moment int) (happens func())) {
	t.Helper()
	for moment := 1; ; moment++ {
		require.Less(t, moment, 500)
		happens, happened, asked := prepare(moment), make(chan struct{}), atomic.Int64{}
		read(steppedContext{t.Context(), func() {
			if asked.Add(1) != int64(moment) {
				return
			}
			go func() { defer close(happened); happens() }()
			select {
			case <-happened:
			case <-time.After(50 * time.Millisecond):
			}
		}}, moment)
		if asked.Load() < int64(moment) {
			happens()
			require.Greater(t, moment, 10, "the walk is among the moments")
			return
		}
		<-happened
	}
}

// requireItems reads item of all nodes by way of the index and compares it with what is expected. It
// returns how many came from the index.
func requireItems(t *testing.T, ctx context.Context, engine *BadgerEngine, reader NodeSelectionReader, ids []NodeID, expected []string, moment int) (walked int) {
	t.Helper()
	engine.invalidateEntityCaches()
	items := make([]string, len(ids))
	require.NoError(t, reader.ReadNodeSelection(ctx, NodeSelection{IDs: ids, Properties: []string{"item"}, ValuesOnly: true}, func(position int, node *Node) error {
		items[position], _ = node.Properties["item"].(string)
		if len(node.Labels) == 0 {
			walked++
		}
		return nil
	}))
	require.Equal(t, expected, items, "moment %d", moment)
	return walked
}

func expectedItems(count int) []string {
	items := make([]string, count)
	for index := range items {
		items[index] = fmt.Sprint("item ", index)
	}
	return items
}

func itemUpdate(id NodeID, item string) NodeUpdateRequest {
	return NodeUpdateRequest{After: &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"item": item, "kind": "kind 0", "plain": "p"}}}
}

// A commit that a read sees, and that is not in the indexes yet, or comes into them at any moment of the
// read: the read has what the commit wrote.
func TestIndexReadSeesACommitThatIsNotInTheIndexYet(t *testing.T) {
	engine, database, ids := textIndex(t, 2000)
	expected := expectedItems(len(ids))
	atEachMoment(t, func(ctx context.Context, moment int) {
		require.Greater(t, requireItems(t, ctx, engine, database, ids, expected, moment), len(ids)/2, "moment %d", moment)
	}, func(moment int) func() {
		reached, held, written := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		var once sync.Once
		restore := setPublicationStageHook(func(uint64) {
			once.Do(func() { close(reached); <-held })
		})
		expected[moment] = fmt.Sprint("written ", moment)
		update := itemUpdate(ids[moment], expected[moment])
		go func() { written <- database.UpdateNode(context.Background(), update) }()
		<-reached
		release := sync.OnceFunc(func() { close(held) })
		late := time.AfterFunc(20*time.Second, func() { t.Error("the read waits for the commit"); release() })
		return func() {
			late.Stop()
			release()
			if err := <-written; err != nil {
				t.Error(err)
			}
			restore()
		}
	})
}

// changeSchema changes the schema in a transaction of its own, begun as that of a statement: it empties
// the write buffer and holds other writes off.
func changeSchema(t *testing.T, engine *BadgerEngine, change func(schema *SchemaManager) error) {
	t.Helper()
	tx, err := engine.BeginTransaction(context.Background(), AutocommitSchemaBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("docs"))
	schema, err := tx.Schema(OrdinarySchemaChanges)
	require.NoError(t, err)
	require.NoError(t, change(schema))
	require.NoError(t, tx.StageSchemaChanges())
	require.NoError(t, tx.Commit())
}

// declareFilled adds an index or a rule on a property of Doc and fills it.
func declareFilled(t *testing.T, engine *BadgerEngine, property string, fill func(ctx context.Context, database Engine, schema *SchemaManager, property string) error, add func(schema *SchemaManager) error) {
	t.Helper()
	changeSchema(t, engine, func(schema *SchemaManager) error {
		if err := add(schema); err != nil {
			return err
		}
		return fill(t.Context(), NewNamespacedEngine(engine, "docs"), schema, property)
	})
}

func storedEntries(ctx context.Context, database Engine, property string) (map[NodeID]map[string]any, error) {
	entries := map[NodeID]map[string]any{}
	return entries, StreamStoredNodesByLabelProjected(ctx, database, "Doc", []string{property}, func(node *Node) error {
		entries["docs:"+node.ID] = node.Properties
		return nil
	})
}

func backfilled(ctx context.Context, database Engine, schema *SchemaManager, property string) error {
	entries, err := storedEntries(ctx, database, property)
	if err != nil {
		return err
	}
	index, _, err := schema.arity1PropertyIndexLocked(ctx, "Doc", property)
	if err != nil {
		return err
	}
	return schema.BackfillCompositeIndex(ctx, index.Name, entries)
}

func refilled(ctx context.Context, database Engine, schema *SchemaManager, _ string) error {
	return RefreshUniqueConstraintValuesForEngine(ctx, database, schema)
}

// uniqueItems puts a UNIQUE rule in the place of the index on item.
func uniqueItems(t *testing.T, engine *BadgerEngine, fill func(ctx context.Context, database Engine, schema *SchemaManager, property string) error) *CompositeIndex {
	t.Helper()
	schema := engine.GetSchemaForNamespace("docs")
	require.NoError(t, schema.DropIndex("doc_item"))
	declareFilled(t, engine, "item", fill, func(schema *SchemaManager) error {
		return schema.AddConstraint(Constraint{Name: "item_once", Type: ConstraintUnique, Label: "Doc", Properties: []string{"item"}})
	})
	return schema.uniqueConstraints[nodePropertyKey{label: "Doc", property: "item"}].index
}

// An index that is filled anew by hand while it is walked, with what was written since: an older view
// keeps what it had.
func TestIndexReadWhileTheIndexIsFilledAnew(t *testing.T) {
	engine, database, ids := textIndex(t, 2000)
	schema := database.GetSchema()
	idx := uniqueItems(t, engine, backfilled)
	require.Equal(t, len(ids), indexAnswers(t, engine, database, ids, "item"))
	expected, walked := expectedItems(len(ids)), 0
	var view EntityReadSnapshot
	atEachMoment(t, func(ctx context.Context, moment int) {
		walked += requireItems(t, ctx, engine, view.(NodeSelectionReader), ids, expected, moment)
		view.Close()
		expected[moment] = fmt.Sprint("written ", moment)
	}, func(moment int) func() {
		var err error
		view, err = OpenEntityReadSnapshot(t.Context(), database, false)
		require.NoError(t, err)
		idx.mu.Lock()
		idx.besideCommits = false // nothing was written beside the last time
		idx.mu.Unlock()
		return func() {
			err := database.UpdateNode(context.Background(), itemUpdate(ids[moment], fmt.Sprint("written ", moment)))
			if err := errors.Join(err, RefreshUniqueConstraintValuesForEngine(context.Background(), database, schema)); err != nil {
				t.Error(err)
			}
		}
	})
	require.NotZero(t, walked, "until it is filled anew the index gives values")
}

// scannedThen calls after when the stored nodes of a label were read.
type scannedThen struct {
	*NamespacedEngine
	after func()
}

func (s *scannedThen) StreamStoredNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*Node) error) error {
	err := s.NamespacedEngine.StreamStoredNodesByLabelProjected(ctx, label, properties, visit)
	s.after()
	return err
}

// Values that were read anew by hand beside writes are no source: neither for later reads, before and
// after the buffer is emptied, nor for a view from before. Those of a schema that was prepared before
// it came into use are.
func TestIndexFilledByHandGivesNoValues(t *testing.T) {
	const count = 1600
	for name, write := range map[string]func(ctx context.Context, tx *BadgerTransaction) error{
		"update": func(ctx context.Context, tx *BadgerTransaction) error {
			return tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: "docs:n0", Labels: []string{"Doc"}, Properties: map[string]any{"item": "updated"}}})
		},
		"delete": func(ctx context.Context, tx *BadgerTransaction) error {
			return tx.DeleteGraphNode(ctx, "docs:n0", CascadeEdges)
		},
		"other label": func(ctx context.Context, tx *BadgerTransaction) error {
			return tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: "docs:n0", Labels: []string{"Other"}, Properties: map[string]any{"item": "updated"}}})
		},
	} {
		for _, during := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/during %v", name, during), func(t *testing.T) {
				engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
				database, ids := fillTextIndex(t, engine, count)
				schema := database.GetSchema()
				uniqueItems(t, engine, backfilled)
				before, err := OpenEntityReadSnapshot(t.Context(), database, false)
				require.NoError(t, err)
				t.Cleanup(before.Close)
				commit := func() { // it stays in the buffer
					tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
					require.NoError(t, err)
					require.NoError(t, tx.SetImplicit(true))
					require.NoError(t, write(t.Context(), tx))
					require.NoError(t, tx.Commit())
				}
				after := commit
				if !during {
					commit()
					after = func() {}
				}
				require.NoError(t, RefreshUniqueConstraintValuesForEngine(t.Context(), &scannedThen{database, after}, schema))
				for _, drained := range []bool{false, true} {
					if drained {
						require.NoError(t, engine.FlushWriteBehind(context.Background()))
					}
					require.Zero(t, indexAnswers(t, engine, database, ids, "item"), "drained %v", drained)
					require.Zero(t, indexAnswers(t, engine, before.(NodeSelectionReader), ids, "item"), "drained %v", drained)
				}
				definition, err := schema.ExportDefinition(t.Context())
				require.NoError(t, err)
				require.NoError(t, schema.ReplaceDefinitionDurable(t.Context(), database, definition))
				require.GreaterOrEqual(t, indexAnswers(t, engine, database, ids, "item"), count-1)
			})
		}
	}
}

// Entries that a program puts into an index of the live schema, with values that it read before a write,
// are no values to read: the node is listed under both then.
func TestEntriesPutInByHandAreNoValues(t *testing.T) {
	const count, written = 1600, 20
	for name, put := range map[string]func(ctx context.Context, schema *SchemaManager, entries map[NodeID]map[string]any) error{
		"BackfillCompositeIndex": func(ctx context.Context, schema *SchemaManager, entries map[NodeID]map[string]any) error {
			return schema.BackfillCompositeIndex(ctx, "doc_item", entries)
		},
		"BackfillPropertyIndex": func(_ context.Context, schema *SchemaManager, entries map[NodeID]map[string]any) error {
			values := map[NodeID]any{}
			for id, properties := range entries {
				values[id] = properties["item"]
			}
			return schema.BackfillPropertyIndex("Doc", "item", values)
		},
		"PropertyIndexInsert": func(_ context.Context, schema *SchemaManager, entries map[NodeID]map[string]any) (err error) {
			for id, properties := range entries {
				err = errors.Join(err, schema.PropertyIndexInsert("Doc", "item", id, properties["item"]))
			}
			return err
		},
		"ApplyUniqueValue": func(ctx context.Context, schema *SchemaManager, entries map[NodeID]map[string]any) (err error) {
			for id, properties := range entries {
				err = errors.Join(err, schema.ApplyUniqueValue(ctx, "Doc", "item", properties["item"], id, RecoveredUniqueClaim))
			}
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			engine, database, ids := textIndex(t, count)
			if name == "ApplyUniqueValue" {
				uniqueItems(t, engine, backfilled)
			}
			entries, err := storedEntries(t.Context(), database, "item")
			require.NoError(t, err)
			for index := range written {
				require.NoError(t, database.UpdateNode(t.Context(), itemUpdate(ids[index], fmt.Sprint("written ", index))))
			}
			require.Equal(t, count, indexAnswers(t, engine, database, ids, "item"))
			require.NoError(t, put(t.Context(), database.GetSchema(), entries))
			require.Zero(t, indexAnswers(t, engine, database, ids, "item"))
		})
	}
}

// Who files nothing leaves the index as it was: nulls, a value that equals nothing, a claim of a value that
// another node has, and the removal of an entry, whose node is read from its record then.
func TestEntriesPutInByHandMarkOnlyWhatTheyFile(t *testing.T) {
	const count = 1600
	claim := func(value any, id NodeID, action UniqueValueAction) func(ctx context.Context, schema *SchemaManager) error {
		return func(ctx context.Context, schema *SchemaManager) error {
			return schema.ApplyUniqueValue(ctx, "Doc", "item", value, id, action)
		}
	}
	for name, test := range map[string]struct {
		put      func(ctx context.Context, schema *SchemaManager) error
		expected int
	}{
		"claim of null":             {claim(nil, "docs:n0", ValidatedUniqueClaim), count},
		"claim of NaN":              {claim(math.NaN(), "docs:n0", ValidatedUniqueClaim), count},
		"claim of a value in use":   {claim("item 1", "docs:n0", RecoveredUniqueClaim), count},
		"end of a claim":            {claim("item 0", "docs:n0", RetiredUniqueClaim), count - 1},
		"claim of a value":          {claim("item 0", "docs:n0", ValidatedUniqueClaim), 0},
		"claim of its value, again": {claim("item 0", "docs:n0", RecoveredUniqueClaim), 0},
		"backfill of nothing": {func(ctx context.Context, schema *SchemaManager) error {
			return schema.BackfillCompositeIndex(ctx, "doc_item", nil)
		}, count},
		"backfill of null": {func(ctx context.Context, schema *SchemaManager) error {
			return schema.BackfillCompositeIndex(ctx, "doc_item", map[NodeID]map[string]any{"docs:n0": {"item": nil}})
		}, count},
		"insert of null": {func(_ context.Context, schema *SchemaManager) error {
			return schema.PropertyIndexInsert("Doc", "item", "docs:n0", nil)
		}, count},
	} {
		t.Run(name, func(t *testing.T) {
			engine, database, ids := textIndex(t, count)
			if strings.Contains(name, "claim") {
				uniqueItems(t, engine, backfilled)
			}
			require.NoError(t, test.put(t.Context(), database.GetSchema()))
			require.Equal(t, test.expected, indexAnswers(t, engine, database, ids, "item"))
		})
	}
}

// Who waits for the index gives up with its context, and leaves the index as it was.
func TestEntriesPutInByHandWaitWithTheirContext(t *testing.T) {
	const count = 1600
	for name, put := range map[string]func(ctx context.Context, schema *SchemaManager) error{
		"ApplyUniqueValue": func(ctx context.Context, schema *SchemaManager) error {
			return schema.ApplyUniqueValue(ctx, "Doc", "item", "item 0", "docs:n0", ValidatedUniqueClaim)
		},
		"BackfillCompositeIndex": func(ctx context.Context, schema *SchemaManager) error {
			return schema.BackfillCompositeIndex(ctx, "doc_item", map[NodeID]map[string]any{"docs:n0": {"item": "item 0"}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			engine, database, ids := textIndex(t, count)
			idx, _ := database.GetSchema().GetCompositeIndex("doc_item")
			if name == "ApplyUniqueValue" {
				idx = uniqueItems(t, engine, backfilled)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			defer setAdmissionWaitObserver(func(owner any, waiting context.Context) {
				if owner == &idx.mu && waiting == ctx {
					cancel()
				}
			})()
			ended := make(chan error, 1)
			idx.mu.Lock()
			go func() { ended <- put(ctx, database.GetSchema()) }()
			var err error
			select {
			case err = <-ended:
				idx.mu.Unlock()
			case <-time.After(20 * time.Second):
				idx.mu.Unlock()
				<-ended
				t.Fatal("it waits for the index without its context")
			}
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, count, indexAnswers(t, engine, database, ids, "item"))
		})
	}
}

// What was put in by hand is no value either after another change of the schema, or when a rule takes the
// entries over: in a definition of an older version it shares a separate index, and that is dropped.
func TestEntriesPutInByHandStayNoValues(t *testing.T) {
	const count = 1600
	for name, change := range map[string]func(t *testing.T, engine *BadgerEngine){
		"another index": func(t *testing.T, engine *BadgerEngine) {
			changeSchema(t, engine, func(schema *SchemaManager) error { return schema.AddPropertyIndex("other", "Other", []string{"item"}) })
		},
		"taken over in a transaction": func(t *testing.T, engine *BadgerEngine) {
			changeSchema(t, engine, func(schema *SchemaManager) error { return schema.DropIndex("doc_item") })
		},
		"taken over at once": func(t *testing.T, engine *BadgerEngine) {
			require.NoError(t, engine.GetSchemaForNamespace("docs").DropIndex("doc_item"))
		},
	} {
		for _, byHand := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/by hand %v", name, byHand), func(t *testing.T) {
				engine, database, ids := textIndex(t, count)
				schema := database.GetSchema()
				definition, err := schema.ExportDefinition(t.Context())
				require.NoError(t, err)
				definition.Constraints = append(definition.Constraints, Constraint{Name: "item_once", Type: ConstraintUnique, Label: "Doc", Properties: []string{"item"}})
				require.NoError(t, schema.ReplaceDefinitionDurable(t.Context(), database, definition))
				rule := func() *CompositeIndex {
					return schema.uniqueConstraints[nodePropertyKey{label: "Doc", property: "item"}].index
				}
				require.Equal(t, "doc_item", rule().Name)
				expected := count
				if byHand {
					require.NoError(t, RefreshUniqueConstraintValuesForEngine(t.Context(), database, schema))
					expected = 0
				}
				require.Equal(t, expected, indexAnswers(t, engine, database, ids, "item"))
				change(t, engine)
				if name != "another index" {
					require.Equal(t, "item_once", rule().Name)
				}
				require.Equal(t, expected, indexAnswers(t, engine, database, ids, "item"))
			})
		}
	}
}

// A rule that is declared and filled by a statement gives values, also when a write was still in the
// buffer, and a view from before both keeps what it had. So does one whose values are read anew there.
func TestRuleFilledByItsStatementGivesValues(t *testing.T) {
	const count = 1600
	for name, fill := range map[string]func(ctx context.Context, database Engine, schema *SchemaManager, property string) error{"backfill": backfilled, "refill": refilled} {
		t.Run(name, func(t *testing.T) {
			engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
			database, ids := fillTextIndex(t, engine, count)
			require.NoError(t, engine.FlushWriteBehind(context.Background()))
			before, err := OpenEntityReadSnapshot(t.Context(), database, false)
			require.NoError(t, err)
			t.Cleanup(before.Close)
			tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			require.NoError(t, tx.SetImplicit(true))
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "docs:n0", Labels: []string{"Doc"}, Properties: map[string]any{"item": "updated"}}}))
			require.NoError(t, tx.Commit())
			require.True(t, engine.writeBehind.holdsEntity(mutationSourceKey{kind: bufferedNodeEntity, id: "docs:n0"}))

			uniqueItems(t, engine, fill)
			for _, drained := range []bool{false, true} {
				if drained {
					require.NoError(t, engine.FlushWriteBehind(context.Background()))
				}
				require.GreaterOrEqual(t, indexAnswers(t, engine, database, ids, "item"), count-1, "drained %v", drained)
				indexAnswers(t, engine, before.(NodeSelectionReader), ids, "item")
			}
		})
	}
}

// A rule can take the map of a dropped index over, so the walk touches it no more.
func TestIndexWalkEndsWhenTheIndexIsDropped(t *testing.T) {
	_, database, _ := textIndex(t, 2000)
	idx, found := database.GetSchema().GetCompositeIndex("doc_item")
	require.True(t, found)
	visited := 0
	next, stop := iter.Pull2(idx.storedValues(t.Context(), func(nodes []NodeID, _ any) { visited += len(nodes) }))
	defer stop()
	_, _, more := next()
	require.True(t, more)
	before := visited
	require.Less(t, before, 2000)
	require.NoError(t, database.GetSchema().DropIndex("doc_item"))
	_, _, more = next()
	require.False(t, more)
	require.Equal(t, before, visited)
}

// What the read has charged to its statement is given back, however it ends, and a statement that
// may not have it gets the error before an index is walked.
func TestIndexReadGivesItsMemoryBack(t *testing.T) {
	engine, database, ids := textIndex(t, 2000)
	var account, most atomic.Int64
	read := func(ctx context.Context, visit func(int, *Node) error) error {
		engine.invalidateEntityCaches()
		most.Store(0)
		err := database.ReadNodeSelection(WithReadMemory(ctx, func(bytes int64) error {
			most.Store(max(most.Load(), account.Add(bytes)))
			return nil
		}), NodeSelection{IDs: ids, Properties: []string{"item"}, ValuesOnly: true}, visit)
		require.Zero(t, account.Load())
		return err
	}
	require.NoError(t, read(t.Context(), func(int, *Node) error { return nil }))
	require.Equal(t, int64(2000*(64+16)), most.Load())
	refused := errors.New("refused")
	require.ErrorIs(t, read(t.Context(), func(int, *Node) error { return refused }), refused)
	require.Positive(t, most.Load())

	var cancel context.CancelFunc
	atEachMoment(t, func(ctx context.Context, _ int) {
		stepped := ctx.(steppedContext)
		stepped.Context, cancel = context.WithCancel(stepped.Context)
		if err := read(stepped, func(int, *Node) error { return nil }); err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}
	}, func(int) func() { return func() { cancel() } })

	idx, found := database.GetSchema().GetCompositeIndex("doc_item")
	require.True(t, found)
	idx.mu.Lock() // a walk would wait here
	defer idx.mu.Unlock()
	limited, end := context.WithTimeout(t.Context(), 20*time.Second)
	defer end()
	require.ErrorIs(t, database.ReadNodeSelection(WithReadMemory(limited, func(int64) error { return refused }),
		NodeSelection{IDs: ids, Properties: []string{"item"}, ValuesOnly: true}, func(int, *Node) error { t.Error("visited"); return nil }), refused)
}

// Walks that help nothing end after a tenth of what the records cost, however large the indexes are; one
// that is unlucky does not waste the work of another.
func TestUselessIndexWalksEndEarly(t *testing.T) {
	_, database, ids := textIndex(t, 60_000)
	schema := database.GetSchema()
	index := func(name string, property int) indexOfProperty {
		idx, found := schema.GetCompositeIndex(name)
		require.True(t, found)
		return indexOfProperty{idx, property}
	}
	wanted := make([]NodeID, 2000)
	records := make([]selectedNodeRecord, len(wanted))
	for position := range records {
		records[position].position = position
	}
	for name, useful := range map[string]bool{"no hit in the indexes": false, "every hit": true} {
		for position := range wanted {
			if wanted[position] = NodeID(fmt.Sprintf("docs:x%d", position)); useful {
				wanted[position] = "docs:" + ids[position]
			}
		}
		for _, indexes := range [][]indexOfProperty{{index("doc_item", 0)}, {index("doc_item", 0), index("doc_kind", 1)}} {
			properties := len(indexes)
			found, err := walkIndexes(t.Context(), indexes, properties, wanted, records)
			require.NoError(t, err)
			if !useful {
				require.Zero(t, found.saved, name)
			}
			lost := found.passed - indexEntriesPerRecord*found.saved
			require.LessOrEqual(t, lost, indexEntriesPerRecord*len(records)/10+2*properties*indexWalkPortion, name)
		}
	}
	// As many hits as half of the nodes: then it pays, and nothing is left to the records.
	wanted = make([]NodeID, 30_000)
	records = make([]selectedNodeRecord, len(wanted))
	for position := range wanted {
		wanted[position], records[position].position = "docs:"+ids[2*position], position
	}
	found, err := walkIndexes(t.Context(), []indexOfProperty{index("doc_item", 0), index("doc_kind", 1)}, 2, wanted, records)
	require.NoError(t, err)
	require.Equal(t, len(wanted), found.saved)
}
