package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
)

// A store can hold two entities with one value under a constraint: an earlier version
// did not see that the values are equal. It opens all the same, and the constraint
// holds for what is written from then on.
func TestAStoreWithASharedValueUnderAConstraintOpens(t *testing.T) {
	moment := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("", 19800))
	for _, constraint := range []Constraint{
		{Name: "c", Type: ConstraintUnique, Label: "Doc", Properties: []string{"k"}},
		{Name: "c", Type: ConstraintUnique, Label: "Doc", Properties: []string{"k", "j"}},
		{Name: "c", Type: ConstraintNodeKey, Label: "Doc", Properties: []string{"k"}},
		{Name: "c", Type: ConstraintUnique, EntityType: ConstraintEntityRelationship, Label: "R", Properties: []string{"k"}},
	} {
		for name, value := range map[string]any{"text": "a", "time": moment} {
			for _, recovery := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s %s %v/%s/recovery %t", constraint.EntityType, constraint.Type, constraint.Properties, name, recovery), func(t *testing.T) {
					t.Cleanup(config.WithWALEnabled())
					ctx := t.Context()
					options := BadgerOptions{DataDir: t.TempDir(), LowMemory: true}
					engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
					require.NoError(t, err)
					defer func() {
						if engine != nil {
							_ = engine.Close()
						}
					}()
					relationship := constraint.EntityType == ConstraintEntityRelationship
					create := func(id string, value any) error {
						if relationship {
							return engine.CreateEdge(ctx, &Edge{ID: EdgeID("test:" + id), Type: "R", StartNode: "test:x", EndNode: "test:y", Properties: map[string]any{"k": value}})
						}
						_, err := engine.CreateNode(ctx, &Node{ID: NodeID("test:" + id), Labels: []string{"Doc"}, Properties: map[string]any{"k": value, "j": int64(1)}})
						return err
					}
					remove := func(id string) error {
						if relationship {
							return engine.DeleteEdge(ctx, EdgeID("test:"+id))
						}
						return engine.DeleteNode(ctx, NodeID("test:"+id))
					}
					for _, id := range []NodeID{"test:x", "test:y"} {
						_, err := engine.CreateNode(ctx, &Node{ID: id})
						require.NoError(t, err)
					}
					require.NoError(t, create("first", value))
					require.NoError(t, create("second", value))
					// The schema's own method does not look at the data.
					schema := engine.GetSchemaForNamespace("test")
					require.NoError(t, schema.AddConstraint(constraint))
					if recovery {
						definition, err := schema.ExportDefinition(ctx)
						require.NoError(t, err)
						definition.PropertyIndexes = append(definition.PropertyIndexes, SchemaPropertyIndexDef{Name: "unrelated", Label: "Other", Properties: []string{"p"}})
						encoded, err := EncodeSchemaDefinition(definition)
						require.NoError(t, err)
						wal, err := NewWAL(t.TempDir(), nil)
						require.NoError(t, err)
						defer wal.Close()
						require.NoError(t, wal.AppendWithDatabase(OpSchemaDefinition, SnapshotSchema{Namespace: "test", Definition: encoded}, "test"))
						_, err = RecoverBufferedCommitsAtOpen(engine, wal)
						require.NoError(t, err)
					}
					require.NoError(t, engine.Close())
					engine, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
					require.NoError(t, err)

					require.Len(t, engine.GetSchemaForNamespace("test").GetAllConstraints(), 1)
					require.Error(t, create("third", value), "two hold the value")
					require.NoError(t, create("another", "b"))
					require.NoError(t, remove("first"))
					require.Error(t, create("third", value), "one still holds it")
					require.NoError(t, remove("second"))
					require.NoError(t, create("third", value), "nobody holds it")
					require.Error(t, create("fourth", value))
				})
			}
		}
	}
}

// Only recovery is let through: a definition that somebody applies is still checked.
func TestADefinitionThatTheDataBreakIsRefused(t *testing.T) {
	engine := newTestMemoryEngine(t)
	view := NewNamespacedEngine(engine, "test")
	for _, id := range []NodeID{"first", "second"} {
		_, err := view.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"k": "a"}})
		require.NoError(t, err)
	}
	for _, kind := range []ConstraintType{ConstraintUnique, ConstraintNodeKey} {
		require.Error(t, view.GetSchema().ReplaceDefinitionDurable(t.Context(), view, &SchemaDefinition{Constraints: []Constraint{{Name: "c", Type: kind, Label: "Doc", Properties: []string{"k"}}}}))
	}
	require.Empty(t, view.GetSchema().GetAllConstraints())
}

// Recovery lets data through that break a constraint, not a kind of constraint that it
// does not know, nor one of these that are incomplete.
func TestRecoveryRefusesAConstraintItCannotApply(t *testing.T) {
	for name, constraint := range map[string]Constraint{
		"unknown kind":                                {Name: "c", Type: "SOME_LATER_KIND", Label: "Doc", Properties: []string{"k"}},
		"unknown kind on a relationship":              {Name: "c", Type: "SOME_LATER_KIND", EntityType: ConstraintEntityRelationship, Label: "R", Properties: []string{"k"}},
		"node key without a property":                 {Name: "c", Type: ConstraintNodeKey, Label: "Doc"},
		"unique without a property on a relationship": {Name: "c", Type: ConstraintUnique, EntityType: ConstraintEntityRelationship, Label: "R"},
		"key without a property on a relationship":    {Name: "c", Type: ConstraintRelationshipKey, EntityType: ConstraintEntityRelationship, Label: "R"},
		"temporal with one property":                  {Name: "c", Type: ConstraintTemporal, Label: "Doc", Properties: []string{"k"}},
		"domain without values":                       {Name: "c", Type: ConstraintDomain, Label: "Doc", Properties: []string{"k"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(config.WithWALEnabled())
			ctx := t.Context()
			engine := createMVCCBadgerEngine(t)
			for _, id := range []NodeID{"test:first", "test:second"} {
				_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"k": "a"}})
				require.NoError(t, err)
			}
			for _, id := range []EdgeID{"test:edge", "test:another"} {
				require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: id, Type: "R", StartNode: "test:first", EndNode: "test:second", Properties: map[string]any{"k": string(id)}}))
			}
			// Beside a constraint that only the data break.
			encoded, err := EncodeSchemaDefinition(&SchemaDefinition{Constraints: []Constraint{{Name: "b", Type: ConstraintNodeKey, Label: "Doc", Properties: []string{"k"}}, constraint}})
			require.NoError(t, err)
			wal, err := NewWAL(t.TempDir(), nil)
			require.NoError(t, err)
			defer wal.Close()
			require.NoError(t, wal.AppendWithDatabase(OpSchemaDefinition, SnapshotSchema{Namespace: "test", Definition: encoded}, "test"))
			_, err = RecoverBufferedCommitsAtOpen(engine, wal)
			require.Error(t, err)
			require.Empty(t, engine.GetSchemaForNamespace("test").GetAllConstraints())
		})
	}
}

// What a store holds can be taken over into another one by its snapshot, also when two
// entities share a value under an accepted constraint.
func TestASnapshotOfAStoreWithASharedValueIsRecovered(t *testing.T) {
	for _, constraint := range []Constraint{
		{Name: "c", Type: ConstraintUnique, Label: "Doc", Properties: []string{"k"}},
		{Name: "c", Type: ConstraintUnique, Label: "Doc", Properties: []string{"k", "j"}},
		{Name: "c", Type: ConstraintNodeKey, Label: "Doc", Properties: []string{"k"}},
		{Name: "c", Type: ConstraintUnique, EntityType: ConstraintEntityRelationship, Label: "R", Properties: []string{"k"}},
	} {
		for _, stream := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s %s %v/stream %t", constraint.EntityType, constraint.Type, constraint.Properties, stream), func(t *testing.T) {
				t.Cleanup(config.WithWALEnabled())
				ctx := t.Context()
				create := func(engine Engine, id string, value any) error {
					if constraint.EntityType == ConstraintEntityRelationship {
						return engine.CreateEdge(ctx, &Edge{ID: EdgeID("test:" + id), Type: "R", StartNode: "test:x", EndNode: "test:y", Properties: map[string]any{"k": value}})
					}
					_, err := engine.CreateNode(ctx, &Node{ID: NodeID("test:" + id), Labels: []string{"Doc"}, Properties: map[string]any{"k": value, "j": int64(1)}})
					return err
				}
				source := createMVCCBadgerEngine(t)
				for _, id := range []NodeID{"test:x", "test:y"} {
					_, err := source.CreateNode(ctx, &Node{ID: id})
					require.NoError(t, err)
				}
				require.NoError(t, create(source, "first", "a"))
				require.NoError(t, create(source, "second", "a"))
				require.NoError(t, source.GetSchemaForNamespace("test").AddConstraint(constraint)) // does not look at the data

				path, dir := filepath.Join(t.TempDir(), "snapshot"), t.TempDir()
				wal, err := NewWAL(dir, nil)
				require.NoError(t, err)
				if stream {
					file, err := os.Create(path)
					require.NoError(t, err)
					require.NoError(t, WriteSnapshot(ctx, source, file, SnapshotOptions{}))
					require.NoError(t, file.Close())
				} else {
					snapshot, err := wal.CreateSnapshot(source)
					require.NoError(t, err)
					require.NoError(t, SaveSnapshot(snapshot, path))
				}
				require.NoError(t, wal.Close())

				destination := createMVCCBadgerEngine(t)
				_, _, err = RecoverIntoEngine(ctx, destination, dir, path)
				require.NoError(t, err)
				require.Len(t, destination.GetSchemaForNamespace("test").GetAllConstraints(), 1)
				require.Error(t, create(destination, "third", "a"), "two hold the value")
				require.NoError(t, create(destination, "another", "b"))
			})
		}
	}
}

// Only two holders of one value pass. Data that break an accepted definition in another way
// refuse it as before, also beside such a pair.
func TestRecoveryRefusesDataThatBreakAConstraintInAnotherWay(t *testing.T) {
	for name, constraint := range map[string]Constraint{
		"a property that must exist":                   {Name: "c", Type: ConstraintExists, Label: "Doc", Properties: []string{"missing"}},
		"a part of a node key":                         {Name: "c", Type: ConstraintNodeKey, Label: "Doc", Properties: []string{"k", "sometimes"}},
		"a value that is not allowed":                  {Name: "c", Type: ConstraintDomain, Label: "Doc", Properties: []string{"k"}, AllowedValues: []interface{}{"z"}},
		"a property that must exist on a relationship": {Name: "c", Type: ConstraintExists, EntityType: ConstraintEntityRelationship, Label: "R", Properties: []string{"missing"}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			engine := createMVCCBadgerEngine(t)
			for id, properties := range map[NodeID]map[string]any{"test:1": {"k": "a", "sometimes": "s"}, "test:2": {"k": "a", "sometimes": "s"}, "test:3": {"k": "b"}} {
				_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Doc"}, Properties: properties})
				require.NoError(t, err)
			}
			require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:edge", Type: "R", StartNode: "test:1", EndNode: "test:2"}))
			encoded, err := EncodeSchemaDefinition(&SchemaDefinition{Constraints: []Constraint{constraint}})
			require.NoError(t, err)
			require.Error(t, restoreSnapshotSchema(ctx, engine, SnapshotSchema{Namespace: "test", Definition: encoded}))
			require.Empty(t, engine.GetSchemaForNamespace("test").GetAllConstraints())
		})
	}
}
