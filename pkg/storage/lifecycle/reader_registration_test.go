package lifecycle

import (
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestReaderRegistrationOwnsOnlyItsPin(t *testing.T) {
	reg := NewReaderRegistry()
	first := storage.SnapshotReaderInfo{ReaderID: "session", Namespace: "a", SnapshotVersion: storage.MVCCVersion{CommitSequence: 1}}
	next := first
	next.SnapshotVersion.CommitSequence++
	_, releaseFirst := reg.Register(first)
	id, releaseNext := reg.Register(next)
	require.Equal(t, first.ReaderID, id)
	require.ElementsMatch(t, []storage.SnapshotReaderInfo{first, next}, reg.Snapshot())
	releaseFirst()
	releaseFirst()
	require.Equal(t, []storage.SnapshotReaderInfo{next}, reg.Snapshot())
	releaseNext()
	require.Zero(t, reg.ActiveCount())
}

func TestCompositeReaderProtectsBothNamespaces(t *testing.T) {
	f := newEveryReaderFixture(t)
	a, b := storage.NodeID("dba:item"), storage.NodeID("dbb:item")
	aVersion := f.write(a, 0)
	bVersion := f.write(b, 0)
	require.Equal(t, aVersion.CommitSequence, bVersion.CommitSequence)
	composite := storage.NewCompositeEngine(map[string]storage.Engine{
		"a": storage.NewNamespacedEngine(f.engine, "dba"),
		"b": storage.NewNamespacedEngine(f.engine, "dbb"),
	}, map[string]string{"a": "dba", "b": "dbb"}, map[string]string{"a": "read_write", "b": "read_write"})
	info := storage.SnapshotReaderInfo{ReaderID: "shared", StartTime: time.Now(), SnapshotVersion: bVersion}
	release, err := composite.RegisterSnapshotReader(info)
	require.NoError(t, err)
	t.Cleanup(release)
	pinA, pinB := info, info
	pinA.Namespace, pinB.Namespace = "dba", "dbb"
	require.ElementsMatch(t, []storage.SnapshotReaderInfo{pinA, pinB}, f.manager.ReaderRegistry().Snapshot())
	for i := 1; i <= 4; i++ {
		f.write(a, i)
		f.write(b, i)
	}
	f.prune()
	f.requireVisible(a, aVersion, 0)
	f.requireVisible(b, bVersion, 0)
	release()
	require.Zero(t, f.manager.ReaderRegistry().ActiveCount())
	require.Positive(t, f.prune())
}

func TestMergeRepinProtectsRefreshedSnapshot(t *testing.T) {
	f := newEveryReaderFixture(t)
	ctx := t.Context()
	schema := f.engine.GetSchemaForNamespace("dba")
	require.NoError(t, schema.AddConstraint(storage.Constraint{Name: "u_k", Type: storage.ConstraintUnique, Label: "U", Properties: []string{"k"}}))
	require.NoError(t, storage.RefreshUniqueConstraintValuesForEngine(ctx, storage.NewNamespacedEngine(f.engine, "dba"), schema))
	f.write("dba:other", 0)
	tx, err := f.engine.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("dba"))
	reg := f.manager.ReaderRegistry()
	require.EqualValues(t, 1, reg.ActiveCount())
	before := reg.Snapshot()[0]
	_, err = f.engine.CreateNode(ctx, &storage.Node{ID: "dba:new", Labels: []string{"U"}, Properties: map[string]any{"k": int64(1)}})
	require.NoError(t, err)
	require.NoError(t, tx.PrepareMergeKey(ctx, "U", "k", int64(1)))
	head, err := f.engine.GetNodeCurrentHead(ctx, "dba:new")
	require.NoError(t, err)
	require.Greater(t, head.Version.CommitSequence, before.SnapshotVersion.CommitSequence)
	pins := reg.Snapshot()
	require.Len(t, pins, 1)
	require.Equal(t, before.ReaderID, pins[0].ReaderID)
	require.Equal(t, "dba", pins[0].Namespace)
	require.Equal(t, head.Version.CommitSequence, pins[0].SnapshotVersion.CommitSequence)
	for i := 1; i <= 4; i++ {
		f.write("dba:other", i)
	}
	f.prune()
	f.requireVisible("dba:other", pins[0].SnapshotVersion, 0)
	require.NoError(t, tx.Commit())
	require.Zero(t, reg.ActiveCount())
}
