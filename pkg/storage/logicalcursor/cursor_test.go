package logicalcursor

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

var scope = Scope{"trial", "bike/state", "v1", "reader"}

func permit(_ context.Context, b Scope, _ *storage.Edge) bool { return b == scope }
func store(t *testing.T) *storage.NamespacedEngine {
	t.Helper()
	b, err := storage.NewBadgerEngine(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	n := storage.NewNamespacedEngine(b, scope.Database)
	_, err = n.CreateNode(t.Context(), &storage.Node{ID: "base", Labels: []string{"Source"}})
	require.NoError(t, err)
	return n
}
func body(id storage.EdgeID, tick int64, text string) *storage.Edge {
	return &storage.Edge{ID: id, StartNode: "base", EndNode: "base", Type: "REPORT", Properties: map[string]any{"content": text, "recorded": tick}}
}

func setup(t *testing.T, ns *storage.NamespacedEngine, items []Receipt, rows ...*storage.Edge) *Ledger {
	t.Helper()
	ledger, err := Seal(scope, items)
	require.NoError(t, err)
	start, end := Markers(scope)
	first, last := body(start, 0, ""), body(end, 0, "")
	first.Type = "START"
	last.Type = "END"
	require.NoError(t, ns.BulkCreateEdges(t.Context(), append([]*storage.Edge{first, last}, rows...)))
	prev := start
	for _, row := range append(rows, last) {
		require.NoError(t, ns.CreateEdge(t.Context(), Link(scope, prev, row.ID)))
		prev = row.ID
	}
	return ledger
}
func open(t *testing.T, db *storage.NamespacedEngine, l *Ledger, cut int64, auth Authorize) *Cursor {
	t.Helper()
	c, err := Open(t.Context(), db, scope, l, cut, auth)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}
func step(t *testing.T, c *Cursor, want storage.EdgeID) {
	t.Helper()
	row, status, err := c.Next(t.Context())
	require.NoError(t, err)
	if want == "" {
		require.Equal(t, Complete, status)
		require.Nil(t, row)
		return
	}
	require.Equal(t, More, status)
	require.Equal(t, want, row.ID)
}
func rejected(t *testing.T, c *Cursor) {
	t.Helper()
	for range 2 {
		row, status, err := c.Next(t.Context())
		require.ErrorIs(t, err, ErrIncomplete)
		require.Nil(t, row)
		require.Equal(t, Incomplete, status)
	}
}

func TestInclusiveConflictAndFuture(t *testing.T) {
	ns := store(t)
	list := []Receipt{Admit("a", 3, "fixed"), Admit("b", 3, "broken"), Admit("c", 4, "correction")}
	l := setup(t, ns, list, body("a", 3, "fixed"), body("b", 3, "broken"), body("c", 4, "correction"))
	list[1] = Receipt{}
	c := open(t, ns, l, 3, func(ctx context.Context, s Scope, e *storage.Edge) bool { return permit(ctx, s, e) && e.ID != "c" })
	step(t, c, "a")
	step(t, c, "b")
	step(t, c, "")
	rejected(t, c)
	c = open(t, ns, l, 2, permit)
	step(t, c, "")
	c = open(t, ns, l, 4, permit)
	step(t, c, "a")
	step(t, c, "b")
	step(t, c, "c")
	step(t, c, "")
}
func TestMissingAndMutated(t *testing.T) {
	for _, fault := range []string{"skip", "premature", "body", "tick", "denial", "gap", "revoked", "loop"} {
		t.Run(fault, func(t *testing.T) {
			ns := store(t)
			rows := []*storage.Edge{body("a", 1, "ok"), body("b", 2, "late"), body("c", 3, "other")}
			list := []Receipt{Admit("a", 1, "ok"), Admit("b", 2, "late"), Admit("c", 3, "other")}
			switch fault {
			case "skip":
				rows = []*storage.Edge{rows[0], rows[2]}
			case "premature":
				rows = rows[:1]
			case "body":
				rows[1].Properties["content"] = "different"
			case "tick":
				rows[1].Properties["recorded"] = int64(1)
			}
			l := setup(t, ns, list, rows...)
			if fault == "gap" || fault == "loop" {
				require.NoError(t, ns.DeleteEdge(t.Context(), Link(scope, "a", "b").ID))
				if fault == "loop" {
					require.NoError(t, ns.CreateEdge(t.Context(), Link(scope, "a", "a")))
				}
			}
			allowed := true
			c := open(t, ns, l, 3, func(_ context.Context, _ Scope, e *storage.Edge) bool {
				return allowed && !(fault == "denial" && e.ID == "b")
			})
			step(t, c, "a")
			allowed = fault != "revoked"
			rejected(t, c)
		})
	}
}

func TestLateArrivalAndScope(t *testing.T) {
	ns := store(t)
	l := setup(t, ns, []Receipt{Admit("a", 1, "open")}, body("a", 1, "open"))
	before := open(t, ns, l, 10, permit)
	step(t, before, "a")
	_, end := Markers(scope)
	ctx := t.Context()
	require.NoError(t, ns.CreateEdge(ctx, body("b", 2, "closed")))
	require.NoError(t, ns.CreateEdge(ctx, Link(scope, "b", end)))
	require.NoError(t, ns.DeleteEdge(ctx, Link(scope, "a", end).ID))
	require.NoError(t, ns.CreateEdge(ctx, Link(scope, "a", "b")))
	step(t, before, "")
	stale := open(t, ns, l, 10, permit)
	step(t, stale, "a")
	rejected(t, stale)
	fresh, err := Seal(scope, []Receipt{Admit("a", 1, "open"), Admit("b", 2, "closed")})
	require.NoError(t, err)
	after := open(t, ns, fresh, 10, permit)
	step(t, after, "a")
	step(t, after, "b")
	step(t, after, "")
	for _, f := range []func(*Scope){func(s *Scope) { s.Principal = "other" }, func(s *Scope) { s.Stream = "other" }, func(s *Scope) { s.Database = "other" }, func(s *Scope) { s.Revision = "other" }} {
		changed := scope
		f(&changed)
		_, err = Open(ctx, ns, changed, l, 10, permit)
		require.ErrorIs(t, err, ErrIncomplete)
	}
}

type opaqueStorage struct{ storage.Engine }

func TestSealAndLifecycle(t *testing.T) {
	a, b := Admit("a", 1, "a"), Admit("b", 1, "b")
	for _, rows := range [][]Receipt{{a, a}, {b, a}, {Admit("c", 2, "x"), b}, {{}}, {{ID: "lc/reserved"}}} {
		_, err := Seal(scope, rows)
		require.ErrorIs(t, err, ErrIncomplete)
	}
	_, err := Seal(Scope{}, nil)
	require.ErrorIs(t, err, ErrIncomplete)
	ns := store(t)
	l := setup(t, ns, nil)
	step(t, open(t, ns, l, 0, permit), "")
	_, err = Open(t.Context(), ns, scope, l, 0, nil)
	require.ErrorIs(t, err, ErrIncomplete)
	_, err = Open(t.Context(), ns, scope, l, 0, func(context.Context, Scope, *storage.Edge) bool { return false })
	require.ErrorIs(t, err, ErrIncomplete)
	c := open(t, ns, l, 0, permit)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, status, err := c.Next(ctx)
	require.True(t, errors.Is(err, context.Canceled))
	require.Equal(t, Incomplete, status)
	rejected(t, c)
	m := storage.NewMemoryEngine()
	defer m.Close()
	_, err = Open(t.Context(), storage.NewNamespacedEngine(m, "trial"), scope, l, 0, permit)
	require.ErrorIs(t, err, storage.ErrNotFound)
	_, err = Open(t.Context(), storage.NewNamespacedEngine(opaqueStorage{m}, "trial"), scope, l, 0, permit)
	require.ErrorIs(t, err, storage.ErrReadSnapshotUnsupported)
}

func TestBoundaryDoesNotLoadAnExtraReport(t *testing.T) {
	ns := store(t)
	l := setup(t, ns, []Receipt{Admit("a", 1, "first"), Admit("b", 1, "second")}, body("a", 1, "first"), body("b", 1, "second"))
	loaded := 0
	c := open(t, ns, l, 1, func(_ context.Context, _ Scope, e *storage.Edge) bool {
		if e.Type == "REPORT" {
			loaded++
		}
		return true
	})
	step(t, c, "a")
	state, err := c.Check(t.Context())
	require.NoError(t, err)
	require.Equal(t, More, state)
	require.Equal(t, 1, loaded)
	step(t, c, "b")
	state, err = c.Check(t.Context())
	require.NoError(t, err)
	require.Equal(t, Complete, state)
	require.Equal(t, 2, loaded)
	rejected(t, c)
}
