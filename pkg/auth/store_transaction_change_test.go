package auth

import (
	"context"
	"errors"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txphase"
	"github.com/stretchr/testify/require"
)

type administrationCounter struct{ changes int }

func (c *administrationCounter) ObserveAdministration() { c.changes++ }

// A store transaction reports what it has committed, and nothing else.
func TestStoreTransactionReportsAcceptedChangesOnly(t *testing.T) {
	refused := errors.New("refused")
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "system")
	create := func(id storage.NodeID) func(context.Context, storage.Engine) error {
		return func(ctx context.Context, view storage.Engine) error {
			_, err := view.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"Example"}})
			return err
		}
	}
	for name, run := range map[string]func(context.Context, storage.Engine, func(storage.Engine) error) error{
		"ordinary": WithStoreTransaction, "fine-grained": withFineGrainedStoreTransaction,
	} {
		for _, tc := range []struct {
			name    string
			mutate  func(context.Context, storage.Engine) error
			err     error
			changes int
		}{
			{name: "nothing to do", mutate: func(context.Context, storage.Engine) error { return nil }},
			{name: "a change", mutate: create(storage.NodeID(name)), changes: 1},
			{name: "the same again", mutate: func(ctx context.Context, view storage.Engine) error {
				node, err := view.GetNode(ctx, storage.NodeID(name))
				if err != nil {
					return err
				}
				return view.UpdateNode(ctx, storage.NodeUpdateRequest{Before: node, After: storage.CopyNode(node)})
			}},
			{name: "a deletion that finds nothing", mutate: func(ctx context.Context, view storage.Engine) error {
				if err := view.DeleteNode(ctx, "missing"); !errors.Is(err, storage.ErrNotFound) {
					return errors.New("the node was there")
				}
				return nil
			}},
			{name: "a duplicate creation that is ignored", mutate: func(ctx context.Context, view storage.Engine) error {
				if create(storage.NodeID(name))(ctx, view) == nil {
					return errors.New("no duplicate")
				}
				return nil
			}},
			{name: "a nested change", changes: 1, mutate: func(ctx context.Context, view storage.Engine) error {
				return run(ctx, view, func(nested storage.Engine) error { return create(storage.NodeID(name+" nested"))(ctx, nested) })
			}},
			{name: "a deletion", changes: 1, mutate: func(ctx context.Context, view storage.Engine) error {
				return view.DeleteNode(ctx, storage.NodeID(name+" nested"))
			}},
			{name: "a change that is rolled back", err: refused, mutate: func(ctx context.Context, view storage.Engine) error {
				return errors.Join(create("rolled back")(ctx, view), refused)
			}},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				counter := &administrationCounter{}
				ctx := context.WithValue(t.Context(), txphase.AdministrationKey{}, counter)
				err := run(ctx, engine, func(view storage.Engine) error { return tc.mutate(ctx, view) })
				require.ErrorIs(t, err, tc.err)
				require.Equal(t, tc.changes, counter.changes)
			})
		}
	}
}

// The view of a mutation is a storage engine like the others around a store.
func TestAccountedStorePassesOnWhatItWraps(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "system")
	view := &accountedStore{Engine: engine}
	created := 0
	require.NoError(t, storage.SubscribeEvents(view, storage.EventHandlers{NodeCreated: func(*storage.Node) { created++ }}))
	_, err := view.CreateNode(t.Context(), &storage.Node{ID: "example", Labels: []string{"Example"}})
	require.NoError(t, err)
	require.Equal(t, 1, created)
	require.Equal(t, storage.UnwrapEngine(engine), storage.UnwrapEngine(view))
	require.Equal(t, "system", view.Namespace())
}

func TestCreatedRoleIsReportedOnce(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "system")
	roles := NewRoleStore(engine)
	// The first role of a store also makes its database access explicit, once.
	require.NoError(t, roles.CreateRole(t.Context(), "first"))
	for _, tc := range []struct {
		name    string
		changes int
	}{{"example", 1}, {"example", 0}, {"other", 1}} {
		counter := &administrationCounter{}
		err := roles.CreateRole(context.WithValue(t.Context(), txphase.AdministrationKey{}, counter), tc.name)
		if tc.changes == 0 {
			require.ErrorIs(t, err, ErrRoleExists)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, tc.changes, counter.changes, tc.name)
	}
}
