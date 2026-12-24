package cypher

import (
	"context"
	"testing"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A write target carried through a direct WITH alias is the same entity
// admission: waiting writers must refresh that entity under its write lock and
// commit on top of the waited-for writer, for node and relationship REMOVE as
// for SET. The alias changes only the binding name, not the admission or the
// current image under the lock.
func TestMutationSourceAliasedWriteTargetWaitApplies(t *testing.T) {
	store, setup := newMergeRaceStore(t)
	waits := runtimeFixtureOwner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
	ctx := context.Background()
	for _, form := range []struct {
		name, seed, hold, write, check string
		want                           []interface{}
	}{
		{
			name:  "node_remove",
			seed:  "CREATE (:Doc:Old {id: $k, gone: 1, a: 0})-[:HAS {gone: 1, a: 0}]->(:Part)",
			hold:  "MATCH (n:Doc {id: $k}) SET n.a = 1",
			write: "MATCH (n:Doc {id: $k}) WITH n AS m REMOVE m.gone, m:Old",
			check: "MATCH (n:Doc {id: $k}) RETURN n.a, n.gone, labels(n)",
			want:  []interface{}{int64(1), nil, []interface{}{"Doc"}},
		},
		{
			name:  "edge_remove",
			seed:  "CREATE (:Doc:Old {id: $k, gone: 1, a: 0})-[:HAS {gone: 1, a: 0}]->(:Part)",
			hold:  "MATCH (:Doc {id: $k})-[r:HAS]->() SET r.a = 1",
			write: "MATCH (d:Doc {id: $k})-[r:HAS]->() WHERE r.gone = 1 WITH r AS rel REMOVE rel.gone",
			check: "MATCH (:Doc {id: $k})-[r:HAS]->() RETURN r.a, r.gone",
			want:  []interface{}{int64(1), nil},
		},
		{
			name:  "node_delete",
			seed:  "CREATE (:Doc:Old {id: $k, gone: 1, a: 0})-[:HAS {gone: 1, a: 0}]->(:Part)",
			hold:  "MATCH (n:Doc {id: $k}) SET n.a = 1",
			write: "MATCH (n:Doc {id: $k}) WITH n AS m DETACH DELETE m",
			check: "MATCH (n:Doc {id: $k}) RETURN count(n)",
			want:  []interface{}{int64(0)},
		},
		{
			name:  "edge_delete",
			seed:  "CREATE (:Doc:Old {id: $k, gone: 1, a: 0})-[:HAS {gone: 1, a: 0}]->(:Part)",
			hold:  "MATCH (:Doc {id: $k})-[r:HAS]->() SET r.a = 1",
			write: "MATCH (d:Doc {id: $k})-[r:HAS]->() WHERE r.gone = 1 WITH r AS rel DELETE rel",
			check: "MATCH (:Doc {id: $k})-[r:HAS]->() RETURN count(r)",
			want:  []interface{}{int64(0)},
		},
	} {
		for _, explicit := range []bool{false, true} {
			key := form.name + map[bool]string{false: " auto", true: " explicit"}[explicit]
			t.Run(key, func(t *testing.T) {
				params := map[string]interface{}{"k": key}
				_, err := setup.Execute(ctx, form.seed, params)
				require.NoError(t, err)
				drainMergeKeyWaits(waits)

				first := NewStorageExecutor(store)
				_, err = first.Execute(ctx, "BEGIN", nil)
				require.NoError(t, err)
				t.Cleanup(func() { _, _ = first.Execute(context.Background(), "ROLLBACK", nil) })
				_, err = first.Execute(ctx, form.hold, params)
				require.NoError(t, err)

				done := make(chan error, 1)
				go func() {
					done <- runMergeStatement(ctx, store, explicit, form.write, params)
				}()
				secondErr := awaitSecondWriterWaits(t, waits, done, func() error {
					_, err := first.Execute(ctx, "COMMIT", nil)
					return err
				}, key)
				require.NoError(t, secondErr, key)
				result, err := setup.Execute(ctx, form.check, params)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{form.want}, result.Rows, key)
			})
		}
	}
}

// A peer-created target discovered under the same statement's write lock is
// current for the aliased mutation too, both for SET and REMOVE. COMMIT must
// accept the current locked target and the peer's committed node must remain.
func TestMutationSourceAliasedPeerCreatedTargetCommitsCurrent(t *testing.T) {
	for _, scenario := range []struct {
		name, query, verify string
		wantVerify          []interface{}
	}{
		{
			name:       "alias_remove",
			query:      "MATCH (n:Entry {key: 'p'}) WITH n AS m REMOVE m.seen RETURN count(m)",
			verify:     "MATCH (n:Entry {key: 'p'}) RETURN count(n), n.seen, n.kind",
			wantVerify: []interface{}{int64(1), nil, "wanted"},
		},
		{
			name:       "alias_remove_where",
			query:      "MATCH (n:Entry) WHERE n.key = 'p' WITH n AS m REMOVE m.seen RETURN count(m)",
			verify:     "MATCH (n:Entry {key: 'p'}) RETURN count(n), n.seen, n.kind",
			wantVerify: []interface{}{int64(1), nil, "wanted"},
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "peer_alias_remove")
			writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			_, err := writer.Execute(t.Context(), "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
			_, err = writer.Execute(t.Context(), "MATCH (n:Entry) RETURN count(n)", nil)
			require.NoError(t, err)
			_, err = peer.Execute(t.Context(), "CREATE (:Entry {key:'p', kind:'wanted'})", nil)
			require.NoError(t, err)
			before, err := writer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, before.Rows, "ordinary reads keep the transaction snapshot")
			result, err := writer.Execute(t.Context(), scenario.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err)
			verified, err := peer.Execute(t.Context(), scenario.verify, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{scenario.wantVerify}, verified.Rows)
		})
	}
}

// A direct WITH alias retains the admission that bound the entity: when the
// committed image no longer satisfies the admitted pattern or predicate, the
// stale row is dropped before the mutation and COMMIT succeeds without writing
// the stale target.
func TestMutationSourceAliasedStaleAdmissionDroppedOnRefresh(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, seed, pin, peer, write, verify string
		wantVerify                           []interface{}
	}{
		{
			name:       "node_inline_pattern",
			seed:       "CREATE (:Entry {key:'p'})",
			pin:        "MATCH (n:Entry {key:'p'}) RETURN count(n)",
			peer:       "MATCH (n:Entry {key:'p'}) SET n.key = 'q'",
			write:      "MATCH (n:Entry {key:'p'}) WITH n AS m SET m.seen = true RETURN count(m)",
			verify:     "MATCH (n:Entry {key:'q'}) RETURN count(n), n.seen",
			wantVerify: []interface{}{int64(1), nil},
		},
		{
			name:       "node_where_predicate",
			seed:       "CREATE (:Entry {key:'p'})",
			pin:        "MATCH (n:Entry {key:'p'}) RETURN count(n)",
			peer:       "MATCH (n:Entry {key:'p'}) SET n.key = 'q'",
			write:      "MATCH (n:Entry) WHERE n.key = 'p' WITH n AS m SET m.seen = true RETURN count(m)",
			verify:     "MATCH (n:Entry {key:'q'}) RETURN count(n), n.seen",
			wantVerify: []interface{}{int64(1), nil},
		},
		{
			name:       "edge_where_predicate",
			seed:       "CREATE (:Doc {id:'k'})-[:HAS {gone: 1}]->(:Part)",
			pin:        "MATCH (:Doc {id:'k'})-[r:HAS]->() RETURN r.gone",
			peer:       "MATCH (:Doc {id:'k'})-[r:HAS]->() SET r.gone = 0",
			write:      "MATCH (d:Doc {id:'k'})-[r:HAS]->() WHERE r.gone = 1 WITH r AS rel SET rel.seen = true RETURN count(rel)",
			verify:     "MATCH (:Doc {id:'k'})-[r:HAS]->() RETURN r.gone, r.seen",
			wantVerify: []interface{}{int64(0), nil},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "alias_stale_admit")
			setup := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			_, err := setup.Execute(ctx, tc.seed, nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
			_, err = writer.Execute(ctx, tc.pin, nil)
			require.NoError(t, err)
			_, err = peer.Execute(ctx, tc.peer, nil)
			require.NoError(t, err)
			result, err := writer.Execute(ctx, tc.write, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows, "a refreshed image that fails the aliased admission drops the row")
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "dropping the stale row leaves no mutation source to conflict")
			verified, err := setup.Execute(ctx, tc.verify, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{tc.wantVerify}, verified.Rows)
		})
	}
}
