package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// New locked write targets are admitted; changed existing target membership
// retains the original refusal contract.
func TestMutationPlainSetEqualityTargetMembershipContract(t *testing.T) {
	for _, change := range []struct{ name, query string }{
		{"new_key", "CREATE (:Doc{id:'wanted',x:0})"},
		{"key_transfer", "MATCH(a:Doc{id:'wanted'}),(b:Doc{id:'other'}) SET a.id='away',b.id='wanted'"},
		{"delete_recreate", "MATCH(a:Doc{id:'wanted'}) DELETE a CREATE (:Doc{id:'wanted',x:0})"},
	} {
		t.Run(change.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			seed := []string{"CREATE (:Doc{id:'n',x:0}),(:Doc{id:'key-b',taken:0}),(:Doc{id:'other',x:0})"}
			if change.name != "new_key" {
				seed = append(seed, "CREATE (:Doc{id:'wanted',x:0})")
			}
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, seed)
			const held = "MERGE(k:Doc{id:'key-b'}) SET k.taken=coalesce(k.taken,0)+1"
			_, err := peer.Execute(ctx, held, nil)
			require.NoError(t, err)
			_, err = peer.Execute(ctx, change.query, nil)
			require.NoError(t, err)
			_, err = peer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, held, nil)
			require.NoError(t, err)
			result, actionErr := writer.Execute(ctx, "MATCH(n:Doc{id:'wanted'}) SET n.x=n.x+1 RETURN n.x", nil)
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			durable, readErr := setup.Execute(ctx, "MATCH(n:Doc{id:'wanted'}),(k:Doc{id:'key-b'}) RETURN n.x,k.taken", nil)
			t.Logf("change=%s result=%v action=%v commit=%v durable=%v read=%v", change.name, result, actionErr, commitErr, durable, readErr)
			if change.name == "new_key" {
				// The peer-created node is this statement's actual locked write
				// target, not a scalar read dependency of another target.
				require.NoError(t, actionErr)
				require.NoError(t, commitErr)
				require.NoError(t, readErr)
				require.Equal(t, [][]any{{int64(1)}}, result.Rows)
				require.Equal(t, [][]any{{int64(1), int64(2)}}, durable.Rows)
				return
			}
			require.ErrorIs(t, actionErr, storage.ErrConflict, "complete candidate union must retain changed membership")
			require.Error(t, commitErr, "ignored action refusal cannot publish the holder update")
			require.NoError(t, readErr)
			require.Equal(t, [][]any{{int64(0), int64(1)}}, durable.Rows)
		})
	}
}

func TestMutationPlainSetEqualityKeepsLatestAndOwnTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc{id:'n',x:0}),(:Doc{id:'key-b',taken:0})"})
	_, err := peer.Execute(ctx, "MATCH(n:Doc{id:'n'}) SET n.x=1", nil)
	require.NoError(t, err)
	_, err = peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MERGE(n:Doc{id:'n'}) SET n.x=n.x+1", nil)
	require.NoError(t, err)
	result, actionErr := writer.Execute(ctx, "MATCH(n:Doc{id:'n'}) SET n.x=n.x+1 RETURN n.x", nil)
	_, commitErr := writer.Execute(ctx, "COMMIT", nil)
	durable, readErr := setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.x", nil)
	t.Logf("result=%v action=%v commit=%v durable=%v read=%v", result, actionErr, commitErr, durable, readErr)
	require.NoError(t, actionErr)
	require.NoError(t, commitErr)
	require.NoError(t, readErr)
	require.Equal(t, [][]any{{int64(3)}}, result.Rows)
	require.Equal(t, [][]any{{int64(3)}}, durable.Rows)
}

func TestMutationPlainSetEqualityPreservesDirectCommitGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc{id:'n',x:0}),(:Doc{id:'source',x:7}),(:Doc{id:'m',copy:-1}),(:Doc{id:'key-b',taken:0})"})
	const held = "MERGE(k:Doc{id:'key-b'}) SET k.taken=coalesce(k.taken,0)+1"
	_, err := peer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, err = peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, actionErr := writer.Execute(ctx, "MATCH(s:Doc{id:'source'}) WITH s.x AS value MATCH(m:Doc{id:'m'}) SET m.copy=value", nil)
	require.NoError(t, actionErr)
	_, err = setup.Execute(ctx, "MATCH(s:Doc{id:'source'}) SET s.x=8", nil)
	require.NoError(t, err)
	_, commitErr := writer.Execute(ctx, "COMMIT", nil)
	durable, readErr := setup.Execute(ctx, "MATCH(s:Doc{id:'source'}),(m:Doc{id:'m'}),(k:Doc{id:'key-b'}) RETURN s.x,m.copy,k.taken", nil)
	t.Logf("action=%v commit=%v durable=%v read=%v", actionErr, commitErr, durable, readErr)
	require.ErrorIs(t, commitErr, storage.ErrConflict)
	require.NoError(t, readErr)
	require.Equal(t, [][]any{{int64(8), int64(-1), int64(1)}}, durable.Rows)
}

// A policy needs full images even when the syntactic target has an indexed key.
// The actual population-reader witness proves this remains the general route.
func TestMutationPlainSetEqualityKeepsProtectedPopulationPath(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc{id:'n',x:0,tenant:'blue'}),(:Doc{id:'noise',x:0,tenant:'red'}),(:Doc{id:'key-b',taken:0,tenant:'blue'})"})
	const held = "MERGE(k:Doc{id:'key-b'}) SET k.taken=coalesce(k.taken,0)+1"
	_, err := peer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, err = peer.Execute(ctx, "MATCH(n:Doc{id:'noise'}) SET n.x=1", nil)
	require.NoError(t, err)
	_, err = peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, held, nil)
	require.NoError(t, err)
	restricted := rightsContext(t, ctx, auth.FineGrainedEntitlement{ID: "hide-red", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Predicate: &auth.FineGrainedPredicate{Property: "tenant", Operator: "=", Value: "red"}}})
	probe := &mutationPopulationWorkContext{Context: restricted}
	result, actionErr := writer.Execute(probe, "MATCH(n:Doc{id:'n'}) SET n.x=n.x+1 RETURN n.x", nil)
	_, commitErr := writer.Execute(restricted, "COMMIT", nil)
	durable, readErr := setup.Execute(ctx, "MATCH(n:Doc{id:'n'}),(k:Doc{id:'key-b'}),(noise:Doc{id:'noise'}) RETURN n.x,k.taken,noise.x", nil)
	t.Logf("images=%d result=%v action=%v commit=%v durable=%v read=%v", probe.imageEntries.Load(), result, actionErr, commitErr, durable, readErr)
	require.NoError(t, actionErr)
	require.NoError(t, commitErr)
	require.NoError(t, readErr)
	require.Positive(t, probe.imageEntries.Load(), "policy-backed candidate checks must not use the equality narrowing")
	require.Equal(t, [][]any{{int64(1)}}, result.Rows)
	require.Equal(t, [][]any{{int64(1), int64(2), int64(1)}}, durable.Rows)
}

// A new key consumed by COUNT is a read dependency of the existing write
// target. It must not be promoted to current merely because that target locks.
func TestMutationPlainSetEqualityNewKeyDerivedCountRefuses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc{id:'n',x:0}),(:Doc{id:'key-b',taken:0})"})
	const held = "MERGE(k:Doc{id:'key-b'}) SET k.taken=coalesce(k.taken,0)+1"
	for _, query := range []string{held, "CREATE (:Doc{id:'wanted',x:0})", "COMMIT"} {
		_, err := peer.Execute(ctx, query, nil)
		require.NoError(t, err)
	}
	pinned, err := writer.Execute(ctx, "MATCH(s:Doc{id:'wanted'}) RETURN count(s)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(0)}}, pinned.Rows)
	fresh, err := setup.Execute(ctx, "MATCH(s:Doc{id:'wanted'}) RETURN count(s)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, fresh.Rows)
	_, err = writer.Execute(ctx, held, nil)
	require.NoError(t, err)
	result, actionErr := writer.Execute(ctx, "MATCH(s:Doc{id:'wanted'}) WITH count(s) AS total MATCH(n:Doc{id:'n'}) SET n.x=total RETURN n.x", nil)
	_, commitErr := writer.Execute(ctx, "COMMIT", nil)
	durable, readErr := setup.Execute(ctx, "MATCH(n:Doc{id:'n'}),(k:Doc{id:'key-b'}),(s:Doc{id:'wanted'}) RETURN n.x,k.taken,s.x", nil)
	t.Logf("pinned=%v fresh=%v result=%v action=%v commit=%v durable=%v read=%v", pinned, fresh, result, actionErr, commitErr, durable, readErr)
	require.ErrorIs(t, actionErr, storage.ErrConflict, "changed derived count cannot silently publish pinned zero")
	require.Error(t, commitErr, "ignoring certification refusal must not publish the holder update")
	require.NoError(t, readErr)
	require.Equal(t, [][]any{{int64(0), int64(1), int64(0)}}, durable.Rows)
}
