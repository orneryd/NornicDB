package cypher

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedUnusedDomainKeepsOriginalValidator(t *testing.T) {
	for _, tc := range []struct{ name, projection string }{
		{"unused numeric", "count(n)"},
		{"unsupported string", "max(n.name)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			seed := []string{"CREATE (:Doc {id:'n',x:0}), (:Doc {id:'m',copy:-1}), (:Doc {id:'key-b',taken:0})"}
			if tc.name == "unsupported string" {
				seed = append(seed, "CREATE (:Counted {score:20,name:'kept'})")
			}
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, seed)
			const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
			for _, query := range []string{held, "CREATE (:Counted {score:5,name:'new'})", "COMMIT"} {
				_, err := peer.Execute(ctx, query, nil)
				require.NoError(t, err)
			}
			_, err := writer.Execute(ctx, held, nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, "MATCH (n:Counted) WHERE n.score>10 WITH "+tc.projection+" AS unused MATCH (m:Doc {id:'m'}) SET m.copy=7", nil)
			// No derived value was consumed. Preserve the existing population guard
			// rather than treating an unused projection as a certified write input.
			require.ErrorIs(t, err, storage.ErrConflict)
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			require.Error(t, commitErr)
			result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(-1)}}, result.Rows)
		})
	}
}

func TestMutationDerivedDomainPreservesEarlierDirectCommitGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n',x:0}), (:Doc {id:'m',copy:-1}), (:Doc {id:'key-b',taken:0}), (:Counted {score:15})",
	})
	// The direct no-op still consumes the native property. Its COMMIT guard is
	// independent of the later complete-domain certificate.
	_, err := writer.Execute(ctx, "MATCH (n:Counted) MATCH (m:Doc {id:'m'}) SET m.copy=n.score-n.score", nil)
	require.NoError(t, err)
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	for _, query := range []string{held, "MATCH (n:Counted) SET n.score=16", "COMMIT"} {
		_, err = peer.Execute(ctx, query, nil)
		require.NoError(t, err)
	}
	_, err = writer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH (n:Counted) WHERE n.score>10 WITH count(n) AS total MATCH (m:Doc {id:'m'}) SET m.copy=total", nil)
	require.NoError(t, err, "direct native conflict remains COMMIT-timed")
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.ErrorIs(t, err, storage.ErrConflict)
	result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(-1)}}, result.Rows)
}

func TestMutationDerivedDomainKeepsOriginalCandidateError(t *testing.T) {
	original := fmt.Errorf("original population decision: %w", storage.ErrConflict)
	domain := &mutationDerivedDomain{legacy: original}
	require.Same(t, original, domain.restore())
	require.Same(t, original, domain.restore())
	require.ErrorIs(t, domain.restore(), storage.ErrConflict)
}

func TestMutationDerivedDomainDoesNotParkUnrelatedConflicts(t *testing.T) {
	for _, failure := range []error{storage.ErrConflict, fmt.Errorf("reader: %w", storage.ErrConflict), errors.Join(storage.ErrConflict, context.Canceled), context.Canceled, errors.New("reader I/O failure")} {
		// No source/session exists: touching pending Native for one of these
		// failures would panic instead of preserving the original error identity.
		domain := &mutationDerivedDomain{}
		require.Same(t, failure, domain.capture(t.Context(), failure))
		require.Nil(t, domain.legacy)
	}
}
