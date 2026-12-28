package cypher

import (
	"context"
	"fmt"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// largeLabelStep is one statement of the transaction under test, or of a peer.
type largeLabelStep struct {
	peer      bool
	statement string
}

// A transaction that has read a label too large to keep behaves as one that has
// read a small label, which it keeps: for its writes to nodes it has read, for
// peers that change the same nodes meanwhile, and for its next read.
func TestTransactionAfterReadingALargeLabel(t *testing.T) {
	const read = "MATCH (n:Item) RETURN n"
	own := func(statement string) largeLabelStep { return largeLabelStep{statement: statement} }
	peer := func(statement string) largeLabelStep { return largeLabelStep{peer: true, statement: statement} }
	const (
		set    = "MATCH (n:Item {k: 3}) SET n.v = 'own' RETURN n.k, n.v, n.w"
		remove = "MATCH (n:Item {k: 3}) REMOVE n.w RETURN n.k, n.v, n.w"
		del    = "MATCH (n:Item {k: 3}) DELETE n"
		merge  = "MERGE (n:Item {k: 3}) ON MATCH SET n.v = 'merged' ON CREATE SET n.v = 'created' RETURN n.k, n.v, n.w"
		all    = "MATCH (n:Item) SET n.v = 'all'"
	)
	conversations := map[string][]largeLabelStep{
		"second read after a peer": {peer("MATCH (n:Item {k: 3}) SET n.v = 'peer'"), peer("MATCH (n:Item {k: 4}) DELETE n"), peer("CREATE (:Item {k: -1, v: 'new'})"),
			own("MATCH (n:Item) WHERE n.k < 6 RETURN n.k AS k, n.v AS v ORDER BY k"), own("MATCH (n:Item) WHERE n.k < 6 WITH n ORDER BY n.k RETURN n.k AS k, n.v AS v"), own("COMMIT")},
		"a taken key":     {own("CREATE (:Item {k: 3})"), own("COMMIT")},
		"a key set twice": {own("MATCH (n:Item {k: 3}) SET n.k = 4"), own("COMMIT")},
	}
	for name, statement := range map[string]string{"SET": set, "REMOVE": remove, "DELETE": del, "MERGE": merge, "SET on all": all} {
		conversations[name] = []largeLabelStep{own(statement), own("COMMIT")}
		conversations[name+", a peer set the node"] = []largeLabelStep{peer("MATCH (n:Item {k: 3}) SET n.v = 'peer'"), own(statement), own("COMMIT")}
		conversations[name+", a peer set another property"] = []largeLabelStep{peer("MATCH (n:Item {k: 3}) SET n.other = 'peer'"), own(statement), own("COMMIT")}
		conversations[name+", a peer deleted the node"] = []largeLabelStep{peer("MATCH (n:Item {k: 3}) DELETE n"), own(statement), own("COMMIT")}
	}
	limited := limitedItemReader(t)

	run := func(t *testing.T, nodes int, writeBehind bool, request *auth.FineGrainedRequest, steps []largeLabelStep) (transcript []string) {
		options := storage.BadgerOptions{DataDir: t.TempDir(), EngineOptions: storage.EngineOptions{LockWait: storage.LockWaitOptions{Timeout: 5 * time.Second}}}
		if writeBehind {
			options.WriteBehind, options.WriteBehindInterval = true, time.Hour
		}
		engine, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(options))
		require.NoError(t, err)
		store := storage.NewNamespacedEngine(engine, "test")
		other, session := NewStorageExecutor(store), NewStorageExecutor(store)
		ctx := t.Context()
		if request != nil {
			ctx = auth.WithFineGrainedRequest(ctx, request)
		}
		for _, statement := range []string{"CREATE CONSTRAINT item_k FOR (n:Item) REQUIRE n.k IS UNIQUE",
			fmt.Sprintf("UNWIND range(0, %d) AS i CREATE (:Item {k: i, v: 'v' + toString(i), w: i * 2, secret: 'hidden'})", nodes-1)} {
			_, err := other.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
		}
		_, err = session.Execute(ctx, "BEGIN", nil)
		require.NoError(t, err)
		result, err := session.Execute(ctx, read, nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, nodes)
		for _, row := range result.Rows {
			_, visible := row[0].(*storage.Node).Properties["secret"]
			require.Equal(t, request == nil, visible)
		}
		say := func(exec *StorageExecutor, ctx context.Context, statement string) string {
			result, err := exec.Execute(ctx, statement, nil)
			if err != nil {
				code, _ := nornicerrors.Neo4jStatus(err)
				return "error " + code
			}
			return fmt.Sprint(result.Rows)
		}
		for _, step := range steps {
			exec, stepCtx := session, ctx
			if step.peer {
				exec, stepCtx = other, t.Context()
			}
			transcript = append(transcript, step.statement+" -> "+say(exec, stepCtx, step.statement))
		}
		transcript = append(transcript, say(other, t.Context(), "MATCH (n:Item) WHERE n.k < 6 RETURN n.k AS k, n.v AS v, n.w AS w, n.other AS other ORDER BY k"))
		return transcript
	}
	for name, steps := range conversations {
		for _, kind := range []string{"", ", write-behind", ", limited user"} {
			t.Run(name+kind, func(t *testing.T) {
				t.Parallel()
				var request *auth.FineGrainedRequest
				if kind == ", limited user" {
					request = limited
				}
				small := run(t, 100, kind == ", write-behind", request, steps)
				large := run(t, 9000, kind == ", write-behind", request, steps)
				require.Equal(t, small, large)
				t.Log(large)
			})
		}
	}
}

// limitedItemReader may read and write items, but not see their property secret.
func limitedItemReader(t *testing.T) *auth.FineGrainedRequest {
	t.Helper()
	node := func(id, action string, properties ...string) auth.FineGrainedEntitlement {
		return auth.FineGrainedEntitlement{ID: id, Action: action, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Item"}, Properties: properties}}
	}
	visible := []string{"k", "v", "w", "other"}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "database", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, DatabaseID: "test"}},
			node("traverse", "graph.node.traverse"), node("read", "graph.node.property.read", visible...), node("create", "graph.node.create"),
			node("delete", "graph.node.delete"), node("set", "graph.node.property.set", visible...),
		},
		Assignments: map[string][]string{"limited": {"database", "traverse", "read", "create", "delete", "set"}},
	})
	require.NoError(t, err)
	return &auth.FineGrainedRequest{Access: policy.ForRoles([]string{"limited"}), Fingerprint: "limited", DatabaseID: func(name string) string { return name }}
}
