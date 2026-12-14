package bolt

import (
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestBoltMergeWaitsForUniqueCreate(t *testing.T) {
	for _, mode := range []string{"first-statement", "prior-read", "rollback", "failed-statement"} {
		t.Run(mode, func(t *testing.T) {
			_, port := startBoltIntegrationServer(t, nor213BoltStore(t, false), boltIntegrationExplicitTx)
			waits := fixtureowner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 16)
			setup := openBoltTestConn(t, port)
			runBoltQueryWithParams(t, setup, "CREATE CONSTRAINT item_id FOR (n:Item) REQUIRE n.id IS UNIQUE", nil)
			runBoltQueryWithParams(t, setup, "CREATE (:Doc {id: 'before'})", nil)
			creator, merger := openBoltTestConn(t, port), openBoltTestConn(t, port)
			nor213BoltBegin(t, merger)
			if mode == "prior-read" {
				require.Equal(t, [][]any{{"before"}}, runBoltQueryWithParams(t, merger, "MATCH (d:Doc) RETURN d.id", nil))
			}
			nor213BoltBegin(t, creator)
			runBoltQueryWithParams(t, creator, "CREATE (:Item {id:'k',by:'creator'})", nil)
			if mode == "prior-read" {
				runBoltQueryWithParams(t, creator, "CREATE (:Doc {id:'after'})", nil)
			}
			nor213DrainEntityWriteWaits(waits)
			done := make(chan error, 1)
			go func() {
				done <- nor213RunBoltStatement(t, merger, "MERGE (n:Item {id:'k'}) SET n.merged = true", nil)
			}()
			select {
			case <-waits:
			case err := <-done:
				t.Fatalf("MERGE returned before CREATE finished: %v", err)
			case <-time.After(nor213WireWaitLimit):
				_ = merger.Close()
				t.Fatal("MERGE did not reach key admission")
			}
			var owner any = "creator"
			switch mode {
			case "failed-statement":
				code, _ := runBoltQueryExpectFailure(t, creator, "CREATE (:Item {id:'k'})")
				require.Equal(t, "Neo.ClientError.Schema.ConstraintValidationFailed", code)
				owner = nil
			case "rollback":
				require.NoError(t, SendRollback(t, creator))
				require.NoError(t, ReadSuccess(t, creator))
				owner = nil
			default:
				nor213BoltCommit(t, creator)
			}
			require.NoError(t, nor213AwaitBoltStatement(t, merger, done, "MERGE"))
			if mode == "prior-read" {
				// Matching a newly published key must not expose its
				// creator's unrelated writes to the pinned snapshot.
				require.Equal(t, [][]any{{"before"}}, runBoltQueryWithParams(t, merger, "MATCH (d:Doc) RETURN d.id", nil))
				require.Equal(t, [][]any{{int64(2)}}, runBoltQueryWithParams(t, setup, "MATCH (d:Doc) RETURN count(d)", nil))
			}
			nor213BoltCommit(t, merger)
			require.Equal(t, [][]any{{owner, true}}, runBoltQueryWithParams(t, setup, "MATCH (i:Item {id:'k'}) RETURN i.by,i.merged", nil))
		})
	}
}

func TestBoltUniqueMergeWaitsForSetOnHolder(t *testing.T) {
	port, waits := nor213RelationshipStore(t, false)
	setup := openBoltTestConn(t, port)
	runBoltQueryWithParams(t, setup, "CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE", nil)
	// The MERGE transaction hasn't observed the store before the SET.
	peer := nor213FreshPeer{
		seed:   "CREATE (:Doc {id:'shared'})",
		warm:   "RETURN 1",
		change: "MATCH (d:Doc) SET d.visits = coalesce(d.visits,0)+1",
	}
	merger, rows, err := nor213FreshRun(t, port, waits, peer, "waited", nil,
		"MERGE (d:Doc {id:'shared'}) SET d.registrations = coalesce(d.registrations,0)+1 RETURN d.visits")
	defer merger.Close()
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, rows)
	nor213BoltCommit(t, merger)
	require.Equal(t, [][]any{{int64(1), int64(1)}},
		runBoltQueryWithParams(t, setup, "MATCH (d:Doc) RETURN d.visits, d.registrations", nil))
}
