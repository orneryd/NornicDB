package bolt

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Current delivery under a write lock must not turn unrelated read-committed
// source images into unguarded inputs. The scalar is captured before waiting
// for the target; its source then changes while that wait is in progress.
func TestBoltMutationSourceCapturedBeforeTargetWaitRejectsPeerChange(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for _, linked := range []bool{false, true} {
			t.Run(fmt.Sprintf("writeBehind=%v/linked=%v", buffered, linked), func(t *testing.T) {
				port, waits := nor213RelationshipStore(t, buffered)
				setup := openBoltTestConn(t, port)
				first, second := openBoltTestConn(t, port), openBoltTestConn(t, port)
				t.Cleanup(func() { _ = first.Close(); _ = second.Close(); _ = setup.Close() })
				runBoltQueryWithParams(t, setup, "CREATE(:Anchor{id:'a'})-[:LINK]->(:Source{id:'s',x:0}),(:Target{id:'t',copy:-1})", nil)
				nor213BoltBegin(t, first)
				runBoltQueryWithParams(t, first, "MATCH(t:Target{id:'t'}) SET t.touch=1", nil)
				nor213BoltBegin(t, second)
				nor213DrainEntityWriteWaits(waits)
				done := make(chan error, 1)
				query := "MATCH(s:Source{id:'s'}),(t:Target{id:'t'}) WITH t,s.x AS old SET t.copy=old"
				if linked {
					query = "MATCH(a:Anchor{id:'a'}) SET a += {} WITH a MATCH(a)-[:LINK]->(s:Source),(t:Target{id:'t'}) WITH t,s.x AS old SET t.copy=old"
				}
				go func() {
					done <- nor213RunBoltStatement(t, second, query, nil)
				}()
				select {
				case <-waits:
				case err := <-done:
					t.Fatalf("writer did not wait for target: %v", err)
				case <-time.After(nor213WireWaitLimit):
					t.Fatal("writer neither waited nor completed")
				}
				runBoltQueryWithParams(t, first, "MATCH(s:Source{id:'s'}) SET s.x=1", nil)
				nor213BoltCommit(t, first)
				err := nor213AwaitBoltStatement(t, second, done, "source capture before target wait")
				if err == nil {
					err = nor213BoltCommitResult(t, second)
				}
				require.Error(t, err, "a stale scalar cannot be certified by its target's later lock")
				require.Contains(t, err.Error(), "Neo.TransientError.Transaction.Outdated")
				require.Equal(t, [][]any{{int64(1), int64(-1), int64(1)}}, runBoltQueryWithParams(t, setup, "MATCH(s:Source{id:'s'}),(t:Target{id:'t'}) RETURN s.x,t.copy,t.touch", nil))
			})
		}
	}
}
