package cypher

import (
	"context"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"
)

// A stopped timer stays in the runtime's list with what it refers to, for as
// long as it is neither first nor last nor one of many stopped ones. The timers
// of other transactions, begun before and after it, put the idle timer of the
// ended one in that place. The garbage collector must not find the transaction
// in use after its end all the same.
func TestEndedTransactionIsNotHeldByItsIdleTimer(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1)) // one list for all timers
	store := idleEndStore(t, 30*time.Second)
	other := func(deadline time.Duration) {
		for range 100 {
			timer := time.AfterFunc(deadline, func() {})
			t.Cleanup(func() { timer.Stop() })
		}
	}
	for _, end := range []string{"COMMIT", "ROLLBACK"} {
		t.Run(end, func(t *testing.T) {
			session := NewStorageExecutor(store)
			run := func(query string) {
				_, err := session.Execute(context.Background(), query, nil)
				require.NoError(t, err)
			}
			other(20 * time.Second)
			run("BEGIN")
			run("CREATE (:Item {text: 'changed'})")
			other(time.Minute)
			ended := weak.Make(session.txContext)
			require.NotNil(t, ended.Value())
			run(end)
			runtime.GC()
			require.Nil(t, ended.Value(), "the ended transaction is still in use")
			runtime.KeepAlive(session)
		})
	}
}
