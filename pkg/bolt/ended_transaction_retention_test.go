package bolt

import (
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
	"weak"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// openTransactionOf is the transaction that executor's BEGIN has opened.
func openTransactionOf(executor *cypher.StorageExecutor) weak.Pointer[byte] {
	return weak.Make((*byte)(reflect.ValueOf(executor).Elem().FieldByName("txContext").UnsafePointer()))
}

// A connection that stays open does not hold the transaction it has ended,
// however it ended: its pending nodes and operations can be collected.
func TestSessionForgetsItsEndedTransaction(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(t *testing.T, s *Session, say func([]byte), other *cypher.StorageExecutor)
	}{
		{"COMMIT", func(_ *testing.T, _ *Session, say func([]byte), _ *cypher.StorageExecutor) { say(BuildCommitMessage()) }},
		{"ROLLBACK", func(_ *testing.T, _ *Session, say func([]byte), _ *cypher.StorageExecutor) {
			say(BuildRollbackMessage())
		}},
		{"RESET", func(_ *testing.T, _ *Session, say func([]byte), _ *cypher.StorageExecutor) { say(BuildResetMessage()) }},
		{"refusal by the memory limit", func(t *testing.T, s *Session, _ func([]byte), _ *cypher.StorageExecutor) {
			require.NoError(t, s.sendApplicationAdmissionFailure(memory.ErrLimitExceeded))
		}},
		{"client timeout", func(_ *testing.T, s *Session, say func([]byte), _ *cypher.StorageExecutor) {
			s.txLifecycle.expire()
			say(BuildPullMessage(map[string]any{"n": int64(-1)}))
			say(BuildResetMessage())
		}},
		{"TERMINATE", func(t *testing.T, s *Session, say func([]byte), other *cypher.StorageExecutor) {
			listed, err := other.Execute(t.Context(), "SHOW TRANSACTIONS YIELD transactionId, currentQuery", nil)
			require.NoError(t, err)
			for _, row := range listed.Rows {
				if query, _ := row[1].(string); !strings.Contains(query, "SHOW TRANSACTIONS") {
					_, err = other.Execute(t.Context(), "TERMINATE TRANSACTIONS '"+row[0].(string)+"'", nil)
					require.NoError(t, err)
				}
			}
			<-s.txLifecycle.termination().Done()
			s.releaseEndedTransaction()
			say(BuildRollbackMessage())
		}},
		{"GOODBYE", func(t *testing.T, s *Session, _ func([]byte), _ *cypher.StorageExecutor) {
			require.NoError(t, s.rollbackExplicitTransaction(transactionTerminalGoodbye))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			store := storage.NewNamespacedEngine(engine, "nornic")
			adapter := &transactionalBoltQueryExecutorAdapter{boltQueryExecutorAdapter: boltQueryExecutorAdapter{executor: cypher.NewStorageExecutor(store)}}
			session := newTestSession(&mockConn{}, adapter)
			say := func(message []byte) { require.NoError(t, session.dispatchMessage(message[1], message[2:], nil)) }
			say(BuildBeginMessage(nil))
			ended := openTransactionOf(adapter.executor)
			say(BuildRunMessage("CREATE (n:Held {v: 'pending'}) RETURN n", nil, nil))
			require.NotNil(t, ended.Value())
			tc.end(t, session, say, cypher.NewStorageExecutor(store))
			require.Eventually(t, func() bool { runtime.GC(); return ended.Value() == nil }, 10*time.Second, 10*time.Millisecond, "the open connection holds the ended transaction")
			runtime.KeepAlive(session)
			runtime.KeepAlive(adapter)
		})
	}
}

// The timeout may end a transaction while BEGIN is still being answered: the
// session waits for signals it took once, and asks the executor nothing more.
func TestTimeoutRightAfterBegin(t *testing.T) {
	f := newAnswerFixture(t, 128*mib)
	conn := openBoltTestConn(t, f.port)
	for range 20 {
		beginExplicitTransaction(t, conn, map[string]any{"tx_timeout": int64(5)})
		time.Sleep(20 * time.Millisecond)
		require.Equal(t, "0 "+transactionTimedOutCode, openAnswerSay(t, conn, "ROLLBACK"))
		require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
	}
}
