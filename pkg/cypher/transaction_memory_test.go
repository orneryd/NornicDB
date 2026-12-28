package cypher

import (
	"context"
	"flag"
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestMemoryPoolReserveCannotOverflow(t *testing.T) {
	for _, limit := range []int64{0, math.MaxInt64} {
		pool := memoryPool{setting: globalTransactionMemorySetting}
		pool.limit.Store(limit)
		pool.used.Store(math.MaxInt64 - 8)
		ok, _, used := pool.reserve(16)
		require.False(t, ok, "reservation must not wrap through a finite or unlimited pool")
		require.Equal(t, int64(math.MaxInt64-8), used)
		require.Equal(t, used, pool.used.Load(), "rejection must preserve the prior charge")
	}
}

func TestTransactionMemoryScopeCannotOverflow(t *testing.T) {
	tracker := &transactionMemoryTracker{limit: math.MaxInt64}
	tracker.used.Store(math.MaxInt64 - 8)
	scope := memoryScope{tracker: tracker}
	err := scope.grow(16)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	require.Equal(t, int64(math.MaxInt64-8), tracker.used.Load())
}

func TestUnrelatedDatabaseLimitDoesNotTrackUnlimitedTransaction(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("limited", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	require.True(t, transactionMemoryActive.Load())

	tx := &runningTransaction{database: "nornic"}
	(&StorageExecutor{}).beginTransactionMemory(tx, nil)
	require.Nil(t, tx.memory.Load(), "a limit on another database must not activate this transaction's accounting")
}

func TestRemovingLimitKeepsExistingTransactionChargeUntilEnd(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	tx := &runningTransaction{database: "nornic"}
	executor := &StorageExecutor{}
	executor.beginTransactionMemory(tx, nil)
	tracker := tx.memory.Load()
	require.NotNil(t, tracker)
	require.NoError(t, tracker.root.grow(64))
	require.NoError(t, tracker.settleStaged(64))

	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{})
	SetDatabaseTransactionMemoryLimits("limited", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	executor.beginTransactionMemory(tx, nil)
	require.Same(t, tracker, tx.memory.Load(), "the existing staged-write owner must retain its charge")
	global, database := TransactionMemoryPoolUsage("nornic")
	require.Equal(t, int64(64), global)
	require.Equal(t, int64(64), database)

	tracker.end()
	tx.memory.Store(nil)
	transactionMemoryTrackers.Put(tracker)
	requirePoolsEmpty(t, "nornic")
}

func TestRemovingLastLimitStillReleasesExplicitTransaction(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	_, err := executor.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "CREATE (:Retained {name: 'small'})", nil)
	require.NoError(t, err)
	global, database := TransactionMemoryPoolUsage("nornic")
	require.Positive(t, global)
	require.Positive(t, database)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{})
	require.False(t, transactionMemoryActive.Load())
	_, err = executor.Execute(ctx, "RETURN 1 AS n", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
	requirePoolsEmpty(t, "nornic")
}

func TestExplicitTransactionRetiresCompletedCollectLists(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 8 << 20})
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	_, err := executor.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	for i := 0; i < 6; i++ {
		result, err := executor.Execute(ctx, heavyCollectQuery, nil)
		require.NoError(t, err)
		require.Equal(t, int64(200000), result.Rows[0][0])
		tracker := executor.txContext.running.memory.Load()
		require.NotNil(t, tracker)
		for _, known := range tracker.known {
			require.Nil(t, known.data.Value(), "completed collect array remains rooted after statement settlement")
		}
		used, _ := TransactionMemoryPoolUsage("nornic")
		require.Less(t, used, int64(8<<20))
	}
	_, err = executor.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
	requirePoolsEmpty(t, "nornic")
}

func TestExplicitDeleteCountsRetainedOldBodies(t *testing.T) {
	resetTransactionMemory(t)
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	for i := 0; i < 64; i++ {
		_, err := executor.Execute(ctx, "CREATE (:OldBody {id: $id, body: $body})", map[string]interface{}{
			"id": int64(i), "body": strings.Repeat("x", 32<<10),
		})
		require.NoError(t, err)
	}
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	_, err := executor.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "MATCH (n:OldBody) DETACH DELETE n", nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	requirePoolsEmpty(t, "nornic")
	_, err = executor.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
	result, err := executor.Execute(ctx, "MATCH (n:OldBody) RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, int64(64), result.Rows[0][0])
}

func TestPercentileInputsSpendTransactionBudget(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	executor := newTransactionMemoryExecutor(t)
	for _, aggregate := range []string{"percentileCont", "percentileDisc"} {
		_, err := executor.Execute(context.Background(), "UNWIND range(1, 200000) AS x RETURN "+aggregate+"(x, 0.5) AS p", nil)
		requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	}
	requirePoolsEmpty(t, "nornic")
}

// Transaction memory limits (#1343).

// heavyCollectQuery collects 200,000 integers: ~3 MiB of estimated
// list memory.
const heavyCollectQuery = "UNWIND range(1, 200000) AS x RETURN size(collect(x)) AS n"

// topicGroupsQuery is a TOPIC_GROUPS-style aggregation (Personal Documents):
// collected documents, a CALL subquery collecting maps per document, a
// second one grouping them with collect(DISTINCT …), and ORDER BY.
const topicGroupsQuery = `MATCH (d:MemDoc)
WITH d ORDER BY d.id
WITH collect(d) AS documents
CALL (documents) {
  UNWIND documents AS document
  MATCH (document)-[:HAS]->(thing:MemThing)
  RETURN collect({document: document.id, thing: thing.id, text: thing.text}) AS incidence
}
CALL (incidence) {
  UNWIND incidence AS each
  WITH each.thing AS thing, collect(DISTINCT each.document) AS holders, collect(each.text) AS texts
  WITH thing, holders, texts ORDER BY size(holders) DESC, thing
  RETURN collect({thing: thing, holders: holders, texts: texts}) AS groups
}
RETURN size(groups) AS n`

// resetTransactionMemory restores unlimited memory after a test.
func resetTransactionMemory(t testing.TB) {
	t.Helper()
	resetTransactionMemoryState()
	t.Cleanup(resetTransactionMemoryState)
}

func resetTransactionMemoryState() {
	r := transactionMemory
	r.mu.Lock()
	r.databases = make(map[string]*databaseMemory)
	r.mu.Unlock()
	ConfigureTransactionMemory(0, TransactionMemoryLimits{})
}

// newTransactionMemoryEngine is a store namespaced as the default database,
// as the server runs it.
func newTransactionMemoryEngine(t testing.TB) storage.Engine {
	t.Helper()
	return storage.NewNamespacedEngine(newTestMemoryEngine(t), "nornic")
}

// newTransactionMemoryExecutor has no result cache, so a statement that
// succeeded once runs again under a lower limit.
func newTransactionMemoryExecutor(t testing.TB) *StorageExecutor {
	t.Helper()
	return NewStorageExecutor(newTransactionMemoryEngine(t), QueryCachePolicy{MaxEntries: 0, TTL: 0})
}

// newTestMemoryTracker returns a pooled tracker in the clean state that
// beginTransactionMemory prepares for a statement. Tests that size values
// through a tracker directly must not inherit another statement's limit or
// failure.
func newTestMemoryTracker(database string) *transactionMemoryTracker {
	return newTestMemoryTrackerFromPool(&transactionMemoryTrackers, database)
}

// transactionMemoryTrackerGetter is a test-only seam for deterministic helper
// tests. Production continues to use its concrete sync.Pool.
type transactionMemoryTrackerGetter interface {
	Get() any
}

func newTestMemoryTrackerFromPool(pool transactionMemoryTrackerGetter, database string) *transactionMemoryTracker {
	tracker := pool.Get().(*transactionMemoryTracker)
	r := transactionMemory
	r.mu.Lock()
	memory := r.databaseLocked(database)
	limit := memory.transactionMax.Load()
	databaseLimit := memory.pool.limit.Load()
	globalLimit := r.global.limit.Load()
	r.mu.Unlock()
	tracker.mu.Lock()
	tracker.database = memory
	tracker.limit = limit
	tracker.databaseLimit = databaseLimit
	tracker.globalLimit = globalLimit
	tracker.mu.Unlock()
	tracker.failure.Store(nil)
	return tracker
}

// preservePooledTrackerMemoryLimit raises the runtime memory ceiling during a
// regression that follows a failed statement. Disabling GC alone is not enough
// when GOMEMLIMIT is reached.
func preservePooledTrackerMemoryLimit(t testing.TB) {
	t.Helper()
	previousMemoryLimit := debug.SetMemoryLimit(math.MaxInt64)
	previousGCPercent := debug.SetGCPercent(-1)
	t.Cleanup(func() {
		debug.SetGCPercent(previousGCPercent)
		debug.SetMemoryLimit(previousMemoryLimit)
	})
}

func requireMemoryError(t testing.TB, err error, code, setting string) {
	t.Helper()
	require.Error(t, err)
	require.True(t, nornicerrors.HasNeo4jStatus(err), "%v", err)
	actual, message := nornicerrors.Neo4jStatus(err)
	require.Equal(t, code, actual, message)
	require.True(t, strings.HasPrefix(message, "The allocation of an extra "), message)
	require.Contains(t, message, " would use more than the limit ")
	require.Contains(t, message, ". Currently using ")
	require.True(t, strings.HasSuffix(message, ". "+setting+" threshold reached"), message)
	var detailed interface{ BoltErrorDetail() string }
	require.ErrorAs(t, err, &detailed)
	require.Equal(t, "50N42", detailed.BoltErrorDetail())
}

func requirePoolsEmpty(t testing.TB, database string) {
	t.Helper()
	global, databaseUsed := TransactionMemoryPoolUsage(database)
	require.Zero(t, global, "global pool still holds memory")
	require.Zero(t, databaseUsed, "database pool still holds memory")
}

func seedTopicGroupsGraph(t testing.TB, executor *StorageExecutor, documents, thingsPerDocument int) {
	t.Helper()
	_, err := executor.Execute(context.Background(), `UNWIND range(1, $documents) AS d
CREATE (doc:MemDoc {id: 'doc-' + toString(d)})
WITH doc, d
UNWIND range(1, $things) AS k
MERGE (thing:MemThing {id: 'thing-' + toString((d * 7 + k) % 300)})
ON CREATE SET thing.text = 'text of thing ' + toString(k) + ' ' + reduce(s = '', i IN range(1, 20) | s + 'lorem ')
CREATE (doc)-[:HAS]->(thing)`, map[string]interface{}{"documents": int64(documents), "things": int64(thingsPerDocument)})
	require.NoError(t, err)
}

func TestFormatMemoryBytesMatchesNeo4j(t *testing.T) {
	// Neo4j 5.26 on neo-ref: "The allocation of an extra 197.7 MiB would use
	// more than the limit 1.0 GiB. Currently using 922.8 MiB."
	require.Equal(t, "0 B", formatMemoryBytes(0))
	require.Equal(t, "512 B", formatMemoryBytes(512))
	require.Equal(t, "1.0 KiB", formatMemoryBytes(1024))
	require.Equal(t, "197.7 MiB", formatMemoryBytes(207306752))
	require.Equal(t, "922.8 MiB", formatMemoryBytes(967622656))
	require.Equal(t, "1.0 GiB", formatMemoryBytes(1<<30))
	require.Equal(t, "1.5 TiB", formatMemoryBytes(3<<39))
}

func TestTransactionMemoryNoLimitTracksNothing(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{})
	require.False(t, transactionMemoryActive.Load())
	executor := newTransactionMemoryExecutor(t)
	result, err := executor.Execute(context.Background(), heavyCollectQuery, nil)
	require.NoError(t, err)
	require.Equal(t, int64(200000), result.Rows[0][0])
}

func TestTransactionMemoryExplicitStagedWriteRetainsBudget(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	_, err := executor.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "CREATE (:MemTx {blob: $blob})", map[string]interface{}{
		"blob": strings.Repeat("x", 2<<20),
	})
	requireMemoryError(t, err, "Neo.ClientError.General.TransactionOutOfMemoryError", "db.memory.transaction.max")
	storageTx := executor.txContext.tx.(*storage.BadgerTransaction)
	require.Equal(t, storage.TxStatusRolledBack, storageTx.Status, "memory failure must release staged storage before client cleanup")
	requirePoolsEmpty(t, "nornic")
	_, err = executor.Execute(ctx, "COMMIT", nil)
	require.Error(t, err)
	code, _ := nornicerrors.Neo4jStatus(err)
	require.Equal(t, "Neo.ClientError.Transaction.TransactionMarkedAsFailed", code)
	require.Contains(t, err.Error(), "db.memory.transaction.max threshold reached")
	requirePoolsEmpty(t, "nornic")
	result, err := executor.Execute(ctx, "MATCH (n:MemTx) RETURN count(n) AS c", nil)
	require.NoError(t, err)
	require.Equal(t, int64(0), result.Rows[0][0])
}

func TestTransactionMemoryExplicitWritesShareOneBudgetAcrossStatements(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	_, err := executor.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "CREATE (:MemTx {blob: $blob})", map[string]interface{}{
		"blob": strings.Repeat("a", 300<<10),
	})
	require.NoError(t, err)
	used, _ := TransactionMemoryPoolUsage("nornic")
	require.Positive(t, used, "first staged write must remain charged")
	_, err = executor.Execute(ctx, "CREATE (:MemTx {blob: $blob})", map[string]interface{}{
		"blob": strings.Repeat("b", 300<<10),
	})
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	requirePoolsEmpty(t, "nornic")
	_, err = executor.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
	result, err := executor.Execute(ctx, "MATCH (n:MemTx) RETURN count(n) AS c", nil)
	require.NoError(t, err)
	require.Equal(t, int64(0), result.Rows[0][0])
}

func TestTransactionMemoryLimitFailsHeavyStatement(t *testing.T) {
	resetTransactionMemory(t)
	executor := newTransactionMemoryExecutor(t)
	seedTopicGroupsGraph(t, executor, 120, 40)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	for name, query := range map[string]string{
		"collect":      heavyCollectQuery,
		"topic groups": topicGroupsQuery,
		"expansion":    "MATCH (d:MemDoc)-[:HAS]->(t:MemThing)<-[:HAS]-(other:MemDoc) RETURN d.id, other.id, t.text",
		"order by":     "UNWIND range(1, 200000) AS x WITH x ORDER BY x DESC RETURN x LIMIT 1",
		"distinct":     "UNWIND range(1, 200000) AS x WITH DISTINCT x % 100000 AS y RETURN count(y) AS n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := executor.Execute(context.Background(), query, nil)
			requireMemoryError(t, err, "Neo.ClientError.General.TransactionOutOfMemoryError", "db.memory.transaction.max")
			requirePoolsEmpty(t, "nornic")
			// The executor keeps working: a small statement succeeds.
			result, err := executor.Execute(context.Background(), "RETURN 1 AS x", nil)
			require.NoError(t, err)
			require.Equal(t, int64(1), result.Rows[0][0])
		})
	}
	// Under the limit the same statements succeed.
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	result, err := executor.Execute(context.Background(), topicGroupsQuery, nil)
	require.NoError(t, err)
	require.Positive(t, result.Rows[0][0])
	requirePoolsEmpty(t, "nornic")
}

func TestTransactionMemoryPoolFailsWhileSmallStatementsSucceed(t *testing.T) {
	resetTransactionMemory(t)
	executor := newTransactionMemoryExecutor(t)
	ConfigureTransactionMemory(16<<20, TransactionMemoryLimits{})
	// Other transactions hold all but 2 MiB of the global pool.
	ok, _, _ := transactionMemory.global.reserve(14 << 20)
	require.True(t, ok)
	_, err := executor.Execute(context.Background(), heavyCollectQuery, nil)
	requireMemoryError(t, err, "Neo.TransientError.General.MemoryPoolOutOfMemoryError", "dbms.memory.transaction.total.max")
	require.Contains(t, err.Error(), "would use more than the limit 16.0 MiB")
	result, err := executor.Execute(context.Background(), "UNWIND range(1, 100) AS x RETURN collect(x) AS xs", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows[0][0], 100)
	// The failed and the small statements gave back what they reserved.
	global, _ := TransactionMemoryPoolUsage("nornic")
	require.Equal(t, int64(14<<20), global)
	transactionMemory.global.release(14 << 20)
	result, err = executor.Execute(context.Background(), heavyCollectQuery, nil)
	require.NoError(t, err)
	require.Equal(t, int64(200000), result.Rows[0][0])
	requirePoolsEmpty(t, "nornic")

	// The database pool, db.memory.transaction.total.max, fails the same way.
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{DatabaseTotalMax: new(int64(1 << 20))})
	_, err = executor.Execute(context.Background(), heavyCollectQuery, nil)
	requireMemoryError(t, err, "Neo.TransientError.General.MemoryPoolOutOfMemoryError", "db.memory.transaction.total.max")
	requirePoolsEmpty(t, "nornic")
}

// TestTransactionMemoryConcurrentHeavyAggregationsUnderPool holds one real
// TOPIC_GROUPS aggregation's reservation while other heavy and small statements
// run. The gate guarantees overlap even on one processor; admission does not
// depend on sampling a transient peak or winning a scheduler race.
func TestTransactionMemoryConcurrentHeavyAggregationsUnderPool(t *testing.T) {
	resetTransactionMemory(t)
	engine := newTransactionMemoryEngine(t)
	newExecutor := func() *StorageExecutor {
		return NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	}
	seed := newExecutor()
	seedTopicGroupsGraph(t, seed, 120, 40)
	ConfigureTransactionMemory(1<<40, TransactionMemoryLimits{})
	expected, err := seed.Execute(context.Background(), topicGroupsQuery, nil)
	require.NoError(t, err)
	requirePoolsEmpty(t, "nornic")

	type heldCharge struct {
		used, reserved, global, database int64
	}
	held := make(chan heldCharge, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	gate := newStatementGate(func(workCtx context.Context) error {
		scope := memoryScopeFromContext(workCtx)
		if scope == nil || scope.tracker == nil {
			return fmt.Errorf("aggregation gate has no statement memory tracker")
		}
		global, database := TransactionMemoryPoolUsage("nornic")
		held <- heldCharge{scope.tracker.used.Load(), scope.tracker.reserved.Load(), global, database}
		select {
		case <-release:
			return nil
		case <-workCtx.Done():
			return workCtx.Err()
		}
	}).install(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	done := make(chan struct{})
	var holderResult *ExecuteResult
	var holderErr error
	// Register the join after installing the gate: cleanup releases the running
	// query before the gate, storage and memory configuration are dismantled.
	t.Cleanup(func() {
		cancel()
		unblock()
		<-done
	})
	go func() {
		defer close(done)
		query := strings.Replace(topicGroupsQuery, "RETURN size(groups) AS n", "RETURN "+statementGateFunction+"(size(groups)) AS n", 1)
		holderResult, holderErr = newExecutor().Execute(ctx, query, nil)
	}()
	var charge heldCharge
	select {
	case charge = <-held:
	case <-done:
		t.Fatalf("holder ended before its aggregation gate: execute=%v gate=%v", holderErr, gate.Err())
	case <-ctx.Done():
		t.Fatal("holder did not reach its aggregation gate: ", ctx.Err())
	}
	// The account's statement handoff keeps real pool reservations until the
	// statement ends. Measure that stable charge, not retained Go objects.
	require.Positive(t, charge.used)
	require.GreaterOrEqual(t, charge.reserved, charge.used)
	require.Greater(t, charge.reserved, int64(transactionMemoryReservationChunk))
	require.Equal(t, charge.reserved, charge.global)
	require.Equal(t, charge.reserved, charge.database)
	// Running trackers retain their admitted ceiling. New statements have one
	// reservation chunk of headroom, enough for the small read but not another
	// heavy aggregation. No artificial pool reservation is involved.
	ConfigureTransactionMemory(charge.global+transactionMemoryReservationChunk, TransactionMemoryLimits{})
	succeeded, failed := 0, 0
	for attempt := 0; attempt < 6; attempt++ {
		_, err := newExecutor().Execute(ctx, topicGroupsQuery, nil)
		requireMemoryError(t, err, memoryPoolOutOfMemoryCode, globalTransactionMemorySetting)
		failed++
		global, database := TransactionMemoryPoolUsage("nornic")
		require.Equal(t, charge.global, global, "failed contender leaked or released the holder's reservation")
		require.Equal(t, charge.database, database)
		result, err := newExecutor().Execute(ctx, "MATCH (d:MemDoc {id: 'doc-1'}) RETURN d.id", nil)
		require.NoError(t, err, "a small statement failed while the holder was active")
		require.Equal(t, [][]interface{}{{"doc-1"}}, result.Rows)
		global, database = TransactionMemoryPoolUsage("nornic")
		require.Equal(t, charge.global, global)
		require.Equal(t, charge.database, database)
	}
	unblock()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("holder did not complete after release: ", ctx.Err())
	}
	require.NoError(t, gate.Err())
	require.Equal(t, int64(1), gate.Calls())
	require.NoError(t, holderErr)
	require.Equal(t, expected.Rows, holderResult.Rows)
	succeeded++
	require.Positive(t, succeeded, "no heavy statement completed under the pool")
	require.Positive(t, failed, "the pool never refused a heavy statement")
	requirePoolsEmpty(t, "nornic")
}

func TestTransactionMemoryReleasedAfterCommitRollbackAndFailure(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(256<<20, TransactionMemoryLimits{TransactionMax: 2 << 20})
	ctx := context.Background()
	executor := newTransactionMemoryExecutor(t)
	underLimit := "UNWIND range(1, 20000) AS x RETURN size(collect(x)) AS n"

	for _, end := range []string{"COMMIT", "ROLLBACK"} {
		_, err := executor.Execute(ctx, "BEGIN", nil)
		require.NoError(t, err)
		_, err = executor.Execute(ctx, "CREATE (:MemTx {end: $end})", map[string]interface{}{"end": end})
		require.NoError(t, err)
		_, err = executor.Execute(ctx, underLimit, nil)
		require.NoError(t, err)
		// Transient operator memory is gone, but the explicit transaction
		// still owns its staged node and keeps that charge until termination.
		global, database := TransactionMemoryPoolUsage("nornic")
		require.Positive(t, global)
		require.Equal(t, global, database)
		_, err = executor.Execute(ctx, end, nil)
		require.NoError(t, err)
		requirePoolsEmpty(t, "nornic")
	}
	result, err := executor.Execute(ctx, "MATCH (n:MemTx) RETURN n.end AS end", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"COMMIT"}}, result.Rows)

	// A statement over the limit fails its transaction: later statements
	// are refused, and its writes are rolled back.
	_, err = executor.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "CREATE (:MemTx {end: 'failed'})", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, heavyCollectQuery, nil)
	requireMemoryError(t, err, "Neo.ClientError.General.TransactionOutOfMemoryError", "db.memory.transaction.max")
	requirePoolsEmpty(t, "nornic")
	_, err = executor.Execute(ctx, "RETURN 1", nil)
	require.Error(t, err)
	_, _ = executor.Execute(ctx, "ROLLBACK", nil)
	requirePoolsEmpty(t, "nornic")
	result, err = executor.Execute(ctx, "MATCH (n:MemTx) RETURN count(n) AS c", nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), result.Rows[0][0])

	// Auto-commit statements leave nothing behind either.
	for i := 0; i < 3; i++ {
		_, err = executor.Execute(ctx, heavyCollectQuery, nil)
		require.Error(t, err)
		_, err = executor.Execute(ctx, underLimit, nil)
		require.NoError(t, err)
	}
	requirePoolsEmpty(t, "nornic")
}

func TestTransactionMemoryLimitsAreDynamic(t *testing.T) {
	resetTransactionMemory(t)
	executor := newTransactionMemoryExecutor(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	_, err := executor.Execute(context.Background(), heavyCollectQuery, nil)
	requireMemoryError(t, err, "Neo.ClientError.General.TransactionOutOfMemoryError", "db.memory.transaction.max")
	// Process defaults don't override a database's own limit.
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	_, err = executor.Execute(context.Background(), heavyCollectQuery, nil)
	require.Error(t, err)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(0)), DatabaseTotalMax: new(int64(0))})
	result, err := executor.Execute(context.Background(), heavyCollectQuery, nil)
	require.NoError(t, err)
	require.Equal(t, int64(200000), result.Rows[0][0])
}

func TestShowTransactionsEstimatedUsedHeapMemory(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(1<<40, TransactionMemoryLimits{})
	executor := newTransactionMemoryExecutor(t)
	result, err := executor.Execute(context.Background(), "SHOW TRANSACTIONS YIELD estimatedUsedHeapMemory RETURN estimatedUsedHeapMemory AS m", nil)
	require.NoError(t, err)
	var tracked []int64
	for _, row := range result.Rows {
		if estimate, ok := row[0].(int64); ok {
			tracked = append(tracked, estimate)
		}
	}
	require.Equal(t, []int64{0}, tracked, "the active statement has one numeric estimate")
}

func TestEstimateValueBytes(t *testing.T) {
	// The storage/cache estimator and transaction estimator deliberately use
	// different ownership models. Keep their coverage together so a change to
	// either accounting contract is reviewed against the other.
	for _, tc := range []struct {
		name  string
		value any
		want  int64
	}{
		{"nil", nil, 0},
		{"string", "abcd", 16 + 4},
		{"bytes", []byte{1, 2, 3}, 24 + 3},
		{"strings", []string{"ab", "c"}, 24 + 16*2 + 3},
		{"scalar", 42, 16},
		{"list", []any{"ab", 1}, 24 + 16*2 + (16 + 2) + 16},
		{"map", map[string]any{"k": "v"}, 48 + 32 + 1 + (16 + 1)},
		{"nested", map[string]any{"k": []any{"v"}}, 48 + 32 + 1 + (24 + 16 + (16 + 1))},
	} {
		t.Run("storage_"+tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, util.EstimateValueBytes(tc.value))
		})
	}
	require.Equal(t, int64(valueSlotBytes), estimateValueBytes(int64(1)))
	require.Equal(t, int64(valueSlotBytes+stringHeaderBytes+5), estimateValueBytes("hello"))
	list := []interface{}{int64(1), "ab"}
	require.Equal(t, int64(valueSlotBytes+sliceHeaderBytes)+int64(cap(list)-len(list))*valueSlotBytes+valueSlotBytes+valueSlotBytes+stringHeaderBytes+2, estimateValueBytes(list))
	nested := map[string]interface{}{"k": list}
	require.Greater(t, estimateValueBytes(nested), estimateValueBytes(list))
	deep := interface{}(int64(0))
	for i := 0; i < 100; i++ {
		deep = []interface{}{deep}
	}
	require.Positive(t, estimateValueBytes(deep))
}

// transactionMemoryBenchRounds is how many interleaved off/on rounds
// BenchmarkTransactionMemoryTracking runs (-args -txmem.rounds=10).
var transactionMemoryBenchRounds = flag.Int("txmem.rounds", 1, "interleaved off/on rounds of BenchmarkTransactionMemoryTracking")

// BenchmarkTransactionMemoryTracking is the cost of tracking (#1343): the
// same aggregations with no limit configured (nothing tracked) and with a
// limit no statement reaches (everything tracked).
func BenchmarkTransactionMemoryTracking(b *testing.B) {
	resetTransactionMemory(b)
	executor := newTransactionMemoryExecutor(b)
	seedTopicGroupsGraph(b, executor, 60, 20)
	queries := map[string]string{
		"collect":      "UNWIND range(1, 10000) AS x RETURN size(collect(x)) AS n",
		"group":        "UNWIND range(1, 10000) AS x WITH x % 100 AS k, collect(x) AS xs RETURN k, size(xs) ORDER BY k",
		"topic_groups": topicGroupsQuery,
		"point":        "MATCH (d:MemDoc {id: 'doc-1'}) RETURN d.id",
	}
	// Off and on run next to each other, query by query, the order
	// alternating per round, so drift on a shared machine falls on both
	// (go test -count repeats one sub-benchmark back to back instead).
	limits := map[string]int64{"off": 0, "on": 1 << 40}
	for round := 0; round < *transactionMemoryBenchRounds; round++ {
		modes := []string{"off", "on"}
		if round%2 == 1 {
			modes = []string{"on", "off"}
		}
		for _, name := range []string{"collect", "group", "topic_groups", "point"} {
			query := queries[name]
			for _, mode := range modes {
				limit := limits[mode]
				b.Run(mode+"/"+name, func(b *testing.B) {
					ConfigureTransactionMemory(limit, TransactionMemoryLimits{})
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						if _, err := executor.Execute(context.Background(), query, nil); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

// An unrelated database's configured cap must not charge an unlimited query.
func BenchmarkTransactionMemoryOtherDatabaseLimited(b *testing.B) {
	resetTransactionMemory(b)
	SetDatabaseTransactionMemoryLimits("limited", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	executor := newTransactionMemoryExecutor(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := executor.Execute(context.Background(), "RETURN 1 AS n", nil)
		if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(1) {
			b.Fatalf("unexpected unlimited database result: %v, %v", result, err)
		}
	}
}

// TestMemoryAccountKeepsTheTransactionLimitExact: an account takes credit
// ahead, but never past the per-transaction limit, so the allocation that
// would cross the limit is the one that fails, with the bytes in use being
// exactly what was spent. Closing returns the unspent credit.
func TestMemoryAccountKeepsTheTransactionLimitExact(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1000})
	tracker := &transactionMemoryTracker{database: transactionMemory.database("exact"), limit: 1000}
	tracker.root.tracker = tracker
	t.Cleanup(tracker.end)

	account := memoryAccount{scope: &tracker.root}
	for i := 0; i < 100; i++ {
		require.NoError(t, account.grow(10), "allocation %d", i)
		require.LessOrEqual(t, tracker.used.Load(), int64(1000))
	}
	require.Equal(t, int64(1000), tracker.used.Load())
	err := account.grow(10)
	requireMemoryError(t, err, "Neo.ClientError.General.TransactionOutOfMemoryError", "db.memory.transaction.max")
	require.Contains(t, err.Error(), "The allocation of an extra 10 B would use more than the limit 1000 B. Currently using 1000 B.")

	// Credit taken ahead goes back on close; a nested execution gives back
	// what it took since its mark.
	other := &transactionMemoryTracker{database: transactionMemory.database("exact")}
	other.root.tracker = other
	t.Cleanup(other.end)
	mark := other.root.mark()
	spender := memoryAccount{scope: &other.root}
	for i := 0; i < 1000; i++ {
		require.NoError(t, spender.grow(100))
	}
	require.Greater(t, other.used.Load(), int64(100000), "credit was taken ahead")
	spender.close()
	require.Equal(t, int64(100000), other.used.Load())
	other.root.releaseSince(mark)
	require.Zero(t, other.used.Load())
}

// TestRowEstimatorCountsEveryRow: rows are sized in full, every one. A
// list built per row counts in each row; a list rows share counts once.
func TestRowEstimatorCountsEveryRow(t *testing.T) {
	var estimate rowEstimator
	small := pipelineRow{"i": int64(1), "s": "x"}
	smallBytes := estimate.bytes(small)
	big := strings.Repeat("y", 100000)
	require.Equal(t, smallBytes+int64(len(big))-1, estimate.bytes(pipelineRow{"i": int64(2), "s": big}),
		"a long string late in the stream counts in full")

	shared := make([]interface{}, 1000)
	for i := range shared {
		shared[i] = int64(i)
	}
	first := estimate.bytes(pipelineRow{"l": shared})
	again := estimate.bytes(pipelineRow{"l": shared})
	require.Greater(t, first, int64(1000*valueSlotBytes))
	require.Less(t, again, int64(200), "a shared list counts once")
	fresh := make([]interface{}, len(shared))
	copy(fresh, shared)
	require.Equal(t, first, estimate.bytes(pipelineRow{"l": fresh}), "a list built per row counts in full")
}

// TestTransactionMemoryLimitCatchesRowsThatGrowLate: a stream of small
// rows followed by huge ones (long strings, lists built per row) still
// fails with TransactionMemoryLimit, and the bytes in use when it fails are
// within the limit: nothing is sampled, so nothing is undercounted.
func TestTransactionMemoryLimitCatchesRowsThatGrowLate(t *testing.T) {
	resetTransactionMemory(t)
	executor := NewStorageExecutor(newTransactionMemoryEngine(t), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	const limit = 4 << 20
	for name, query := range map[string]string{
		// 1000 one-character rows, then 1000 rows of distinct
		// 10,000-character strings (~10 MB), kept for ORDER BY.
		"long strings": `WITH reduce(s = '', k IN range(1, 1000) | s + 'xxxxxxxxxx') AS long
UNWIND range(1, 2000) AS i
WITH i, CASE WHEN i > 1000 THEN long + toString(i) ELSE 'x' END AS s
WITH i, s ORDER BY i DESC
RETURN count(*) AS c, sum(size(s)) AS total`,
		// 1000 rows of an empty list, then 1000 rows of a 2,000-element list
		// built per row (~32 MB).
		"lists built per row": `UNWIND range(1, 2000) AS i
WITH i, CASE WHEN i > 1000 THEN range(1, 2000) ELSE [] END AS l
WITH i, l ORDER BY i DESC
RETURN count(*) AS c, sum(size(l)) AS total`,
	} {
		t.Run(name, func(t *testing.T) {
			ConfigureTransactionMemory(0, TransactionMemoryLimits{})
			result, err := executor.Execute(context.Background(), query, nil)
			require.NoError(t, err)
			require.Equal(t, int64(2000), result.Rows[0][0])

			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: limit})
			_, err = executor.Execute(context.Background(), query, nil)
			requireMemoryError(t, err, "Neo.ClientError.General.TransactionOutOfMemoryError", "db.memory.transaction.max")
			require.Contains(t, err.Error(), "would use more than the limit 4.0 MiB")
			requirePoolsEmpty(t, "nornic")
		})
	}
}

// TestTransactionMemoryCreditReturnedOnFailure: operators that fail mid-way
// (over the limit) and operators that finish leave nothing in the pools.
func TestTransactionMemoryCreditReturnedOnFailure(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(512<<20, TransactionMemoryLimits{TransactionMax: 2 << 20})
	executor := NewStorageExecutor(newTransactionMemoryEngine(t), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	seedTopicGroupsGraph(t, executor, 40, 10)
	for i := 0; i < 5; i++ {
		_, err := executor.Execute(context.Background(), heavyCollectQuery, nil)
		require.Error(t, err)
		requirePoolsEmpty(t, "nornic")
		_, err = executor.Execute(context.Background(), topicGroupsQuery, nil)
		require.NoError(t, err)
		requirePoolsEmpty(t, "nornic")
		_, err = executor.Execute(context.Background(), "UNWIND range(1, 5000) AS x WITH x % 50 AS k, collect(x) AS xs RETURN k, size(xs) ORDER BY k", nil)
		require.NoError(t, err)
		requirePoolsEmpty(t, "nornic")
	}
}

// TestKnownListsSizeCollectedListsOnce: a list collect() counted is sized
// from what it counted where rows keep it; the same values in a list built
// any other way are walked in full.
func TestKnownListsSizeCollectedListsOnce(t *testing.T) {
	testKnownListsSizeCollectedListsOnce(t)
}

func testKnownListsSizeCollectedListsOnce(t *testing.T) {
	// Simulate a previously selected test leaving a process-wide limit behind.
	ConfigureTransactionMemory(1, TransactionMemoryLimits{})
	resetTransactionMemory(t)
	tracker := newTestMemoryTracker("known")
	t.Cleanup(tracker.end)
	state := pipelineAggregateState{name: "collect", expression: "x", memory: memoryAccount{scope: &tracker.root}}
	for i := 0; i < 100; i++ {
		require.True(t, state.add(context.Background(), nil, pipelineRow{"x": strings.Repeat("z", 50)}))
	}
	collected, ok := state.result(context.Background(), nil)
	require.True(t, ok)
	list := collected.([]interface{})
	counted, known := tracker.knownListBytes(list)
	require.True(t, known)
	require.GreaterOrEqual(t, counted, estimateValueBytes(list)-int64(cap(list)-len(list))*valueSlotBytes)
	require.Equal(t, int64(pipelineRowExtraBytes+sliceHeaderBytes)+counted, estimateResultRowBytes([]interface{}{list}, tracker))

	copied := make([]interface{}, len(list))
	copy(copied, list)
	_, known = tracker.knownListBytes(copied)
	require.False(t, known, "a list built otherwise is walked")
	require.Equal(t, int64(pipelineRowExtraBytes+sliceHeaderBytes)+estimateValueBytes(copied), estimateResultRowBytes([]interface{}{copied}, tracker))
}

func TestKnownListsAfterPriorMemoryFailure(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	preservePooledTrackerMemoryLimit(t)
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1})
	executor := newTransactionMemoryExecutor(t)
	_, err := executor.Execute(context.Background(), heavyCollectQuery, nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)

	// Re-run the sizing assertions after a real production statement fails.
	// sync.Pool may discard entries, so this checks reset behavior without
	// claiming pointer identity.
	testKnownListsSizeCollectedListsOnce(t)
}
