package cypher

import (
	"context"
	"math"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"
	"weak"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Transaction memory limits (#1343), with Neo4j's settings and errors:
//
//   - db.memory.transaction.max limits one transaction of a database;
//   - db.memory.transaction.total.max limits all transactions of a database;
//   - dbms.memory.transaction.total.max limits all transactions of the process.
//
// Zero is unlimited for each. A statement's memory is an estimate in bytes,
// as Neo4j's MemoryTracker keeps one: the places where a statement's working
// set grows (materialized rows, aggregation groups and their collected
// lists, DISTINCT keys, path expansions, CALL subquery results) add the
// estimated size of what they keep (estimateValueBytes), not Go runtime
// statistics. A statement that would go over a limit fails with
// Neo.ClientError.General.TransactionOutOfMemoryError (its own limit) or
// Neo.TransientError.General.MemoryPoolOutOfMemoryError (a pool); its
// statement context is cancelled with that error, so every loop that
// already stops on cancellation stops, and the statement's memory goes back
// to the pools when it ends, whether it committed, rolled back or failed.
//
// An explicit transaction retains its staged storage charge across statements.
// With no limit configured nothing is tracked (transactionMemoryActive).

const (
	transactionMemoryMaxSetting       = "db.memory.transaction.max"
	databaseTransactionMemorySetting  = "db.memory.transaction.total.max"
	globalTransactionMemorySetting    = "dbms.memory.transaction.total.max"
	transactionMemoryLimitCode        = "Neo.ClientError.General.TransactionOutOfMemoryError"
	memoryPoolOutOfMemoryCode         = "Neo.TransientError.General.MemoryPoolOutOfMemoryError"
	transactionMemoryLimitGQLStatus   = "50N42"
	transactionMemoryReservationChunk = 1 << 20
)

// TransactionMemoryLimits are byte limits, 0 for unlimited.
type TransactionMemoryLimits struct {
	// TransactionMax is db.memory.transaction.max.
	TransactionMax int64
	// DatabaseTotalMax is db.memory.transaction.total.max.
	DatabaseTotalMax int64
}

// DatabaseTransactionMemoryLimits selects a database's own settings.
// A nil field inherits the current process default for that setting; a pointer
// to zero explicitly selects unlimited. Changes apply to new statements only.
// SetDatabaseTransactionMemoryLimits reads these values without retaining the
// pointers, so later caller edits cannot alter the installed configuration.
//
// Examples:
//
//	SetDatabaseTransactionMemoryLimits("analytics", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 30))})
//	SetDatabaseTransactionMemoryLimits("analytics", DatabaseTransactionMemoryLimits{}) // inherit both defaults
//	SetDatabaseTransactionMemoryLimits("analytics", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(0))}) // explicitly unlimited
type DatabaseTransactionMemoryLimits struct {
	TransactionMax   *int64
	DatabaseTotalMax *int64
}

// memoryPool is a byte pool transactions reserve from.
type memoryPool struct {
	setting string
	limit   atomic.Int64
	used    atomic.Int64
}

// reserve takes n bytes, or reports the pool's limit and use when n bytes
// would go over its limit.
func (p *memoryPool) reserve(n int64) (ok bool, limit, used int64) {
	return p.reserveAtLimit(n, p.limit.Load())
}

// reserveAtLimit keeps shared usage while honoring this statement's ceiling.
// A later configuration generation changes only new statements' ceilings.
func (p *memoryPool) reserveAtLimit(n, limit int64) (ok bool, ceiling, used int64) {
	for {
		used = p.used.Load()
		// Check by subtraction: used+n can wrap and falsely admit growth.
		if n < 0 || used < 0 || n > math.MaxInt64-used || (limit > 0 && n > limit-used) {
			return false, limit, used
		}
		if p.used.CompareAndSwap(used, used+n) {
			return true, limit, used
		}
	}
}

func (p *memoryPool) release(n int64) {
	if n != 0 {
		p.used.Add(-n)
	}
}

// databaseMemory retains independent override presence for each setting and
// the resolved numeric ceilings. Pool usage survives configuration changes.
type databaseMemory struct {
	transactionExplicit bool // guarded by transactionMemoryRegistry.mu
	databaseExplicit    bool // guarded by transactionMemoryRegistry.mu
	transactionMax      atomic.Int64
	pool                memoryPool
}

type transactionMemoryRegistry struct {
	global memoryPool

	mu        sync.RWMutex
	defaults  TransactionMemoryLimits
	databases map[string]*databaseMemory
}

var transactionMemory = &transactionMemoryRegistry{
	global:    memoryPool{setting: globalTransactionMemorySetting},
	databases: make(map[string]*databaseMemory),
}

// transactionMemoryActive is set while any limit is configured; without one
// statements track nothing.
var transactionMemoryActive atomic.Bool
var transactionMemoryTracked atomic.Int64

// ConfigureTransactionMemory sets dbms.memory.transaction.total.max (global)
// and refreshes each database setting that inherits its process default.
func ConfigureTransactionMemory(global int64, defaults TransactionMemoryLimits) {
	r := transactionMemory
	r.mu.Lock()
	defer r.mu.Unlock()
	r.global.limit.Store(nonNegativeBytes(global))
	r.defaults = TransactionMemoryLimits{TransactionMax: nonNegativeBytes(defaults.TransactionMax), DatabaseTotalMax: nonNegativeBytes(defaults.DatabaseTotalMax)}
	for _, database := range r.databases {
		if !database.transactionExplicit {
			database.transactionMax.Store(r.defaults.TransactionMax)
		}
		if !database.databaseExplicit {
			database.pool.limit.Store(r.defaults.DatabaseTotalMax)
		}
	}
	r.updateActiveLocked()
}

// SetDatabaseTransactionMemoryLimits replaces a database's override selection
// independently for each setting. Nil restores inheritance; a pointer to zero
// selects unlimited. Existing pools and running-statement ceilings are retained.
func SetDatabaseTransactionMemoryLimits(database string, limits DatabaseTransactionMemoryLimits) {
	r := transactionMemory
	r.mu.Lock()
	defer r.mu.Unlock()
	memory := r.databaseLocked(database)
	memory.transactionExplicit = limits.TransactionMax != nil
	memory.databaseExplicit = limits.DatabaseTotalMax != nil
	transactionMax, databaseMax := r.defaults.TransactionMax, r.defaults.DatabaseTotalMax
	if limits.TransactionMax != nil {
		transactionMax = nonNegativeBytes(*limits.TransactionMax)
	}
	if limits.DatabaseTotalMax != nil {
		databaseMax = nonNegativeBytes(*limits.DatabaseTotalMax)
	}
	memory.transactionMax.Store(transactionMax)
	memory.pool.limit.Store(databaseMax)
	r.updateActiveLocked()
}

// TransactionMemoryPoolUsage is the bytes the transactions of the process
// (global) and of database hold now.
func TransactionMemoryPoolUsage(database string) (global, databaseUsed int64) {
	r := transactionMemory
	r.mu.RLock()
	memory := r.databases[normalizedMemoryDatabase(database)]
	r.mu.RUnlock()
	if memory != nil {
		databaseUsed = memory.pool.used.Load()
	}
	return r.global.used.Load(), databaseUsed
}

func (r *transactionMemoryRegistry) databaseLocked(database string) *databaseMemory {
	database = normalizedMemoryDatabase(database)
	memory := r.databases[database]
	if memory == nil {
		memory = &databaseMemory{pool: memoryPool{setting: databaseTransactionMemorySetting}}
		memory.transactionMax.Store(r.defaults.TransactionMax)
		memory.pool.limit.Store(r.defaults.DatabaseTotalMax)
		r.databases[database] = memory
	}
	return memory
}

func (r *transactionMemoryRegistry) database(database string) *databaseMemory {
	r.mu.RLock()
	memory := r.databases[normalizedMemoryDatabase(database)]
	r.mu.RUnlock()
	if memory != nil {
		return memory
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.databaseLocked(database)
}

func (r *transactionMemoryRegistry) updateActiveLocked() {
	active := r.global.limit.Load() > 0 || r.defaults.TransactionMax > 0 || r.defaults.DatabaseTotalMax > 0
	for _, database := range r.databases {
		if active {
			break
		}
		active = database.transactionMax.Load() > 0 || database.pool.limit.Load() > 0
	}
	transactionMemoryActive.Store(active)
}

func normalizedMemoryDatabase(database string) string {
	if database == "" {
		return "nornic"
	}
	return database
}

func nonNegativeBytes(n int64) int64 {
	if n < 0 {
		return 0
	}
	return n
}

// transactionMemoryTracker is a running transaction's estimate: the bytes
// its running statement holds and the bytes it reserved from its pools.
type transactionMemoryTracker struct {
	// used includes required transient allocations and statement-resident
	// metadata leases. held is what the statement could do without
	// (hold); it lives as long as the prepared parts of an execution, not as long as
	// a nested execution that took it. The limits and reserved are about both (total).
	used     atomic.Int64
	held     atomic.Int64
	reserved atomic.Int64
	// statementResident is the part of used released by explicit leases,
	// rather than by a nested execution resetting its transient mark.
	statementResident atomic.Int64
	retained          int64 // storage-owned bytes between explicit statements; session-owned
	// epoch counts the ends of what held counts: what was held before one is gone
	// with it, and is not given back a second time. holders are what the executions
	// hold in this one, and crowded is set once it had to go (letHeldGo). Guarded by
	// mu.
	epoch   uint64
	holders []*heldMemory
	crowded bool
	// lettingGo makes who else is at the limit wait until the room is there.
	lettingGo     sync.Mutex
	limit         int64
	databaseLimit int64
	globalLimit   int64
	database      *databaseMemory
	// statement is cancelled with the failure, so the statement stops.
	statement *statementContext
	root      memoryScope
	tracked   bool // guarded by mu; one active registry owner

	mu      sync.Mutex // serializes pool reservations
	failure atomic.Pointer[transactionMemoryFailure]

	// known are the lists collect() built and counted, with their counted
	// size: rows that keep one size it from here instead of walking it
	// again (knownListBytes).
	knownMu   sync.Mutex
	known     [knownLists]knownList
	knownNext int
}

// knownList is a list collect() counted: its backing array, length and
// size. The weak identity preserves live handoffs without retaining discarded
// arrays merely for sizing. Only lists of knownListMin values or more are recorded; shorter
// ones are cheap to walk.
type knownList struct {
	data   weak.Pointer[interface{}]
	length int
	bytes  int64
}

const (
	knownLists   = 32
	knownListMin = 16
)

// noteList records a list collect() built, of bytes estimated bytes.
func (t *transactionMemoryTracker) noteList(values []interface{}, bytes int64) {
	t.knownMu.Lock()
	t.known[t.knownNext] = knownList{data: weak.Make(unsafe.SliceData(values)), length: len(values), bytes: bytes}
	t.knownNext = (t.knownNext + 1) % knownLists
	t.knownMu.Unlock()
}

// knownListBytes is the counted size of values when collect() built it.
func (t *transactionMemoryTracker) knownListBytes(values []interface{}) (int64, bool) {
	if t == nil || len(values) < knownListMin {
		return 0, false
	}
	data := unsafe.SliceData(values)
	t.knownMu.Lock()
	defer t.knownMu.Unlock()
	var size int64
	found := false
	for _, known := range t.known {
		if known.data.Value() == data && known.length == len(values) {
			size, found = known.bytes, true
			break
		}
	}
	runtime.KeepAlive(values)
	return size, found
}

// retireStatementLists drops identities of arrays owned only by a completed
// statement. Any array retained in its result is sized by the result owner.
func (t *transactionMemoryTracker) retireStatementLists() {
	t.knownMu.Lock()
	t.known = [knownLists]knownList{}
	t.knownNext = 0
	t.knownMu.Unlock()
}

// valueBytes is estimateValueBytes, with the lists collect() counted sized
// from what it counted.
func (t *transactionMemoryTracker) valueBytes(value interface{}) int64 {
	if list, ok := value.([]interface{}); ok {
		if bytes, known := t.knownListBytes(list); known {
			return bytes
		}
	}
	return estimateValueBytes(value)
}

type transactionMemoryFailure struct{ err error }

var transactionMemoryTrackers = sync.Pool{New: func() any {
	tracker := &transactionMemoryTracker{}
	tracker.root.tracker = tracker
	return tracker
}}

// beginTransactionMemory starts tracking the statement tx runs, when a
// limit is configured.
func (e *StorageExecutor) beginTransactionMemory(tx *runningTransaction, statement *statementContext) {
	tracker := tx.memory.Load()
	if !transactionMemoryActive.Load() && tracker == nil {
		return
	}
	// Capture all three limits under the configuration owner's lock. Pool
	// counters stay shared across generations, including retained staged writes.
	r := transactionMemory
	r.mu.Lock()
	database := r.databaseLocked(tx.database)
	transactionLimit := database.transactionMax.Load()
	databaseLimit := database.pool.limit.Load()
	globalLimit := r.global.limit.Load()
	r.mu.Unlock()
	// The process-wide active flag also covers limits on other databases.
	// Do not attach a tracker to a new transaction with no applicable limit;
	// an existing tracker keeps its retained staged-write charge until it ends.
	if tracker == nil && globalLimit == 0 && transactionLimit == 0 && databaseLimit == 0 {
		return
	}
	if tracker == nil {
		// Auto-commit statements return their tracker when they end
		// (runningStatement.done), so tracking allocates nothing per
		// statement.
		tracker = transactionMemoryTrackers.Get().(*transactionMemoryTracker)
		tracker.tracked = true
		transactionMemoryTracked.Add(1)
	}
	tracker.mu.Lock()
	tracker.database = database
	tracker.limit = transactionLimit
	tracker.databaseLimit = databaseLimit
	tracker.globalLimit = globalLimit
	tracker.statement = statement
	tracker.mu.Unlock()
	tracker.failure.Store(nil)
	tx.memory.Store(tracker)
}

// memoryFailure is the memory-limit error of the statement s registered,
// nil when it stayed within its limits.
func (s runningStatement) memoryFailure() error {
	if s.memory != nil {
		return s.memory.tracker.err()
	}
	if s.tx != nil {
		if tracker := s.tx.memory.Load(); tracker != nil {
			return tracker.err()
		}
	}
	return nil
}

// end returns the statement's memory to the pools. Serial metadata leases
// must already be closed before the tracker can be retired or reused.
func (t *transactionMemoryTracker) end() {
	t.mu.Lock()
	wasTracked := t.tracked
	t.tracked = false
	reserved := t.reserved.Swap(0)
	t.used.Store(0)
	t.statementResident.Store(0)
	t.nothingHeld()
	t.retained = 0
	t.statement = nil
	t.mu.Unlock()
	t.retireStatementLists()
	if reserved != 0 {
		t.database.pool.release(reserved)
		transactionMemory.global.release(reserved)
	}
	if wasTracked {
		transactionMemoryTracked.Add(-1)
	}
}

// settleStaged requires serial metadata leases to be closed, then replaces
// transient statement charges with the storage-owned
// staged-write estimate. It checks the overlap before releasing transient
// work, so an explicit transaction cannot hide retained writes between RUNs.
func (t *transactionMemoryTracker) settleStaged(staged int64) error {
	if t == nil {
		return nil
	}
	if staged > t.retained {
		if err := t.root.grow(staged - t.retained); err != nil {
			return err
		}
	}
	t.mu.Lock()
	reserved := t.reserved.Swap(staged)
	t.used.Store(staged)
	t.nothingHeld()
	t.retained = staged
	t.mu.Unlock()
	if reserved > staged {
		t.database.pool.release(reserved - staged)
		transactionMemory.global.release(reserved - staged)
	}
	return nil
}

func (t *transactionMemoryTracker) err() error {
	if failure := t.failure.Load(); failure != nil {
		return failure.err
	}
	return nil
}

// fail records the statement's failure (the first one stands) and cancels
// the statement with it.
func (t *transactionMemoryTracker) fail(err error) error {
	if !t.failure.CompareAndSwap(nil, &transactionMemoryFailure{err: err}) {
		return t.err()
	}
	t.mu.Lock()
	statement := t.statement
	t.mu.Unlock()
	if statement != nil {
		statement.cancel(err)
	}
	return err
}

// reserve covers used bytes with reservations from the database and global
// pools: a chunk ahead when the pools have room, or exactly what is needed.
func (t *transactionMemoryTracker) reserve(allocation int64) error {
	pool, ok, limit, poolUsed := t.reserveUsed()
	if !ok {
		t.letHeldGo()
		pool, ok, limit, poolUsed = t.reserveUsed()
	}
	if !ok {
		return t.fail(memoryLimitExceededError(memoryPoolOutOfMemoryCode, allocation, limit, poolUsed, pool.setting))
	}
	return nil
}

func (t *transactionMemoryTracker) reserveUsed() (failed *memoryPool, ok bool, limit, used int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	need := t.total() - t.reserved.Load()
	if need <= 0 {
		return nil, true, 0, 0
	}
	chunk := need
	if chunk < transactionMemoryReservationChunk {
		chunk = transactionMemoryReservationChunk
	}
	failed, ok, limit, used = t.reservePools(chunk)
	if !ok && chunk > need {
		failed, ok, limit, used = t.reservePools(need)
		chunk = need
	}
	if ok {
		t.reserved.Add(chunk)
	}
	return failed, ok, limit, used
}

func (t *transactionMemoryTracker) reservePools(n int64) (failed *memoryPool, ok bool, limit, used int64) {
	if ok, limit, used = t.database.pool.reserveAtLimit(n, t.databaseLimit); !ok {
		return &t.database.pool, false, limit, used
	}
	if ok, limit, used = transactionMemory.global.reserveAtLimit(n, t.globalLimit); !ok {
		t.database.pool.release(n)
		return &transactionMemory.global, false, limit, used
	}
	return nil, true, 0, 0
}

// memoryScope is what a statement holds; its memory goes back when the
// statement ends. An execution nested in the statement (a subquery run per
// row) gives back what it took when it ends (mark, releaseSince): the
// statement runs its nested executions one after another, so what the
// statement took since the nested execution started is that execution's.
type memoryScope struct {
	tracker *transactionMemoryTracker
}

// knownLists is the scope's record of the lists collect() counted, nil when
// nothing is tracked.
func (s *memoryScope) knownLists() *transactionMemoryTracker {
	if s == nil {
		return nil
	}
	return s.tracker
}

// mark is the scope's transient use for releaseSince, excluding
// statement-resident leases and optional prepared state.
func (s *memoryScope) mark() int64 {
	if s == nil {
		return 0
	}
	return s.tracker.used.Load() - s.tracker.statementResident.Load()
}

// releaseSince gives back what the scope took since mark and does not hold.
func (s *memoryScope) releaseSince(mark int64) {
	if s == nil {
		return
	}
	if n := s.mark() - mark; n > 0 {
		s.give(n)
	}
}

// total is what the limits look at. What changes one part reads the other afterwards, so
// of two changes at once the later one sees both.
func (t *transactionMemoryTracker) total() int64 {
	return t.used.Load() + t.held.Load()
}

// roomToHold reports whether n bytes more leave half of limit free; 0 is no limit.
func roomToHold(limit, used, n int64) bool {
	return limit <= 0 || n <= limit/2-used
}

// hold charges n bytes for something holder's execution can do without. It is the one
// question whether there is room for such a thing: it looks at the limits of the
// transaction, the database and the server, and says no, taking nothing and failing
// nobody, where one of them would be more than half used, and once what was held had
// to go.
func (t *transactionMemoryTracker) hold(holder *heldMemory, n int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	first := holder.tracker == nil
	if !first && (holder.tracker != t || holder.epoch != t.epoch) || t.crowded || t.err() != nil || !roomToHold(t.limit, t.total(), n) {
		return false
	}
	t.held.Add(n)
	total := t.total()
	need := max(total-t.reserved.Load(), 0)
	room := roomToHold(t.limit, total, 0) && roomToHold(t.databaseLimit, t.database.pool.used.Load(), need) && roomToHold(t.globalLimit, transactionMemory.global.used.Load(), need)
	if room && need > 0 {
		if _, room, _, _ = t.reservePools(need); room {
			t.reserved.Add(need)
		}
	}
	if !room {
		t.held.Add(-n)
		return false
	}
	if first {
		holder.tracker, holder.epoch = t, t.epoch
		t.holders = append(t.holders, holder)
	}
	return true
}

// letGo gives back n bytes held since epoch, unless what they were part of has ended.
func (t *transactionMemoryTracker) letGo(epoch uint64, n int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.epoch == epoch {
		t.held.Add(-n)
	}
}

// leave gives back all that holder has, and forgets it: an execution that has ended is
// not kept by the statement around it.
func (t *transactionMemoryTracker) leave(holder *heldMemory) {
	t.letGo(holder.epoch, holder.bytes)
	t.mu.Lock()
	defer t.mu.Unlock()
	if index := slices.Index(t.holders, holder); index >= 0 {
		t.holders = slices.Delete(t.holders, index, index+1)
	}
}

// letHeldGo ends what the executions of the statement hold, for something it needs that
// has reached a limit, and until the statement ends nothing is held again. The caller
// looks at the limit once more. Whoever watches a limit of the statement may call it
// while the statement runs, also on another goroutine, but holding no lock of a
// tracker, a heldMemory or a pipelineRuns: a set-up in use goes after its row, on the
// statement's own goroutine. Afterwards the tracker may serve another statement.
func (t *transactionMemoryTracker) letHeldGo() {
	t.lettingGo.Lock()
	defer t.lettingGo.Unlock()
	t.mu.Lock()
	holders := t.holders
	t.holders, t.crowded = nil, true
	t.mu.Unlock()
	for _, holder := range holders {
		holder.end()
	}
}

// nothingHeld begins another epoch: the caller, who has mu, ends all that is held.
func (t *transactionMemoryTracker) nothingHeld() {
	t.held.Store(0)
	t.epoch++
	t.holders, t.crowded = nil, false
}

// heldMemory is what one execution's plans hold, and the lists of the things that are
// charged. It ends with the plans, in whatever way they end, or before that when the
// statement needs the room. Something in use then is no longer charged, as if it had
// been set up for the one use, and goes after it.
type heldMemory struct {
	mu      sync.Mutex
	ended   bool
	tracker *transactionMemoryTracker // of the first charge
	epoch   uint64
	bytes   int64
	lists   []*pipelineRuns
}

// hold charges scope n bytes for a run of runs, if there is room; nothing is tracked
// without a limit, and then there is always room.
func (m *heldMemory) hold(scope *memoryScope, runs *pipelineRuns, n int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ended {
		return false
	}
	if scope == nil {
		return true
	}
	if !scope.tracker.hold(m, n) {
		return false
	}
	m.bytes += n
	if !runs.listed {
		runs.listed = true
		m.lists = append(m.lists, runs)
	}
	return true
}

// letGo gives n held bytes back, unless all of them are.
func (m *heldMemory) letGo(n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ended && m.tracker != nil {
		m.bytes -= n
		m.tracker.letGo(m.epoch, n)
	}
}

func (m *heldMemory) end() {
	m.mu.Lock()
	lists := m.lists
	m.lists, m.ended = nil, true
	if m.tracker != nil {
		m.tracker.leave(m)
	}
	m.tracker, m.bytes = nil, 0
	m.mu.Unlock()
	for _, runs := range lists {
		runs.close()
	}
}

type memoryScopeKey struct{}

// memoryScopeFromContext is the scope a statement's memory grows in, nil
// when nothing is tracked.
func memoryScopeFromContext(ctx context.Context) *memoryScope {
	if !transactionMemoryActive.Load() && transactionMemoryTracked.Load() == 0 {
		return nil
	}
	scope, _ := ctx.Value(memoryScopeKey{}).(*memoryScope)
	return scope
}

// memoryFailureFromContext is the memory-limit error of the statement ctx
// runs, nil when it stayed within its limits or nothing is tracked.
func memoryFailureFromContext(ctx context.Context) error {
	if scope := memoryScopeFromContext(ctx); scope != nil {
		return scope.tracker.err()
	}
	return nil
}

// grow adds n estimated bytes, or fails the statement when they go over a
// limit. Operators that grow per row or per value use a memoryAccount.
func (s *memoryScope) grow(n int64) error {
	if s == nil || n <= 0 {
		return nil
	}
	return s.add(n, n)
}

// add takes n bytes for an allocation of allocation bytes (n includes the
// credit an account takes ahead): a limit's error names the allocation.
func (s *memoryScope) add(n, allocation int64) error {
	_, err := s.addCharged(n, allocation)
	return err
}

// addCharged reports this allocation's exact contribution at the canonical
// CAS boundary. A refusal after the CAS still owns n bytes; an existing
// failure or overflow owns none. Other worker accounts may grow concurrently.
func (s *memoryScope) addCharged(n, allocation int64) (int64, error) {
	t := s.tracker
	if err := t.err(); err != nil {
		return 0, err
	}
	for {
		previous := t.used.Load()
		if held := t.held.Load(); n <= 0 || previous < 0 || n > math.MaxInt64-previous-held {
			return 0, t.fail(memoryLimitExceededError(transactionMemoryLimitCode, allocation, t.limit, previous, transactionMemoryMaxSetting))
		}
		if t.used.CompareAndSwap(previous, previous+n) {
			break
		}
	}
	total := t.total()
	if t.limit > 0 && total > t.limit {
		t.letHeldGo()
		total = t.total()
	}
	if t.limit > 0 && total > t.limit {
		return n, t.fail(memoryLimitExceededError(transactionMemoryLimitCode, allocation, t.limit, total-n, transactionMemoryMaxSetting))
	}
	if total > t.reserved.Load() {
		return n, t.reserve(allocation)
	}
	return n, nil
}

// give returns n bytes an account took and didn't spend.
func (s *memoryScope) give(n int64) {
	s.tracker.used.Add(-n)
}

// withReadMemory lets storage reads charge the statement of ctx what they keep for
// themselves (storage.WithReadMemory).
func withReadMemory(ctx context.Context) context.Context {
	scope := memoryScopeFromContext(ctx)
	if scope == nil {
		return ctx
	}
	return storage.WithReadMemory(ctx, func(bytes int64) error {
		if bytes < 0 {
			scope.give(-bytes)
			return nil
		}
		taken, err := scope.addCharged(bytes, bytes)
		if err != nil {
			scope.give(taken) // the read ends and keeps nothing
		}
		return err
	})
}

// growRows adds the estimated size of rows (rowEstimator).
func (s *memoryScope) growRows(rows []pipelineRow) error {
	if s == nil {
		return nil
	}
	estimate := rowEstimator{known: s.tracker}
	var total int64
	for _, row := range rows {
		total += estimate.bytes(row)
	}
	return s.grow(total)
}

// memoryRetention owns statement metadata that outlives nested executions.
// Its charge is excluded from mark/releaseSince but uses the same limits and
// pool reservations as ordinary work. The caller must close every lease after
// its producers join and before settleStaged, tracker.end or tracker reuse.
// This component does not install an observer or provide that lifecycle hook.
//
// Calls on the same lease are serialized by its owner. Other worker accounts
// may change the tracker concurrently: addCharged identifies only this lease's
// allocation at the canonical CAS boundary. Nested cleanup and final close
// still run after the statement's producers have joined.
// A zero-value lease tracks nothing; close is idempotent.
type memoryRetention struct {
	scope *memoryScope
	held  int64
}

func (a *memoryRetention) grow(n int64) error {
	if a.scope == nil || n <= 0 {
		return nil
	}
	// A refusal after the canonical CAS still owns its charge; an existing
	// failure or overflow owns none. Never attribute another worker's growth.
	charged, err := a.scope.addCharged(n, n)
	a.held += charged
	a.scope.tracker.statementResident.Add(charged)
	return err
}

func (a *memoryRetention) close() {
	if a.scope == nil || a.held == 0 {
		return
	}
	a.give(a.held)
}

// give releases a successful allocation owned by this serial lease. It must
// never release a borrowed value or infer a refund from a failed allocation.
// The checked bound prevents a stale/double receipt from erasing another charge.
func (a *memoryRetention) give(n int64) {
	if a.scope == nil {
		return
	}
	if n < 0 || n > a.held {
		panic("memory retention release exceeds owned charge")
	}
	a.scope.tracker.statementResident.Add(-n)
	a.scope.give(n)
	a.held -= n
}

// memoryAccountChunk is the most credit an account takes ahead at once.
const memoryAccountChunk = 64 << 10

// memoryAccount is one operator's share of its scope, used by one
// goroutine, as Neo4j's local memory tracker is: it spends a local credit
// without atomic operations and takes more from its scope only when the
// credit runs out. A refill takes ahead at most what the account spent so
// far, up to memoryAccountChunk, so an account that is never closed holds
// no more unspent credit than it spent. Near the per-transaction limit a
// refill takes exactly what the allocation needs: the limit stays exact.
// The zero value with a nil scope tracks nothing.
type memoryAccount struct {
	scope  *memoryScope
	credit int64
	spent  int64
}

// grow spends n estimated bytes, or fails the statement when they go over
// a limit.
func (a *memoryAccount) grow(n int64) error {
	if a.scope == nil || n <= 0 {
		return nil
	}
	if n <= a.credit {
		a.credit -= n
		a.spent += n
		return nil
	}
	return a.refill(n)
}

// growValue spends the estimated size of value.
func (a *memoryAccount) growValue(value interface{}) error {
	if a.scope == nil {
		return nil
	}
	// The common values first, without estimateValueBytes' whole switch.
	switch v := value.(type) {
	case int64, float64, bool:
		return a.grow(valueSlotBytes)
	case string:
		return a.grow(valueSlotBytes + stringHeaderBytes + int64(len(v)))
	}
	return a.grow(estimateValueBytes(value))
}

// growTuple spends extra bytes plus the estimated size of each of values: a
// DISTINCT or grouping index retains the tuple's values themselves.
func (a *memoryAccount) growTuple(values []interface{}, extra int64) error {
	if a.scope == nil {
		return nil
	}
	if err := a.grow(extra); err != nil {
		return err
	}
	for _, value := range values {
		if err := a.growValue(value); err != nil {
			return err
		}
	}
	return nil
}

func (a *memoryAccount) refill(n int64) error {
	need := n - a.credit
	ahead := a.spent
	if ahead > memoryAccountChunk {
		ahead = memoryAccountChunk
	}
	if limit := a.scope.tracker.limit; limit > 0 {
		if room := limit - a.scope.tracker.total() - need; ahead > room {
			ahead = max(room, 0)
		}
	}
	if err := a.scope.add(need+ahead, n); err != nil {
		return err
	}
	a.credit += ahead + need - n
	a.spent += n
	return nil
}

// noteList records the list this account's collect() built: what the
// account spent on its values, plus the list's own slot and capacity.
func (a *memoryAccount) noteList(values []interface{}) {
	if a.scope == nil || len(values) < knownListMin {
		return
	}
	a.scope.tracker.noteList(values, a.spent+valueSlotBytes+sliceHeaderBytes+int64(cap(values)-len(values))*valueSlotBytes)
}

// close returns the unspent credit.
func (a *memoryAccount) close() {
	if a.scope != nil && a.credit > 0 {
		a.scope.give(a.credit)
		a.credit = 0
	}
}

// handOver ends a nested execution that started at mark and whose caller
// keeps rows: what the execution took goes back, and the rows count. The
// tracker keeps its pool reservations until the statement ends.
func (s *memoryScope) handOver(mark int64, rows [][]interface{}) error {
	if s == nil {
		return nil
	}
	s.releaseSince(mark)
	var total int64
	for _, row := range rows {
		total += estimateResultRowBytes(row, s.tracker)
	}
	return s.grow(total)
}

// memoryLimitExceededError is Neo4j's error for an allocation of allocation
// bytes over limit, with used bytes in use, the limit being setting.
func memoryLimitExceededError(code string, allocation, limit, used int64, setting string) error {
	return localizedStatusError(code, transactionMemoryLimitGQLStatus, localization.CypherTransactionsMemoryLimitExceeded(
		formatMemoryBytes(allocation), formatMemoryBytes(limit), formatMemoryBytes(used), setting))
}

// formatMemoryBytes renders bytes as Neo4j's messages do: "512 B",
// "197.7 MiB", "1.0 GiB".
func formatMemoryBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return strconv.FormatInt(n, 10) + " B"
	}
	units := [...]string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	value := float64(n) / unit
	index := 0
	for value >= unit && index < len(units)-1 {
		value /= unit
		index++
	}
	return strconv.FormatFloat(value, 'f', 1, 64) + " " + units[index]
}
