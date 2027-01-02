package nornicdb

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	// minScanInterval is the shortest time between a scan and the next one that nobody has
	// asked for, and before a scan that has failed is repeated.
	minScanInterval = 30 * time.Second
	// pressureLook is how often a worker looks whether clients still come first. Nobody tells it.
	pressureLook = time.Second
	// untilTold is a wait that only a signal ends.
	untilTold = time.Duration(math.MaxInt64)
)

// embeddingTurn is what the workers may do now.
type embeddingTurn uint8

const (
	turnFree    embeddingTurn = iota
	turnPaused                // an administrator's pause: only a scan that was asked for, so that the nodes found count as waiting
	turnPressed               // clients come first: nothing, for a while
	turnHeld                  // a restore replaces the store, or the workers end: nothing, until told
)

// embeddingTurns is the one state that decides whether the workers may run, and when they go
// through the stores for nodes that need an embedding and have no mark. Both are decided under
// one lock, in the moment in which a scan begins: whoever has waited, or has looked before,
// asks again. One scan runs at a time. The next one by the clock, and the repetition of one that
// has failed, count from the end of the last. One that was asked for during a scan follows it at
// once, or 30 seconds later if that one has failed.
type embeddingTurns struct {
	mu      sync.Mutex
	holds   int           // of restores
	asked   bool          // a scan is wanted at once. A request that comes during a scan is for the next.
	wanted  bool          // the same, but not before minScanInterval after the last one
	running chan struct{} // of the scan that runs; closed at its end
	forAll  bool          // it was asked for, and the workers begin after it
	ended   time.Time     // the last scan
	failed  bool          // it can have missed nodes: its request is open again, for minScanInterval later
}

// ask wants a scan at once: at the start, for a store that was replaced, or a database that
// was switched on or has another rule. A write asks for none: its commit marks its node.
// Whoever asks signals the workers.
func (t *embeddingTurns) ask() {
	t.mu.Lock()
	t.asked = true
	t.mu.Unlock()
}

// want wants a scan soon, for a caller who may ask often.
func (t *embeddingTurns) want() {
	t.mu.Lock()
	t.wanted = true
	t.mu.Unlock()
}

// reset begins anew, as at the start. No worker runs.
func (t *embeddingTurns) reset() {
	t.mu.Lock()
	t.asked, t.failed, t.ended = true, false, time.Time{}
	t.mu.Unlock()
}

func (t *embeddingTurns) hold() {
	t.mu.Lock()
	t.holds++
	t.mu.Unlock()
}

// release ends a hold. The store may have been replaced, so it also asks for a scan.
func (t *embeddingTurns) release() {
	t.mu.Lock()
	t.holds--
	t.asked = true
	t.mu.Unlock()
}

// held reports whether a restore replaces the store. Whoever is about to claim or write a node
// asks it under claimMu, for which holdForRestore waits: then the work begins before the hold,
// and is waited for, or not at all.
func (t *embeddingTurns) held() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.holds > 0
}

// turn is what the workers may do now.
func (ew *EmbedWorker) turn() embeddingTurn {
	outside := ew.askOutside()
	ew.turns.mu.Lock()
	defer ew.turns.mu.Unlock()
	return ew.turnLocked(outside)
}

// turnLocked is the turn, where outside is what askOutside has just said.
func (ew *EmbedWorker) turnLocked(outside embeddingTurn) embeddingTurn {
	if ew.turns.holds > 0 || ew.ctx.Err() != nil {
		return turnHeld
	}
	return outside
}

// askOutside asks the server whether clients come first, and whether an administrator has
// paused the queue. It is never called under the lock of the state: these questions can look at
// the queue, and wait for it.
func (ew *EmbedWorker) askOutside() embeddingTurn {
	ew.mu.Lock()
	pressed := ew.shouldYield
	ew.mu.Unlock()
	switch {
	case pressed != nil && pressed():
		return turnPressed
	case ew.pausedByAdministrator():
		return turnPaused
	}
	return turnFree
}

// scanOccasion is what a worker is about to do when it asks whether a scan is due.
type scanOccasion uint8

const (
	scanBeforeWork scanOccasion = iota // only one that was asked for
	scanDuringWork                     // that, or the one by the clock
)

// dueLocked is the time until a scan is due. An administrator's pause leaves only one that was
// asked for.
func (t *embeddingTurns) dueLocked(occasion scanOccasion, paused bool, interval time.Duration) time.Duration {
	after := interval
	switch {
	case t.asked && !t.failed:
		return 0
	case t.asked || t.wanted:
		after = minScanInterval
	case paused || occasion == scanBeforeWork:
		return untilTold
	case t.ended.IsZero():
		return interval
	}
	return max(time.Until(t.ended.Add(after)), 0)
}

// mayClaim reports whether a node may be taken now. Clients that come first do not end a
// batch that has begun. The caller holds claimMu, as for held.
func (ew *EmbedWorker) mayClaim() bool {
	return !ew.turns.held() && !ew.pausedByAdministrator()
}

// rest is how long a worker sleeps that has nothing to do, if nobody tells it otherwise. While
// a scan runs, its own worker looks for the next one.
func (ew *EmbedWorker) rest() (embeddingTurn, time.Duration) {
	outside := ew.askOutside()
	ew.turns.mu.Lock()
	defer ew.turns.mu.Unlock()
	switch turn := ew.turnLocked(outside); {
	case turn == turnHeld:
		return turn, untilTold
	case turn == turnPressed:
		return turn, pressureLook
	case ew.turns.running != nil:
		return turn, untilTold
	default:
		return turn, ew.turns.dueLocked(scanDuringWork, turn == turnPaused, ew.scanInterval())
	}
}

// beginScan takes the scan if one is due and the workers may run it. If one runs that was asked
// for, the workers begin their work after it, because it could mark a node again that is in
// work: they wait for others and then decide everything anew.
func (ew *EmbedWorker) beginScan(occasion scanOccasion) (begun, asked bool, others <-chan struct{}) {
	outside := ew.askOutside()
	t := &ew.turns
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.running != nil {
		if occasion == scanBeforeWork && t.forAll {
			return false, false, t.running
		}
		return false, false, nil
	}
	turn := ew.turnLocked(outside)
	if turn > turnPaused || t.dueLocked(occasion, turn == turnPaused, ew.scanInterval()) > 0 {
		return false, false, nil
	}
	asked = t.asked
	t.asked, t.wanted, t.forAll, t.running = false, false, asked, make(chan struct{})
	return true, asked, nil
}

func (t *embeddingTurns) endScan(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	close(t.running)
	t.running, t.ended, t.failed = nil, time.Now(), err != nil
	t.asked = t.asked || t.failed
}

func (ew *EmbedWorker) scanInterval() time.Duration {
	return max(ew.config.ScanInterval, minScanInterval)
}

// scanStores marks the nodes that need an embedding and have no mark, if a scan is due. It
// returns how many it has found, and the scan of another worker to wait for (beginScan).
func (ew *EmbedWorker) scanStores(occasion scanOccasion) (added int, others <-chan struct{}) {
	begun, asked, others := ew.beginScan(occasion)
	if !begun {
		return 0, others
	}
	var err error
	defer func() { ew.turns.endScan(err) }()
	if asked {
		ew.awaitQuestions() // a claim that has read a node as it was before still takes its mark
	}
	if _, indexed := ew.storage.(EmbeddingIndexManager); indexed {
		added, err = storage.RefreshPendingEmbeddings(ew.ctx, ew.storage)
		if err != nil && ew.ctx.Err() == nil {
			fmt.Printf("⚠️  Scan for nodes needing embeddings failed, it will be repeated: %s\n", compactWorkerError(err, 300))
		}
	}
	if asked {
		if _, err := ew.ParkedEmbeddingFailures(ew.ctx, 1); err != nil {
			fmt.Printf("⚠️  Failed to restore parked embedding count: %s\n", compactWorkerError(err, 300))
		}
	}
	return added, nil
}
