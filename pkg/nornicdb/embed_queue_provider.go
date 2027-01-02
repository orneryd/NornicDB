package nornicdb

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// maxProviderWait is the longest wait that a provider can ask for, and the longest own wait of
// a text whose failure is the provider's.
const maxProviderWait = 15 * time.Minute

// providerTurn says whether a provider is asked now, and with how many texts. It exists from a
// failure of the provider until full calls succeed again. The databases of one provider share it.
type providerTurn struct {
	provider embed.Background
	texts    int       // so many the next call may have
	until    time.Time // nobody asks it before; zero: no wait
	failedAt time.Time // the last failure
	failures int       // in a row that were the provider's
	alone    int       // in a row of a single text that nobody can judge
}

// turnOfLocked finds the turn of a provider and gives it to the databases of these nodes: one
// of them may have got another provider since.
func (ew *EmbedWorker) turnOfLocked(provider embed.Background, nodes []*storage.Node, create bool) (turn *providerTurn) {
	for _, known := range ew.providerTurns {
		if known.provider.Same(provider) {
			turn = known
			break
		}
	}
	if turn == nil && create {
		turn = &providerTurn{provider: provider}
	}
	for _, node := range nodes {
		database, _, _ := splitQualifiedID(string(node.ID))
		if turn == nil {
			delete(ew.providerTurns, database)
			continue
		}
		if ew.providerTurns == nil {
			ew.providerTurns = make(map[string]*providerTurn)
		}
		ew.providerTurns[database] = turn
	}
	return turn
}

// providerWaitLocked is when the provider of a node may be asked again; zero: now. The search
// for work passes over its whole database until then.
func (ew *EmbedWorker) providerWaitLocked(id storage.NodeID) time.Time {
	if len(ew.providerTurns) > 0 {
		database, _, _ := splitQualifiedID(string(id))
		if turn := ew.providerTurns[database]; turn != nil {
			return turn.until
		}
	}
	return time.Time{}
}

// endProviderWaitsLocked ends the waits that are over, and the one of ended. The search has
// dropped the texts of their databases from its list, and looks for them anew.
func (ew *EmbedWorker) endProviderWaitsLocked(now time.Time, ended *providerTurn) {
	over := func(turn *providerTurn) bool {
		return !turn.until.IsZero() && (turn == ended || !now.Before(turn.until))
	}
	for database, turn := range ew.providerTurns {
		if over(turn) {
			if engine, err := ew.storeOf(storage.NodeID(database + ":any")); err == nil {
				searchAnew(engine)
			}
		}
	}
	for _, turn := range ew.providerTurns {
		if over(turn) {
			turn.until = time.Time{}
		}
	}
}

// textsForCall is how many texts a call for this node's database may have, up to limit.
func (ew *EmbedWorker) textsForCall(id storage.NodeID, limit int) int {
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	database, _, _ := splitQualifiedID(string(id))
	if turn := ew.providerTurns[database]; turn != nil {
		limit = min(limit, turn.texts)
	}
	return limit
}

// wait is the time until the next call after so many failures of the provider. Where nobody
// knows whose the failures are, the second text in a row that fails alone begins a short one.
func (turn *providerTurn) wait(ew *EmbedWorker, failures int) time.Duration {
	switch {
	case turn.failures > 0:
		return ew.retryBackoff(failures)
	case turn.alone > 1:
		return ew.retryBackoff(1)
	}
	return 0
}

// beginCall is how many of these nodes may go to their provider in one call now. After a
// failure the first worker that wants to call goes. The others wait for what it finds, or as
// long as the next wait would be, if the provider takes longer.
func (ew *EmbedWorker) beginCall(provider embed.Background, nodes []*storage.Node) int {
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	if len(ew.providerTurns) == 0 || !ew.currentCallLocked(nodes) {
		return len(nodes)
	}
	turn, now := ew.turnOfLocked(provider, nodes, false), time.Now()
	switch {
	case turn == nil:
		return len(nodes)
	case now.Before(turn.until):
		return 0
	case len(nodes) > turn.texts:
		return turn.texts
	}
	if wait := turn.wait(ew, turn.failures+1); wait > 0 {
		turn.until = now.Add(wait)
	}
	return len(nodes)
}

// currentCallLocked reports whether the provider of these nodes is still the one they were
// claimed for.
func (ew *EmbedWorker) currentCallLocked(nodes []*storage.Node) bool {
	attempt := nodes[0].EmbeddingAttempt()
	return attempt != nil && attempt.ProviderGeneration == ew.embeddingEpoch.Load()
}

// endCall notes what a call has said about the provider. An answer ends the wait, also one
// that refuses the text, unless the provider has failed since the call began.
func (ew *EmbedWorker) endCall(ctx context.Context, provider embed.Background, nodes []*storage.Node, began time.Time, err error) {
	fault := embed.FaultOf(err)
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	if ctx.Err() != nil || !ew.currentCallLocked(nodes) {
		return
	}
	if err == nil || fault == embed.FaultOfText {
		if len(ew.providerTurns) == 0 {
			return
		}
		turn := ew.turnOfLocked(provider, nodes, false)
		if turn == nil || began.Before(turn.failedAt) {
			return
		}
		ew.endProviderWaitsLocked(time.Now(), turn)
		turn.failures, turn.alone = 0, 0
		turn.texts *= 2
		if turn.texts >= ew.config.EmbedBatchSize {
			maps.DeleteFunc(ew.providerTurns, func(_ string, other *providerTurn) bool { return other == turn })
		}
		ew.signalAllWorkers()
		return
	}
	turn, now := ew.turnOfLocked(provider, nodes, true), time.Now()
	if !began.Before(turn.failedAt) { // else it failed at the same time as another
		if fault == embed.FaultOfProvider {
			turn.failures++
		} else if len(nodes) == 1 {
			turn.alone++
		}
	}
	turn.texts, turn.failedAt = 1, now
	asked, _ := retryDelay(err)
	wait := max(turn.wait(ew, turn.failures), min(asked, maxProviderWait))
	if until := now.Add(wait); wait > 0 && until.After(turn.until) {
		turn.until = until
	}
	fmt.Printf("⚠️ The embedding provider failed for %d nodes, which stay pending; it is asked again in %s: %s\n", len(nodes), max(time.Until(turn.until), 0).Round(time.Second), compactWorkerError(err, 300))
}

// stepBehind has a node that failed alone, and not for its own sake, wait behind the others. It
// is never given up, and its wait grows with the time since its first failure: without an end if
// nobody can know whose the failure is, as there can be many such texts for good.
func (ew *EmbedWorker) stepBehind(node *storage.Node, failure error) (progressed bool) {
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	if !ew.validNodeClaimLocked(node.ID) || ew.ctx.Err() != nil {
		return false
	}
	progressed = ew.nodeRetries[node.ID] == nil
	ew.recordNodeFailureLocked(node, failure)
	state := ew.nodeRetries[node.ID]
	state.uncounted++
	wait := max(time.Until(state.retryAt), time.Since(state.since)/8)
	if embed.FaultOf(failure) == embed.FaultOfProvider {
		wait = min(wait, maxProviderWait)
	}
	state.retryAt = time.Now().Add(wait)
	fmt.Printf("⚠️ Failed to embed node %s, it stays pending and is tried again in %s at the earliest: %s\n", node.ID, wait.Round(time.Second), compactWorkerError(failure, 300))
	return progressed
}
