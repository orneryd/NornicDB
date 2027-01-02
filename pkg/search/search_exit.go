package search

import (
	"sync"
)

// What was decided about a hit stands in one place, and nothing behind it decides again:
// searchSeveralQueryChunks for a question in several chunks, searchDecisions for a continued
// search, and for any other the outcome of its one rerank. Who is ahead of them only reports.

// because gives a reason for the answer: one that says more stays.
func (r *SearchResponse) because(reason SearchFallbackReason) {
	r.FallbackReason = strongerReason(r.FallbackReason, reason)
	r.FallbackTriggered = r.FallbackTriggered || r.FallbackReason != SearchFallbackNone
}

// MayBeKept reports whether a cache may keep this answer: not one that rests on something that
// failed - the rerank, the hybrid search, the embedding of the question - because it can be
// another the next time. A failure is never hidden by another reason.
func (r *SearchResponse) MayBeKept() bool {
	return fallbackReasonWeight(r.FallbackReason) < failedReasonWeight
}

// decided takes over what the one rerank of a search decided.
func (r *SearchResponse) decided(outcome rerankOutcome) {
	r.rerankApplied = outcome.Method == rerankMethodApplied
	r.rerankOrderOwned = true
	r.judged, r.rerankUnreachable = outcome.judged, outcome.unreachable
	if r.rerankApplied {
		r.SearchMethod = rerankedMethod(r.SearchMethod)
	}
	r.because(outcome.FallbackReason)
}

// searchDecisions is what a continued search has found and decided so far. A step only adds
// to it: one that finds nothing, finds other hits, isn't fused or has no reranker any more
// changes nothing about the hits before. It lives and grows with the stream.
type searchDecisions struct {
	mu        sync.RWMutex
	execution *continuationExecution
	hits      []SearchResult      // as they were first found or decided, in the order to show them
	known     map[string]struct{} // the hits by ID
	rejected  map[string]struct{} // what a minimum rejected, nil for none
	last      *SearchResponse     // the last step without its hits; method and reason are those of the whole search
	applied   bool
	reason    SearchFallbackReason // of all steps and reranks so far
}

// rerankStep reranks the new hits of a step and gives the outcome of each window to decide.
type rerankStep func(fresh []SearchResult, decide func(window []SearchResult, outcome rerankOutcome)) error

// take adds what a step found, all of it once the step has succeeded, and nothing of one that is
// cancelled. rerank decides about the new hits of a fused step; nil is a search without one.
// latest is a search that shows only its last step's hits and decides nothing about them: they
// are taken as they are. Hits, method, reason and how far the search is change together.
func (d *searchDecisions) take(step continuationStep, response *SearchResponse, latest bool, rerank rerankStep) error {
	type decision struct {
		window  []SearchResult
		outcome rerankOutcome
	}
	var decisions []decision
	if rerank != nil && response.fusedOrder {
		var fresh []SearchResult
		for index := range response.Results {
			if !d.has(searchResultID(response.Results[index])) {
				fresh = append(fresh, response.Results[index])
			}
		}
		if err := rerank(fresh, func(window []SearchResult, outcome rerankOutcome) {
			decisions = append(decisions, decision{window, outcome})
		}); err != nil {
			return err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	before, found := len(d.hits), len(d.known)+len(d.rejected)
	d.reason = strongerReason(d.reason, response.FallbackReason)
	if latest {
		d.hits = response.Results
	} else if rerank == nil || !response.fusedOrder {
		for index := range response.Results {
			d.add(response.Results[index])
		}
	}
	for _, decided := range decisions {
		d.decide(decided.window, decided.outcome)
	}
	last := searchResponseMetadata(response)
	if added := len(d.known)+len(d.rejected) > found; rerank != nil && before > 0 && (!added || !response.fusedOrder) {
		last.SearchMethod = d.last.SearchMethod // the hits before keep the name of what ordered them
	} else if d.applied {
		last.SearchMethod = rerankedMethod(last.SearchMethod)
	}
	last.FallbackReason = d.reason // the response's own is in it, and of equal ones the first stays
	last.FallbackTriggered = last.FallbackTriggered || d.reason != SearchFallbackNone
	d.last = last
	d.execution.observe(step, response, len(d.hits))
	return nil
}

// admitted are the hits that the cursor will give, once a step is decided and observed. It holds no
// others as long as it is open, no room that append left, and no IDs when no step follows. Each
// step goes twice as deep, so the list is copied a few times only. The caller holds the lock.
func (d *searchDecisions) admitted() []SearchResult {
	if count := d.execution.resultCount; cap(d.hits) > count {
		d.hits = append(make([]SearchResult, 0, count), d.hits[:count]...)
	}
	if d.execution.status.terminal {
		d.known, d.rejected = nil, nil
	}
	return d.hits
}

// has reports whether the hit was found before, kept or rejected. Only take and decide change
// that, one after the other.
func (d *searchDecisions) has(id string) bool {
	_, known := d.known[id]
	_, rejected := d.rejected[id]
	return known || rejected
}

// add keeps a hit, unless the search has it already, also from the same step. The caller holds
// the lock.
func (d *searchDecisions) add(hit SearchResult) {
	if d.has(searchResultID(hit)) {
		return
	}
	if d.known == nil {
		d.known = make(map[string]struct{})
	}
	d.known[searchResultID(hit)] = struct{}{}
	d.hits = append(d.hits, compactContinuationResult(hit))
}

// decide keeps the outcome of the rerank of a window of new hits. The caller holds the lock.
func (d *searchDecisions) decide(window []SearchResult, outcome rerankOutcome) {
	for _, row := range outcome.rows {
		hit := window[row.index]
		hit.Score, hit.RerankScore = outcome.orderScore(row), row.verdict.Score
		d.add(hit)
	}
	for _, hit := range outcome.judged {
		if !hit.below || d.has(hit.id) {
			continue
		}
		if d.rejected == nil {
			d.rejected = make(map[string]struct{})
		}
		d.rejected[hit.id] = struct{}{}
	}
	d.applied = d.applied || outcome.Method == rerankMethodApplied
	d.reason = strongerReason(d.reason, outcome.FallbackReason)
}

// retainedBytes is what the decisions hold, rejected hits included.
func (d *searchDecisions) retainedBytes() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var bytes int64
	for index := range d.hits {
		bytes += compactContinuationResultBytes(d.hits[index])
	}
	for id := range d.rejected {
		bytes += int64(32 + len(id))
	}
	return bytes
}
