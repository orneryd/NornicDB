package search

import (
	"context"
	"errors"
	"iter"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/storage"
)

type candidateMemoryKey struct{}

// candidateMemory is what a search's filter decided of each candidate. A search
// asks for candidates in rounds: its two branches, wider steps of each, the chunks
// of a long query and, for a cursor, deeper pages. Each round begins with
// candidates of the round before. The memory is asked before a node is read, so
// that each candidate is read and judged once.
//
// It belongs to one question: to one set of options and one request, or to one ranked
// cursor for as long as the graph does not change (candidateMemories). Every search
// begins its own (Service.withCandidates), so one that a predicate or a reranker of another
// search asks neither waits for the decisions of that one nor makes any for it.
type candidateMemory struct {
	mu        sync.Mutex
	decisions map[storage.NodeID]*candidateDecision
	// order holds the candidates as they were asked about, round by round.
	order [][]storage.NodeID
	// gone counts the hits that were gone when they were read and have left the indexes.
	gone atomic.Int64
	// graph is the state of the graph in which the filter decided: the one before the first
	// of the decisions, or an unknown one.
	graph graphState
	begun sync.Once
	// readsLabels is whether the filter takes the labels from the store, not from the
	// index, which can be behind it. A ranking is asked again with it: the index would
	// name a hit again whose label is gone.
	readsLabels bool
}

// candidateDecision is final once its round is settled. A search over many candidates
// holds one for each, so it is small.
type candidateDecision struct {
	round *candidateRound
	// node is an admitted node that Where has seen, whole. A hit needs no other
	// read then.
	node *storage.Node
	// exists is whether the candidate was there and visible, and admitted whether
	// the filter lets it through. Neither says anything until decided.
	decided, exists, admitted bool
}

// candidateRound is the judging of the candidates that a round was the first to ask about.
type candidateRound struct {
	// settled is closed when all of them are decided, or err is why the others are not.
	settled chan struct{}
	err     error
}

// failure is why the candidate was not decided, once its round is settled.
func (decision *candidateDecision) failure() error {
	if decision.decided {
		return nil
	}
	return decision.round.err
}

var errCandidateUndecided = errors.New("search candidate was not decided")

// settledRound is the round of a decision that needed no judging.
var settledRound = func() *candidateRound {
	round := &candidateRound{settled: make(chan struct{})}
	close(round.settled)
	return round
}()

// withCandidates begins the question of opts under ctx. Its memory is the one opts share
// with the other searches of the question, or a new one, and never the one on ctx, which
// belongs to a search that this one is asked inside of.
func (s *Service) withCandidates(ctx context.Context, opts *SearchOptions) context.Context {
	memory := opts.candidates
	if memory == nil {
		memory = &candidateMemory{}
	}
	memory.begunIn(graphStateOf(s.engine))
	if len(opts.Types) > 0 && !memory.readsLabels && s.nodesPending() {
		// The index says of what type a candidate is, and it is behind the graph.
		memory.graph = graphState{}
	}
	return withMemory(ctx, memory)
}

// inQuestion is ctx when it belongs to a question already, and begins that of opts otherwise.
func (s *Service) inQuestion(ctx context.Context, opts *SearchOptions) context.Context {
	if _, begun := ctx.Value(candidateMemoryKey{}).(*candidateMemory); begun {
		return ctx
	}
	return s.withCandidates(ctx, opts)
}

// begunIn says in which state of the graph the memory begins.
func (m *candidateMemory) begunIn(graph graphState) { m.begun.Do(func() { m.graph = graph }) }

func withMemory(ctx context.Context, memory *candidateMemory) context.Context {
	return context.WithValue(ctx, candidateMemoryKey{}, memory)
}

// candidatesOf is the memory of the question under ctx, a new one outside of one.
func candidatesOf(ctx context.Context) *candidateMemory {
	if memory, ok := ctx.Value(candidateMemoryKey{}).(*candidateMemory); ok {
		return memory
	}
	return &candidateMemory{}
}

// decide returns the decision of each of ids. Those nobody has asked about are
// judged by judge, together; for those another branch is judging it waits. An error
// is every asker's error.
func (m *candidateMemory) decide(ctx context.Context, ids []storage.NodeID, judge func(ids []storage.NodeID, settle func(index int, decision candidateDecision)) error) ([]*candidateDecision, error) {
	decisions, mine, own := m.claim(ids)
	if len(mine) > 0 {
		if err := judgeCandidates(mine, own, judge); err != nil {
			return nil, err
		}
	}
	for _, decision := range decisions {
		select {
		case <-decision.round.settled:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if err := decision.failure(); err != nil {
			return nil, err
		}
	}
	return decisions, ctx.Err()
}

// claim returns the decision of each of ids and, of those nobody has asked about, the
// IDs and the decisions, which the caller has to make.
func (m *candidateMemory) claim(ids []storage.NodeID) (decisions []*candidateDecision, mine []storage.NodeID, own []candidateDecision) {
	decisions = make([]*candidateDecision, len(ids))
	var round *candidateRound
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.decisions == nil {
		m.decisions = make(map[storage.NodeID]*candidateDecision, len(ids))
	}
	for index, id := range ids {
		decision, asked := m.decisions[id]
		if !asked {
			if own == nil { // with room for the rest, so that none moves
				mine, own, round = make([]storage.NodeID, 0, len(ids)-index), make([]candidateDecision, 0, len(ids)-index), &candidateRound{settled: make(chan struct{}), err: errCandidateUndecided}
			}
			own = append(own, candidateDecision{round: round})
			decision = &own[len(own)-1]
			m.decisions[id] = decision
			mine = append(mine, id)
		}
		decisions[index] = decision
	}
	if len(mine) > 0 {
		m.order = append(m.order, mine)
	}
	return decisions, mine, own
}

// judgeCandidates makes the decisions own of the candidates mine.
func judgeCandidates(mine []storage.NodeID, own []candidateDecision, judge func(ids []storage.NodeID, settle func(index int, decision candidateDecision)) error) error {
	round := own[0].round
	defer close(round.settled) // whatever ends the judging, nobody waits for it any longer
	err := judge(mine, func(index int, decision candidateDecision) {
		// round is not written again: others read it meanwhile.
		target := &own[index]
		target.exists, target.admitted, target.node, target.decided = decision.exists, decision.admitted, decision.node, true
	})
	if err != nil {
		round.err = err
	}
	return err
}

// used reports whether anything was asked about or kept yet.
func (m *candidateMemory) used() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.decisions) > 0
}

// admitted is the decision of candidate id when the filter let it through, nil
// otherwise.
func (m *candidateMemory) admitted(id storage.NodeID) *candidateDecision {
	m.mu.Lock()
	decision := m.decisions[id]
	m.mu.Unlock()
	if decision == nil {
		return nil
	}
	select {
	case <-decision.round.settled:
	default:
		return nil
	}
	if !decision.admitted {
		return nil
	}
	return decision
}

// keep remembers whole nodes that the search has read of its hits for another
// purpose, so that the hits need no second read.
func (m *candidateMemory) keep(ids []storage.NodeID, nodes []*storage.Node) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.decisions == nil {
		m.decisions = make(map[storage.NodeID]*candidateDecision, len(ids))
	}
	var added []storage.NodeID
	for index, id := range ids {
		if nodes[index] == nil {
			continue
		}
		if _, asked := m.decisions[id]; !asked {
			added = append(added, id)
		}
		m.decisions[id] = &candidateDecision{round: settledRound, decided: true, exists: true, admitted: true, node: nodes[index]}
	}
	if len(added) > 0 {
		m.order = append(m.order, added)
	}
}

// graphState is the state of a graph at some time.
type graphState struct {
	version uint64
	known   bool
}

func graphStateOf(engine storage.Engine) graphState {
	version, known, err := storage.ReadGraphMutationVersion(engine)
	return graphState{version: version, known: known && err == nil}
}

// and is the state when other is the same, and an unknown one otherwise.
func (state graphState) and(other graphState) graphState {
	if state != other {
		return graphState{}
	}
	return state
}

// unchanged reports whether engine is known to be in the state still.
func (state graphState) unchanged(engine storage.Engine) bool {
	return state.known && graphStateOf(engine) == state
}

// candidateMemories keeps one memory for the steps of a ranked cursor, as long as
// what it decided holds: the graph has not changed since, no node can fade from view
// without a change (searchVisibilityCacheSafe), and Where, if there is one, says that
// nothing else it read has changed.
//
// Between two steps it keeps no node, and of the decisions the first ones, those of the
// best ranked candidates, as many as maxCursorCandidateBytes hold.
type candidateMemories struct {
	memory *candidateMemory
	// bytes is what memory takes. Others ask for it during a step.
	bytes atomic.Int64
}

const (
	maxCursorCandidateBytes = 1 << 20
	// candidateDecisionBytes is what a decision takes beside its ID: itself, and its
	// places in the map and in the order.
	candidateDecisionBytes = 128
)

// step is the memory for the next step of a search with opts over engine. The caller
// ends the step with end, whatever way it goes. What a step decides is kept only when it
// would hold for another one: Where may have read what no other step sees, as the
// uncommitted writes of a transaction.
func (c *candidateMemories) step(ctx context.Context, engine storage.Engine, opts *SearchOptions) (memory *candidateMemory, end func()) {
	graph := graphStateOf(engine)
	lasting := func() bool {
		return graph.known && searchVisibilityCacheSafe(engine) && (opts.Where == nil || opts.WhereHolds != nil && opts.WhereHolds(ctx))
	}
	holds := lasting()
	memory = c.memory
	if memory == nil || !holds || graph != memory.graph {
		memory = &candidateMemory{}
		memory.begunIn(graph)
	}
	c.memory = nil
	return memory, func() {
		var kept *candidateMemory
		var bytes int64
		if holds && lasting() {
			kept, bytes = memory.withoutNodes(maxCursorCandidateBytes)
			kept.begunIn(graph)
		}
		c.memory = kept
		c.bytes.Store(bytes)
	}
}

// withoutNodes is a new memory of the first decisions of m that limit bytes hold, without
// their nodes and without those that failed. m stays as it is for whoever still asks it.
func (m *candidateMemory) withoutNodes(limit int64) (kept *candidateMemory, bytes int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ids []storage.NodeID
	for id := range candidatesInOrder(m.order) {
		size := int64(candidateDecisionBytes + len(id) + len(id)/8) // the allocator rounds up
		if bytes+size > limit {
			break
		}
		decision := m.decisions[id]
		select {
		case <-decision.round.settled:
		default:
			continue
		}
		if decision.decided {
			ids, bytes = append(ids, id), bytes+size
		}
	}
	kept = &candidateMemory{decisions: make(map[storage.NodeID]*candidateDecision, len(ids)), order: [][]storage.NodeID{make([]storage.NodeID, len(ids))}}
	decisions := make([]candidateDecision, len(ids))
	for index, id := range ids {
		decision := m.decisions[id]
		decisions[index] = candidateDecision{round: settledRound, decided: true, exists: decision.exists, admitted: decision.admitted}
		id = storage.NodeID(strings.Clone(string(id))) // not a part of a longer text
		kept.decisions[id], kept.order[0][index] = &decisions[index], id
	}
	return kept, bytes
}

func candidatesInOrder(rounds [][]storage.NodeID) iter.Seq[storage.NodeID] {
	return func(yield func(storage.NodeID) bool) {
		for _, round := range rounds {
			for _, id := range round {
				if !yield(id) {
					return
				}
			}
		}
	}
}
