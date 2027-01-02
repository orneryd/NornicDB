package nornicdb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// meanwhileStore lets a test act at the exact moments between which the queue decides and has
// its decision carried out. Each hook runs once.
type meanwhileStore struct {
	*idleCountingEngine
	found    func()       // the search has returned the node, and the queue has not read it
	reading  func() error // the queue reads it
	saving   func()       // its result is about to be saved
	removing func()       // the queue has decided that the mark goes, and it is still there
}

func once(hook *func()) {
	if run := *hook; run != nil {
		*hook = nil
		run()
	}
}

func (s *meanwhileStore) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(storage.NodeID) bool) (*storage.Node, error) {
	node, err := storage.FindAdmittedEmbeddingCandidate(ctx, s.Engine, admits)
	if node != nil {
		once(&s.found)
	}
	return node, err
}

func (s *meanwhileStore) ReadPendingEmbeddingCount(ctx context.Context, accept func([]byte) bool) (int, error) {
	return storage.ReadPendingEmbeddingCount(ctx, s.Engine, accept)
}

func (s *meanwhileStore) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if read := s.reading; read != nil {
		s.reading = nil
		if err := read(); err != nil {
			return nil, err
		}
	}
	return s.Engine.GetNode(ctx, id)
}

func (s *meanwhileStore) UpdateNodeEmbeddingSidecar(ctx context.Context, node *storage.Node) error {
	once(&s.saving)
	return s.idleCountingEngine.UpdateNodeEmbeddingSidecar(ctx, node)
}

func (s *meanwhileStore) MarkNodeEmbedded(seen storage.EmbeddingMark) bool {
	once(&s.removing)
	return s.idleCountingEngine.MarkNodeEmbedded(seen)
}

func (s *meanwhileStore) AddToPendingEmbeddings(id storage.NodeID) {
	once(&s.removing) // the store may find that the mark goes
	s.Engine.(interface{ AddToPendingEmbeddings(storage.NodeID) }).AddToPendingEmbeddings(id)
}

// A decision of the queue about a node is carried out a moment after it was made. A text that is
// written in between is embedded all the same: nothing wakes the queue for it here, and no scan
// runs. There is a case for each place where the queue has a mark removed.
func TestATextWrittenBeforeAMarkIsRemovedIsEmbedded(t *testing.T) {
	const id, newer = storage.NodeID("n"), "the newer text"
	type step struct {
		t      *testing.T
		store  *meanwhileStore
		worker *EmbedWorker
	}
	node := func(content, label string) *storage.Node {
		return &storage.Node{ID: id, Labels: []string{label}, Properties: map[string]any{"content": content}}
	}
	update := func(s step, content, label string) {
		require.NoError(s.t, s.store.Engine.UpdateNode(context.Background(), storage.NodeUpdateRequest{After: node(content, label)}))
	}
	remove := func(s step) { require.NoError(s.t, s.store.Engine.DeleteNode(context.Background(), id)) }
	writeNewer := func(s step) { update(s, newer, "Doc") }
	createNewer := func(s step) {
		_, err := s.store.Engine.CreateNode(context.Background(), node(newer, "Doc"))
		require.NoError(s.t, err)
	}
	failed := errors.New("the provider has refused it for good")
	for name, run := range map[string]func(step){
		"the node is left out": func(s step) {
			s.store.found = func() { update(s, "the first text", "_Hidden") }
			s.store.removing = func() { writeNewer(s) }
			s.worker.processNextBatch()
		},
		"the node is gone": func(s step) {
			s.store.found = func() { remove(s) }
			s.store.removing = func() { createNewer(s) }
			s.worker.processNextBatch()
		},
		"the node goes to work": func(s step) {
			s.store.removing = func() { writeNewer(s) }
			s.worker.processNextBatch()
		},
		"the node can't be read": func(s step) {
			s.store.found = func() { s.store.reading = func() error { return errors.New("this node can't be read now") } }
			s.store.removing = func() { writeNewer(s) }
			s.worker.processNextBatch()
		},
		"the node is gone when its vectors are saved": func(s step) {
			s.store.saving = func() {
				remove(s)
				s.store.removing = func() { createNewer(s) }
			}
			s.worker.processNextBatch()
		},
		"the node is gone when it is given up": func(s step) {
			remove(s)
			s.store.removing = func() { createNewer(s) }
			s.worker.markNodeEmbeddingFailed(context.Background(), id, failed)
		},
		"the node is gone when its failure is saved": func(s step) {
			s.store.saving = func() {
				remove(s)
				s.store.removing = func() { createNewer(s) }
			}
			s.worker.markNodeEmbeddingFailed(context.Background(), id, failed)
		},
		"the node lets another one go first": func(s step) {
			s.worker.claimMu.Lock()
			s.worker.noteWrittenLocked(id)
			s.worker.claimMu.Unlock()
			s.store.removing = func() { writeNewer(s) }
			s.worker.processNextBatch()
		},
		"the node waits for its next attempt": func(s step) {
			s.worker.claimMu.Lock()
			stored, err := s.worker.embeddingSnapshot(id)
			require.NoError(s.t, err)
			s.worker.recordNodeFailureLocked(stored, errors.New("the provider is away"))
			s.worker.nodeRetries[id].retryAt = time.Now().Add(time.Hour)
			s.worker.claimMu.Unlock()
			s.store.removing = func() { writeNewer(s) }
			s.worker.processNextBatch()
		},
		"the node is in work already": func(s step) {
			claimed, err := s.worker.claimNextNode()
			require.NoError(s.t, err)
			require.NotNil(s.t, claimed)
			s.store.AddToPendingEmbeddings(id)
			s.store.removing = func() { writeNewer(s) }
			again, err := s.worker.claimNextNode()
			require.NoError(s.t, err)
			require.Nil(s.t, again)
			s.worker.releaseNodeClaim(id)
		},
	} {
		t.Run(name, func(t *testing.T) {
			base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			base.SetEmbeddingsEnabled(true)
			store := &meanwhileStore{idleCountingEngine: &idleCountingEngine{Engine: storage.NewNamespacedEngine(base, "idle")}}
			config := DefaultEmbedWorkerConfig()
			config.NumWorkers, config.DeferWorkerStart, config.BatchDelay = 1, true, 0
			provider := &textRecorder{staticTestEmbedder: staticTestEmbedder{dims: 8}}
			worker := NewEmbedWorker(provider, store, config) // its workers do not run: the test makes each step
			t.Cleanup(worker.Close)
			_, err := store.Engine.CreateNode(t.Context(), node("the first text", "Doc"))
			require.NoError(t, err)

			run(step{t, store, worker})
			require.Nil(t, store.removing, "the case has not come to its place")
			require.Nil(t, store.found)
			require.Nil(t, store.saving)
			for range 10 {
				makeNodeSaveRetriesReady(worker)
				worker.processNextBatch()
			}
			stored, err := store.Engine.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, newer, stored.Properties["content"])
			require.True(t, provider.sent(newer), "the newer text was never sent")
			require.True(t, stored.HasChunkEmbeddings())
		})
	}
}

// The queue takes the mark of a node that is not embedded, like that of any other that it has
// seen. So the worker does not turn around it, and the nodes behind it have their turn. If the
// mark can't be taken, the worker looks again after a while. Once the node is to be embedded, by
// a write or a scan, it is embedded like any other.
func TestALeftOutNodeHoldsUpNobody(t *testing.T) {
	const first = "a-left-out"
	type step struct {
		t      *testing.T
		id     string // of the first node
		store  *keepingStore
		worker *EmbedWorker
		turns  func()
	}
	var admitted atomic.Bool
	hide := func(s step, hidden bool) {
		require.NoError(s.t, s.store.Engine.(storage.ManualSuppressionEngine).SetManualSuppression(s.t.Context(), storage.StoredEntityNodeKind, s.id, hidden))
	}
	write := func(s step) {
		admitted.Store(true)
		require.NoError(s.t, s.store.Engine.UpdateNode(s.t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: storage.NodeID(s.id), Labels: []string{"Doc"}, Properties: map[string]any{"content": first}}}))
	}
	hidden := func(s step) { admitted.Store(true); hide(s, true) }
	shown := func(s step) { hide(s, false); s.store.RefreshPendingEmbeddingsIndex() }
	for name, form := range map[string]struct {
		before, meanwhile, after func(step)
		whole                    bool // the queue has the whole store, as on a server, and no view of a database
	}{
		"the rule leaves it out": {after: write},
		// For the queue and for a view it is gone, and the store sees that it waits.
		"it is hidden":                {before: hidden, after: shown, whole: true},
		"it is hidden, behind a view": {before: hidden, after: shown},
		"its mark can't be taken": {
			before: func(s step) { s.store.stuck = true },
			meanwhile: func(s step) {
				require.True(s.t, s.worker.searchEndedEarly, "it looks again after a while")
				s.store.stuck = false
				s.turns()
			},
			after: write,
		},
	} {
		t.Run(name, func(t *testing.T) {
			admitted.Store(false)
			base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			base.SetEmbeddingsEnabled(true)
			store := &keepingStore{meanwhileStore: &meanwhileStore{idleCountingEngine: &idleCountingEngine{Engine: storage.NewNamespacedEngine(base, "idle")}}}
			prefix := ""
			if form.whole {
				store.Engine, prefix = base, "idle:"
			}
			config := DefaultEmbedWorkerConfig()
			config.NumWorkers, config.DeferWorkerStart, config.BatchDelay = 1, true, 0
			provider := &textRecorder{staticTestEmbedder: staticTestEmbedder{dims: 8}}
			worker := NewEmbedWorker(provider, store, config)
			t.Cleanup(worker.Close)
			worker.setEmbeddingDecision(func(asked storage.NodeID, node *storage.Node) embeddingDecision {
				if string(asked) == prefix+first && node != nil && !admitted.Load() {
					return embeddingLeftOut
				}
				return embeddingSend
			})
			for _, id := range []string{first, "b-behind", "c-behind"} { // the search finds them in this order
				idleTestCreate(t, store.Engine, prefix+id)
			}
			s := step{t, prefix + first, store, worker, func() {
				for n := 0; worker.processNextBatch(); n++ {
					require.Less(t, n, 20, "the worker turns without a pause")
				}
			}}
			if form.before != nil {
				form.before(s)
			}
			s.turns()
			if form.meanwhile != nil {
				form.meanwhile(s)
			}
			require.True(t, provider.sent("b-behind"))
			require.True(t, provider.sent("c-behind"))
			require.False(t, provider.sent(first))
			require.Zero(t, base.PendingEmbeddingsCount())
			form.after(s)
			s.turns()
			require.True(t, provider.sent(first))
		})
	}
}

// The mark alone says whether a text waits. A node whose vectors were reset waits again, although
// its text was sent a moment ago, and the nodes behind it have their turn as well.
func TestANodeWhoseVectorsWereResetIsEmbeddedAgain(t *testing.T) {
	store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	store.SetEmbeddingsEnabled(true)
	config := DefaultEmbedWorkerConfig()
	config.DeferWorkerStart, config.EmbedBatchSize, config.BatchDelay, config.ScanInterval = true, 1, 0, time.Hour
	worker := NewEmbedWorker(newMockEmbedder(), store, config)
	t.Cleanup(worker.Close)
	embedded := func(id storage.NodeID) *storage.Node {
		worker.processUntilEmpty()
		node, err := store.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.True(t, node.HasChunkEmbeddings(), id)
		return storage.CopyNode(node)
	}
	idleTestCreate(t, store, "db:a")
	reset := embedded("db:a")
	reset.ChunkEmbeddings, reset.EmbedMeta = nil, nil
	require.NoError(t, store.UpdateNodeEmbeddingSidecar(t.Context(), reset))
	idleTestCreate(t, store, "db:b")
	embedded("db:b")
	embedded("db:a")
	require.Zero(t, store.PendingEmbeddingsCount())
}

// keepingStore can fail to take the mark of the first node.
type keepingStore struct {
	*meanwhileStore
	stuck bool
}

func (s *keepingStore) MarkNodeEmbedded(seen storage.EmbeddingMark) bool {
	return !(s.stuck && seen.NodeID() == "idle:a-left-out") && s.meanwhileStore.MarkNodeEmbedded(seen)
}

// The question whether clients come first belongs to the server, or to a Go program
// (DB.SetEmbedQueueShouldYield). It is asked without a lock of the queue, so it can look at the
// queue itself. A claim holds the queue's lock meanwhile and asks whether it may take a node.
func TestTheQuestionForClientsMayLookAtTheQueue(t *testing.T) {
	store := &scannedStore{}
	config := DefaultEmbedWorkerConfig()
	config.NumWorkers, config.DeferWorkerStart = 1, true
	worker := NewEmbedWorker(newMockEmbedder(), store, config)
	asked, claiming := make(chan struct{}), make(chan struct{})
	worker.SetShouldYield(func() bool {
		close(asked)
		<-claiming
		return worker.Stats().Pending > 100
	})
	answered, claimed := make(chan embeddingTurn, 1), make(chan bool, 1)
	go func() { answered <- worker.turn() }()
	within(t, "the question", asked)
	go func() {
		worker.claimMu.Lock()
		defer worker.claimMu.Unlock()
		close(claiming)
		claimed <- worker.mayClaim()
	}()
	end := time.After(10 * time.Second)
	for range 2 {
		select {
		case may := <-claimed:
			require.True(t, may)
		case turn := <-answered:
			require.Equal(t, turnFree, turn)
		case <-end:
			t.Fatal("the question waits for the claim, and the claim for the question")
		}
	}
	worker.Close()
}
