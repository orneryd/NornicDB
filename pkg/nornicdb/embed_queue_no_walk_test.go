package nornicdb_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// walkCountingStore counts the walks over all nodes that the queue makes in a store of a server.
type walkCountingStore struct {
	*storage.BadgerEngine
	walks atomic.Int32
}

func (s *walkCountingStore) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if opts.WithEmbeddings {
		s.walks.Add(1)
	}
	return s.BadgerEngine.StreamNodesWithOptions(ctx, opts, visit)
}

func (s *walkCountingStore) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(storage.NodeID) bool) (*storage.Node, error) {
	return storage.FindAdmittedEmbeddingCandidate(ctx, s.BadgerEngine, admits)
}

// choosyProvider refuses each text with "bad" in it, and keeps one with "slow" until it is let go.
type choosyProvider struct {
	*dlqPublicProvider
	accepts atomic.Bool // everything
	letGo   chan struct{}

	mu    sync.Mutex
	asked []string
}

func (p *choosyProvider) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	p.mu.Lock()
	p.asked = append(p.asked, texts...)
	p.mu.Unlock()
	text := strings.Join(texts, " ")
	if strings.Contains(text, "slow") {
		select {
		case <-p.letGo:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if strings.Contains(text, "bad") && !p.accepts.Load() {
		return nil, &embed.ProviderError{Provider: "test", StatusCode: 400, Body: "refused"}
	}
	return p.dlqPublicProvider.EmbedBatch(ctx, texts)
}

func (p *choosyProvider) count(part string) (n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, text := range p.asked {
		if strings.Contains(text, part) {
			n++
		}
	}
	return n
}

// Texts wait for their next attempt, others are in work, and scans put the marks of all of them back
// into the pending index. Several workers look for more. They pass over those texts without reading all
// nodes with their vectors, for which the status and all workers would wait. No text is lost for that: not a new one,
// not one that is changed while it is in work or waits, and none over a restart.
func TestFailedTextsStartNoWalkOverAllNodes(t *testing.T) {
	disk, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	fixtureowner.Own(t, disk)
	disk.SetEmbeddingsEnabled(true)
	store := &walkCountingStore{BadgerEngine: disk}
	provider := &choosyProvider{dlqPublicProvider: &dlqPublicProvider{}, letGo: make(chan struct{})}
	start := func() *nornicdb.EmbedWorker {
		config := nornicdb.DefaultEmbedWorkerConfig()
		config.DeferWorkerStart, config.NumWorkers, config.EmbedBatchSize, config.MaxRetries, config.BatchDelay, config.TriggerDebounceDelay = true, 4, 1, 1000, 0, 0
		config.ProviderRetryBackoff, config.ProviderRetryBackoffMax = 20*time.Millisecond, 40*time.Millisecond
		worker := nornicdb.NewEmbedWorker(provider, store, config)
		t.Cleanup(worker.Close)
		worker.StartWorkers()
		return worker
	}
	worker := start()
	t.Cleanup(sync.OnceFunc(func() {
		select {
		case <-provider.letGo:
		default:
			close(provider.letGo)
		}
	}))
	eventually := func(done func() bool, what string) {
		for end := time.Now().Add(20 * time.Second); !done(); time.Sleep(5 * time.Millisecond) {
			require.True(t, time.Now().Before(end), what)
		}
	}
	add := func(id string) {
		_, err := disk.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Properties: map[string]any{"text": id}})
		require.NoError(t, err)
		worker.Enqueue(id)
	}
	change := func(id, text string) {
		node, err := disk.GetNode(t.Context(), storage.NodeID(id))
		require.NoError(t, err)
		after := *node
		after.Properties = map[string]any{"text": text}
		require.NoError(t, disk.UpdateNode(t.Context(), storage.NodeUpdateRequest{Before: node, After: &after}))
		worker.Enqueue(id)
	}
	without := func() (ids []string) {
		require.NoError(t, disk.StreamNodesWithOptions(t.Context(), storage.StreamNodesOptions{WithEmbeddings: true}, func(node *storage.Node) error {
			if len(node.ChunkEmbeddings) == 0 {
				ids = append(ids, string(node.ID))
			}
			return nil
		}))
		slices.Sort(ids)
		return ids
	}
	for _, id := range []string{"one:slow-changed", "one:slow-deleted", "two:bad", "two:bad-mended", "one:good"} {
		add(id)
	}
	eventually(func() bool {
		return provider.count("slow") == 2 && worker.Stats().Failed >= 4 && worker.Stats().Processed == 1
	}, "two texts in work and two that were refused")

	for i := range 30 {
		_, err := disk.RefreshPendingEmbeddings(t.Context()) // it marks all that have no vector
		require.NoError(t, err)
		add(fmt.Sprintf("%s:new-%d", []string{"one", "two", "three"}[i%3], i))
		switch i {
		case 10:
			change("one:slow-changed", "the second text")
			change("two:bad-mended", "accepted now")
		case 15:
			require.NoError(t, disk.DeleteNode(t.Context(), "one:slow-deleted"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.Zero(t, store.walks.Load(), "the queue has walked over all nodes")

	close(provider.letGo)
	eventually(func() bool { return slices.Equal(without(), []string{"two:bad"}) && worker.Stats().Pending == 1 }, "a text is left without a vector")
	require.Positive(t, provider.count("the second text"), "the vector is of the first text")
	require.Positive(t, provider.count("accepted now"))

	worker.Close()
	provider.accepts.Store(true)
	worker = start()
	eventually(func() bool { return len(without()) == 0 && worker.Stats().Pending == 0 }, "a text is left after the restart")
	require.Zero(t, store.walks.Load())
}
