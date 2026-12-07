package search

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Tombstone-churn and concurrent-update experiment harness.
//
// This file is a measurement and a contract test, not product behavior: it adds
// no production path and changes none. Every number it reports is an experiment
// control, not an acceptance claim.
//
// Two workloads share one fixture:
//
//   - BenchmarkV155HNSWTombstoneChurn measures the public Service.Search
//     vector-only path over a CPU-built global HNSW graph at 5000 nodes and 128
//     dimensions with a request ef of 100, after 0, 25% and 50% of the corpus is
//     deleted. Deletions are applied between the measured loops through the
//     storage row and the Service index entry, and every state reports the
//     populations it actually served, its recall@10 against the independent
//     float64 oracle restricted to that state's live population, and its
//     per-request cost.
//   - TestV155HNSWConcurrentUpdatesKeepEveryLiveVectorSearchable runs four
//     readers and one writer over a published 1000-node graph and, once every
//     worker has joined, checks that the live population did not grow and that
//     each rewritten node's last vector is immediately its own nearest
//     neighbour.
//
// The corpus, the queries and the oracle come from the shared online HNSW
// harness (v155_online_hnsw_experiment_test.go): the same 128-dimensional
// seeded corpus vectors, the same independently seeded queries, and the same
// float64 cosine, page contract and recall helpers. The same unrestricted, namespace-prefixed fixture is reused; only live
// population and rebuild bookkeeping are added here.
//
// Production maintenance rebuilds are left enabled. The Service's HNSW
// maintenance loop ticks every NORNICDB_HNSW_MAINT_INTERVAL_MS (default 30000)
// and rebuilds the serving graph only when its tombstone ratio exceeds
// NORNICDB_HNSW_TOMBSTONE_REBUILD_RATIO (default 0.50) or its allocated
// overhead exceeds NORNICDB_HNSW_MAX_TOMBSTONE_OVERHEAD_FACTOR (default 2.0),
// and no more often than NORNICDB_HNSW_MIN_REBUILD_INTERVAL_SEC (default 60).
// This harness sets none of those variables, so it neither disables nor
// silences a rebuild. Its 0/25/50% states sit at or below the threshold - a
// ratio of exactly 0.50 does not trigger one, because the owner's test is
// `ratio <= threshold` - so a rebuild is not expected here. The served graph and
// the Service's rebuild stamp are reported with every state anyway, and no
// tombstone count in this file is asserted: a rebuild that does happen frees the
// tombstones, and the state then reports the counts of the graph serving it.

const (
	// v155ChurnCorpus is the tombstone experiment's fixed corpus size.
	v155ChurnCorpus = 5000
	// v155ChurnEf is the HNSW beam every request in this file asks for: the
	// request-level default this experiment pins.
	v155ChurnEf = 100
	// v155ChurnConcurrentCorpus is the concurrency test's fixed corpus size.
	v155ChurnConcurrentCorpus = 1000
	// v155ChurnConcurrentUpdated is how many fixed node IDs the writer cycles.
	v155ChurnConcurrentUpdated = 10
	// v155ChurnConcurrentWrites is how many updates the writer performs.
	v155ChurnConcurrentWrites = 100
	// v155ChurnConcurrentReaders is how many goroutines read while it writes.
	v155ChurnConcurrentReaders = 4
	// v155ChurnUpdateSeedBase offsets update vector seeds past the corpus seeds
	// (1..count) and past onlineHNSWExperimentQuerySeedBase .. +15, so an update
	// never writes a corpus or query vector.
	v155ChurnUpdateSeedBase = 1 << 21
)

// v155ChurnFixture adds live-population bookkeeping to the canonical online
// corpus, service lifecycle, seeded queries and independent float64 oracle.
type v155ChurnFixture struct {
	*onlineHNSWExperiment
	engine       storage.Engine
	graph        *HNSWIndex
	builtRebuild int64
	ids          []string
	idIndex      map[string]int
}

func newV155ChurnFixture(tb testing.TB, count int) *v155ChurnFixture {
	tb.Helper()
	experiment := newOnlineHNSWExperiment(tb, count)
	ids := make([]string, count)
	idIndex := make(map[string]int, count)
	for i := range ids {
		ids[i] = onlineHNSWPointID(i)
		idIndex[ids[i]] = i
	}
	graph := v155ChurnServingGraph(experiment.service)
	require.NotNil(tb, graph)
	require.Equal(tb, count, graph.Size())
	return &v155ChurnFixture{onlineHNSWExperiment: experiment, engine: experiment.service.engine, graph: graph, builtRebuild: experiment.service.hnswLastRebuildUnix.Load(), ids: ids, idIndex: idIndex}
}

// resultProblem reports the first way a page names a node this corpus does not
// hold, or one the state deleted, or "" when it names only live corpus nodes. A
// concurrent page may hold any version of a live node's vector, so a row's score
// is deliberately not compared with the oracle here.
func (f *v155ChurnFixture) resultProblem(results []SearchResult, deleted []bool) string {
	for i, result := range results {
		id := searchResultID(result)
		corpus, ok := f.idIndex[id]
		if !ok {
			return fmt.Sprintf("row %d names %q, which is not a corpus node", i, id)
		}
		if deleted != nil && deleted[corpus] {
			return fmt.Sprintf("row %d names %q, which this state deleted", i, id)
		}
	}
	return ""
}

// v155ChurnCounts is the population one state's serving graph and stores hold.
type v155ChurnCounts struct {
	// graph is the graph that served the state.
	graph *HNSWIndex
	// live is the number of vectors that graph serves.
	live int
	// slots is the graph's allocated vector slots: live vectors plus the
	// tombstones removals left behind.
	slots int
	// ratio is the graph's own tombstone ratio, as the maintenance decision reads
	// it.
	ratio float64
	// rebuildStamp is the maintenance rebuild stamp the Service last wrote.
	rebuildStamp int64
	// nodes is the number of storage rows and vectors the number of vector-store
	// entries the state's population still holds.
	nodes   int64
	vectors int
}

// tombstones is how many allocated graph slots a removal left behind.
func (c v155ChurnCounts) tombstones() int { return c.slots - c.live }

// v155ChurnStateCounts reads one state's actual populations. Nothing in this
// file asserts a tombstone count: a production maintenance rebuild frees them,
// and the rebuild is reported rather than prevented.
func v155ChurnStateCounts(tb testing.TB, fixture *v155ChurnFixture) v155ChurnCounts {
	tb.Helper()
	graph := v155ChurnServingGraph(fixture.service)
	if graph == nil {
		tb.Fatal("the service serves no HNSW graph")
	}
	nodes, err := fixture.engine.NodeCount(tb.Context())
	require.NoError(tb, err)
	return v155ChurnCounts{
		graph:        graph,
		live:         graph.Size(),
		slots:        hnswAllocatedSlots(graph),
		ratio:        graph.TombstoneRatio(),
		rebuildStamp: fixture.service.hnswLastRebuildUnix.Load(),
		nodes:        nodes,
		vectors:      fixture.service.EmbeddingCount(),
	}
}

// v155ChurnServingGraph is the graph vector search serves now. The Service's own
// accessor reads the field under the lock its owner holds.
func v155ChurnServingGraph(svc *Service) *HNSWIndex {
	svc.hnswMu.RLock()
	defer svc.hnswMu.RUnlock()
	return svc.servingHNSW()
}

// v155ChurnDeletedCount is how many corpus indices a state deleted.
func v155ChurnDeletedCount(deleted []bool) int {
	count := 0
	for _, isDeleted := range deleted {
		if isDeleted {
			count++
		}
	}
	return count
}

// v155ChurnDeletionOrder lists corpus indices in the order the states delete
// them: four interleaved runs, so each quarter a state deletes is spread over
// the corpus instead of being one contiguous block of IDs.
func v155ChurnDeletionOrder(count int) []int {
	order := make([]int, 0, count)
	for run := 0; run < 4; run++ {
		for index := run; index < count; index += 4 {
			order = append(order, index)
		}
	}
	return order
}

// v155ChurnDeleteNodes deletes corpus nodes until target are deleted, through
// the two owners a deletion reaches: the storage row and the Service index
// entry. Every deletion completes before the state it produces is measured.
func v155ChurnDeleteNodes(tb testing.TB, fixture *v155ChurnFixture, deleted []bool, target int) {
	tb.Helper()
	deletedCount := v155ChurnDeletedCount(deleted)
	for _, corpus := range v155ChurnDeletionOrder(len(deleted)) {
		if deletedCount == target {
			break
		}
		if deleted[corpus] {
			continue
		}
		id := fixture.ids[corpus]
		require.NoError(tb, fixture.engine.DeleteNode(tb.Context(), storage.NodeID(id)), "delete storage row %s", id)
		require.NoError(tb, fixture.service.RemoveNode(storage.NodeID(id)), "remove %s from the search index", id)
		deleted[corpus] = true
		deletedCount++
	}
	require.Equal(tb, target, deletedCount, "the state must delete exactly its share of the corpus")
}

// BenchmarkV155HNSWTombstoneChurn measures the public Service.Search vector-only
// path over a CPU-built global HNSW graph at 5000 nodes and 128 dimensions with
// a request ef of 100, after 0, 25% and 50% of the corpus is deleted.
//
// The states are cumulative deletions of one baseline population, applied
// between the measured loops through the storage and Service mutation owners and
// measured one after another. Each state reports the populations it actually
// served (storage rows, vector-store entries, graph live vectors, graph slots
// and the tombstones their difference is), the recall@10 its pages achieved
// against the independent float64 oracle restricted to that state's live
// population, and its results/op, candidates/op and per-request latency.
//
// The states hold different populations, so none of these numbers is a speedup
// over another state: each state's figures describe that state alone, and the
// query concurrency of the harness is one request at a time by design.
//
// An HNSW page is approximate by construction, so a returned page is never
// evidence that the corpus holds nothing better: recall is reported, not
// required to reach 1. Only the properties every page must hold regardless of
// the approximation are asserted - at most Limit rows, finite descending scores,
// unique IDs, IDs this corpus holds, and no ID the state deleted.
func BenchmarkV155HNSWTombstoneChurn(b *testing.B) {
	fixture := newV155ChurnFixture(b, v155ChurnCorpus)
	deleted := make([]bool, len(fixture.ids))
	for _, state := range []struct {
		name    string
		share   int
		rebuild bool
	}{
		{name: "deleted=0pct", share: 0},
		{name: "deleted=25pct", share: v155ChurnCorpus / 4},
		{name: "deleted=50pct", share: v155ChurnCorpus / 2},
		{name: "deleted=50pct-rebuilt", share: v155ChurnCorpus / 2, rebuild: true},
	} {
		if state.share > 0 {
			// Outside every measured loop: the deletions a state describes are done
			// before its loop starts and never inside it.
			v155ChurnDeleteNodes(b, fixture, deleted, state.share)
		}
		if state.rebuild {
			require.NoError(b, fixture.service.BuildIndexes(b.Context()), "explicit same-live-population rebuild")
		}
		// Snapshot this state's live population, so its oracle and its page checks
		// describe this state and cannot follow a later state's deletions.
		live := append([]bool(nil), deleted...)
		eligible := func(corpus int) bool { return !live[corpus] }
		filter := onlineHNSWFilter{name: "live", eligible: eligible}
		expected := fixture.onlineHNSWExperiment.expectedTopK(filter)
		encoded, err := json.Marshal(v155ChurnServingGraph(fixture.service).snapshot())
		require.NoError(b, err)
		digest := fmt.Sprintf("%x", sha256.Sum256(encoded))
		b.Run(state.name, func(b *testing.B) {
			b.Logf("graph-sha256=%s", digest)
			v155ChurnMeasureState(b, fixture, filter, live, expected)
		})
	}
}

// v155ChurnMeasureState measures one tombstone state: a warm-up pass that
// validates every page and accumulates the state's recall against the oracle,
// then exactly one public Search per iteration, so the reported ns/op is the
// per-request latency and B/op its allocation.
func v155ChurnMeasureState(b *testing.B, fixture *v155ChurnFixture, filter onlineHNSWFilter, deleted []bool, expected [][]onlineHNSWRank) {
	b.Helper()
	svc := fixture.service
	require.True(b, svc.IsReady(), "%s: the service must be ready before a state is measured", b.Name())

	// The populations a completed deletion leaves: one graph vector, one storage
	// row and one vector-store entry per live node. These hold whether or not a
	// rebuild replaced the graph, because a rebuild drops tombstones, not live
	// vectors.
	before := v155ChurnStateCounts(b, fixture)
	wantLive := len(fixture.ids) - v155ChurnDeletedCount(deleted)
	require.Equal(b, wantLive, before.live, "%s: a completed deletion must leave the graph serving only the live population", b.Name())
	require.Equal(b, int64(wantLive), before.nodes, "%s: a completed deletion must remove one storage row per deleted node", b.Name())
	require.Equal(b, wantLive, before.vectors, "%s: a completed deletion must remove one vector-store entry per deleted node", b.Name())
	b.Logf("%s: request ef=%d limit=%d; deleted=%d storage-rows=%d vector-store=%d graph-live=%d graph-slots=%d tombstones=%d tombstone-ratio=%.4f rebuild-stamp=%d",
		b.Name(), v155ChurnEf, onlineHNSWExperimentLimit, v155ChurnDeletedCount(deleted),
		before.nodes, before.vectors, before.live, before.slots, before.tombstones(), before.ratio, before.rebuildStamp)
	if before.graph != fixture.graph || before.rebuildStamp != fixture.builtRebuild {
		b.Logf("%s: the serving graph was rebuilt before this state was measured; the tombstone counts reported are the serving graph's, not the deleted population's",
			b.Name())
	}

	// One options value is built here and reused: constructing it per iteration
	// would measure option setup instead of the search. Search resolves
	// MinSimilarity into the value the options already hold, so reuse is stable.
	opts := onlineHNSWExperimentOptions(filter, v155ChurnEf, 0)
	var recall float64
	for q := range fixture.queries {
		response, err := svc.Search(b.Context(), "", fixture.queries[q], opts)
		if err != nil {
			b.Fatalf("%s: warm-up query %d: %v", b.Name(), q, err)
		}
		if problem := onlineHNSWPageProblem(response, filter); problem != "" {
			b.Fatalf("%s: warm-up query %d: %s", b.Name(), q, problem)
		}
		if problem := fixture.resultProblem(response.Results, deleted); problem != "" {
			b.Fatalf("%s: warm-up query %d: %s", b.Name(), q, problem)
		}
		recall += onlineHNSWRecall(response.Results, expected[q]) / float64(len(fixture.queries))
	}

	var returned, candidates, rawCandidates, retries int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		response, err := svc.Search(b.Context(), "", fixture.queries[i%len(fixture.queries)], opts)
		if err != nil {
			b.Fatalf("%s: %v", b.Name(), err)
		}
		if problem := onlineHNSWPageProblem(response, filter); problem != "" {
			b.Fatalf("%s: %s", b.Name(), problem)
		}
		if problem := fixture.resultProblem(response.Results, deleted); problem != "" {
			b.Fatalf("%s: %s", b.Name(), problem)
		}
		returned += int64(len(response.Results))
		if response.Metrics != nil {
			candidates += int64(response.Metrics.VectorCandidates)
			rawCandidates += int64(response.Metrics.VectorRawCandidates)
			retries += int64(response.Metrics.VectorOverfetchRetries)
		}
	}
	b.StopTimer()

	after := v155ChurnStateCounts(b, fixture)
	require.Equal(b, wantLive, after.live, "live graph population must survive maintenance")
	require.Equal(b, int64(wantLive), after.nodes, "stored live population must remain unchanged")
	require.Equal(b, wantLive, after.vectors, "vector-store population must remain unchanged")
	if after.graph != before.graph || after.rebuildStamp != before.rebuildStamp {
		b.Logf("%s: a maintenance rebuild replaced the serving graph during the measurement; the tombstone counts reported above are the graph that served the state",
			b.Name())
	}

	// Per-request figures: one Search per iteration, so dividing by b.N yields
	// results returned, candidates scored and overfetch retries per request.
	requests := float64(b.N)
	b.ReportMetric(float64(returned)/requests, "results/op")
	b.ReportMetric(recall, "recall@10")
	b.ReportMetric(float64(candidates)/requests, "candidates/op")
	b.ReportMetric(float64(rawCandidates)/requests, "raw-candidates/op")
	b.ReportMetric(float64(retries)/requests, "retries/op")
	b.ReportMetric(requests/b.Elapsed().Seconds(), "searches/s")
	b.ReportMetric(float64(before.live), "graph-live-vectors")
	b.ReportMetric(float64(before.slots), "graph-slots")
	b.ReportMetric(float64(after.slots), "graph-slots-after")
	if after.graph != before.graph || after.rebuildStamp != before.rebuildStamp {
		b.ReportMetric(1, "rebuild-during-run")
	} else {
		b.ReportMetric(0, "rebuild-during-run")
	}
	b.ReportMetric(float64(before.tombstones()), "graph-tombstones")
	b.ReportMetric(before.ratio, "graph-tombstone-ratio")
	b.ReportMetric(float64(before.nodes), "storage-rows")
	b.ReportMetric(float64(before.vectors), "vector-store")
	b.ReportMetric(float64(v155ChurnDeletedCount(deleted)), "deleted-ids")
}

// v155ChurnReadLoop is one reader: it issues whole passes of the fixed query set
// and stops between passes once writesDone is closed. It returns the number of
// completed reads and the first contract failure, so no worker calls t.Fatal.
//
// A concurrent page may hold any version of a live node's vector, so only the
// page contract and live corpus membership are asserted here. No reader asserts
// an atomic snapshot or a linearizable order of the writer's updates.
func v155ChurnReadLoop(ctx context.Context, fixture *v155ChurnFixture, filter onlineHNSWFilter, writesDone <-chan struct{}, firstRead func()) (int, error) {
	// A search writes the resolved MinSimilarity back into the options it was
	// given, so each reader owns its own options value.
	opts := onlineHNSWExperimentOptions(filter, v155ChurnEf, 0)
	first := sync.OnceFunc(firstRead)
	defer first() // release the writer even when the reader reports an error
	reads := 0
	for {
		for q := range fixture.queries {
			response, err := fixture.service.Search(ctx, "", fixture.queries[q], opts)
			if err != nil {
				if ctx.Err() != nil {
					// The test's cleanup cancellation, not a search failure.
					return reads, nil
				}
				return reads, fmt.Errorf("query %d: %w", q, err)
			}
			if problem := onlineHNSWPageProblem(response, filter); problem != "" {
				return reads, fmt.Errorf("query %d: %s", q, problem)
			}
			if problem := fixture.resultProblem(response.Results, nil); problem != "" {
				return reads, fmt.Errorf("query %d: %s", q, problem)
			}
			reads++
			first()
		}
		select {
		case <-writesDone:
			return reads, nil
		default:
		}
	}
}

// TestV155HNSWConcurrentUpdatesKeepEveryLiveVectorSearchable runs four readers
// and one writer over a published 1000-node, 128-dimensional graph while the
// writer replaces the vectors of ten fixed nodes, 100 times, through the storage
// row and the Service index entry.
//
// The writer cycles ten fixed IDs, so no node is added or removed and the live
// population cannot legitimately change. Each reader asserts only the page
// contract and live corpus membership: a page that races an update may hold
// either version of the nodes being rewritten, and nothing here claims an atomic
// snapshot or a linearizable view of the writer's sequence.
//
// Once every worker has joined, the test requires evidence that no production
// maintenance rebuild replaced the graph - a rebuild re-reads the store, so a
// lost live update would pass the checks below - and then asserts that the live
// population did not grow and that the vector each node was last written with is
// immediately that node's own nearest neighbour.
func TestV155HNSWConcurrentUpdatesKeepEveryLiveVectorSearchable(t *testing.T) {
	fixture := newV155ChurnFixture(t, v155ChurnConcurrentCorpus)

	// The fixed IDs the writer cycles: one every tenth of the corpus.
	updated := make([]int, v155ChurnConcurrentUpdated)
	for i := range updated {
		updated[i] = i * (v155ChurnConcurrentCorpus / v155ChurnConcurrentUpdated)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	filter := onlineHNSWFilter{name: "live", eligible: func(int) bool { return true }}

	type readOutcome struct {
		reader int
		reads  int
		err    error
	}
	outcomes := make(chan readOutcome, v155ChurnConcurrentReaders)
	start := make(chan struct{})
	writesDone := make(chan struct{})
	writesStarted := make(chan struct{})
	releaseReaders := sync.OnceFunc(func() { close(writesStarted) })
	firstReads := make(chan struct{}, v155ChurnConcurrentReaders)
	var readers sync.WaitGroup
	for reader := 0; reader < v155ChurnConcurrentReaders; reader++ {
		readers.Add(1)
		go func(reader int) {
			defer readers.Done()
			<-start
			<-writesStarted
			reads, err := v155ChurnReadLoop(ctx, fixture, filter, writesDone, func() { firstReads <- struct{}{} })
			outcomes <- readOutcome{reader: reader, reads: reads, err: err}
		}(reader)
	}

	// The writer runs on the test's goroutine, so a failure is returned here
	// instead of reported from a worker. It closes writesDone however it ends, so
	// no reader can be stranded waiting for it.
	close(start)
	writes := 0
	writeErr := func() error {
		defer close(writesDone)
		defer releaseReaders()
		for step := 0; step < v155ChurnConcurrentWrites; step++ {
			corpus := updated[step%len(updated)]
			vector := benchmarkStorageVector(onlineHNSWExperimentDims, v155ChurnUpdateSeedBase+int64(step))
			node := pointNode(fixture.ids[corpus], vector, nil)
			if err := fixture.engine.UpdateNode(ctx, storage.NodeUpdateRequest{After: node}); err != nil {
				return fmt.Errorf("update storage row %s at step %d: %w", node.ID, step, err)
			}
			if err := fixture.service.IndexNode(node); err != nil {
				return fmt.Errorf("index %s at step %d: %w", node.ID, step, err)
			}
			writes++
			if step == 0 {
				releaseReaders()
				// Every reader must finish a request between the first and final writes.
				// This prevents a pass consisting entirely of reads after writesDone.
				for reader := 0; reader < v155ChurnConcurrentReaders; reader++ {
					select {
					case <-firstReads:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
		}
		return nil
	}()

	// Join every worker before asserting anything: a failing check must never
	// leave a reader running against a service the test is closing.
	readers.Wait()
	close(outcomes)

	totalReads := 0
	readersThatRead := 0
	var readErr error
	for outcome := range outcomes {
		totalReads += outcome.reads
		if outcome.reads > 0 {
			readersThatRead++
		}
		if outcome.err != nil && readErr == nil {
			readErr = fmt.Errorf("reader %d: %w", outcome.reader, outcome.err)
		}
	}
	require.NoError(t, readErr)
	require.NoError(t, writeErr)
	require.Equal(t, v155ChurnConcurrentWrites, writes, "the writer must complete every update")
	require.Positive(t, totalReads, "the readers must have issued searches while the writer ran")
	require.Equal(t, v155ChurnConcurrentReaders, readersThatRead, "every reader must have issued at least one search")

	// The graph must still be the one the fixture's build published and no
	// rebuild may have run: a rebuild re-reads the store, so a mutation the live
	// path lost would pass the checks below.
	require.False(t, fixture.service.hnswRebuildInFlight.Load(), "a rebuild was in flight when the workers joined")
	require.Same(t, fixture.graph, v155ChurnServingGraph(fixture.service),
		"a rebuild replaced the serving graph while the workers ran, so a lost live update could be masked")
	require.Equal(t, fixture.builtRebuild, fixture.service.hnswLastRebuildUnix.Load(),
		"HNSW maintenance rebuilt the graph while the workers ran, so a lost live update could be masked")
	require.True(t, fixture.service.IsReady(), "the service must still be ready after the churn")

	counts := v155ChurnStateCounts(t, fixture)
	require.Equal(t, v155ChurnConcurrentCorpus, counts.live,
		"updates of fixed IDs must not grow the graph's live population")
	require.Equal(t, int64(v155ChurnConcurrentCorpus), counts.nodes,
		"updates of fixed IDs must not add storage rows")
	require.Equal(t, v155ChurnConcurrentCorpus, counts.vectors,
		"updates of fixed IDs must not add vector-store entries")
	t.Logf("4 readers / 1 writer: writes=%d reads=%d graph-live=%d graph-slots=%d tombstones=%d storage-rows=%d vector-store=%d rebuild-stamp=%d",
		writes, totalReads, counts.live, counts.slots, counts.tombstones(), counts.nodes, counts.vectors, counts.rebuildStamp)

	// Each node's last written vector must be searchable as that node's own vector
	// now, with a population-wide requested beam to check retained latest state
	// rather than assert ordinary narrow-beam ANN recall. The corpus vectors
	// and every update vector are distinct, so querying
	// with the vector itself makes the node its own nearest neighbour only if the
	// graph holds the vector the writer last stored for it.
	lastWriteRound := ((v155ChurnConcurrentWrites - 1) / len(updated)) * len(updated)
	for position, corpus := range updated {
		latest := benchmarkStorageVector(onlineHNSWExperimentDims, v155ChurnUpdateSeedBase+int64(lastWriteRound+position))
		response, err := fixture.service.Search(ctx, "", latest, onlineHNSWExperimentOptions(filter, v155ChurnConcurrentCorpus, 0))
		require.NoError(t, err)
		require.Empty(t, onlineHNSWPageProblem(response, filter))
		require.NotEmpty(t, response.Results, "the query for %s returned no row", fixture.ids[corpus])
		require.Equal(t, fixture.ids[corpus], searchResultID(response.Results[0]),
			"the last vector written for %s must be that node's own nearest neighbour", fixture.ids[corpus])
		require.Greater(t, response.Results[0].Score, 0.99,
			"a node queried with its own stored vector must score near 1")
	}
}
