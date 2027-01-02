package cypher

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// An unrelated commit must not force a warm named index to read all its
// documents, either during notification delivery or on the next request.
func TestFulltextWarmReadAcrossPublication(t *testing.T) {
	for _, scenario := range []struct {
		name              string
		overlap, matching bool
	}{{name: "settled"}, {name: "overlap-unrelated", overlap: true}, {name: "overlap-matching-pair", overlap: true, matching: true}} {
		t.Run(scenario.name, func(t *testing.T) {
			overlap := scenario.overlap
			exec, store := fulltextMaintainedFixture(t, 160, fulltextDistinctBodies)
			ctx := t.Context()
			const query = "CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node, score RETURN node.id, score ORDER BY score DESC, node.id LIMIT 20"
			search := func() [][]any {
				result, err := exec.Execute(ctx, query, nil)
				require.NoError(t, err)
				return result.Rows
			}
			expected := search()
			require.NotEmpty(t, expected)
			require.Equal(t, expected, search())
			store.take()

			base := store.NamespacedEngine.GetInnerEngine().(*storage.BadgerEngine)
			// A server has other consumers even if full-text refresh stops
			// subscribing to the asynchronous delivery queue.
			require.NoError(t, storage.SubscribeEvents(base, storage.EventHandlers{NodeWritten: func(storage.NodeWriteNotice) {}}))
			tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
			require.NoError(t, err)
			if scenario.matching {
				for _, id := range []string{"prepared-a", "prepared-b"} {
					_, err = tx.CreateNode(ctx, &storage.Node{
						ID: storage.NodeID("fulltext_fixture:" + id), Labels: []string{"Source"},
						Properties: map[string]any{"id": id, "text": "hotel"},
					})
					require.NoError(t, err)
				}
			} else {
				_, err = tx.CreateNode(ctx, &storage.Node{ID: "fulltext_fixture:w1", Labels: []string{"Other"}})
				require.NoError(t, err)
			}
			published, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			go func() {
				finished <- tx.PublishCommit(ctx, storage.CommitPublication{AfterPublication: func() {
					close(published)
					<-release
				}})
			}()
			released, joined := false, false
			defer func() {
				if !released {
					close(release)
				}
				if !joined {
					<-finished
				}
			}()
			select {
			case <-published:
			case err := <-finished:
				joined = true
				t.Fatalf("write did not publish: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("write did not reach its publication hook")
			}
			if overlap {
				// Permit a reader that waits for this specific earlier
				// publication to proceed, without relying on global quiescence.
				require.False(t, storage.EventNotificationsSettled(base))
				time.AfterFunc(250*time.Millisecond, func() { close(release) })
				released = true
			} else {
				close(release)
				released = true
				err = <-finished
				joined = true
				require.NoError(t, err)
			}
			overlapping := search()
			if scenario.matching {
				ids := make([]any, 0, len(overlapping))
				for _, row := range overlapping {
					ids = append(ids, row[0])
				}
				require.Contains(t, ids, "prepared-a")
				require.Contains(t, ids, "prepared-b", "a committed pair cannot be split")
			} else {
				require.Equal(t, expected, overlapping)
			}
			firstScans, firstReads := store.take()
			if !joined {
				err = <-finished
				joined = true
				require.NoError(t, err)
			}
			_, err = store.CreateNode(ctx, &storage.Node{ID: "w2", Labels: []string{"Other"}})
			require.NoError(t, err)
			require.Equal(t, overlapping, search())
			secondScans, secondReads := store.take()
			t.Logf("population calls: %d/%d; bodies: %d/%d", firstScans, secondScans, firstReads, secondReads)
			require.Zero(t, firstScans+secondScans)
			require.Zero(t, firstReads+secondReads)
		})
	}
}

// A question that only counts and one that reads fields work on the same copy, and
// neither loses it to a commit that is under way: not when the copy is prepared, not
// when it is brought up to date, and not for the question after that.
func TestFulltextBothQuestionsKeepTheCopyBesideCommits(t *testing.T) {
	for _, form := range []struct {
		name, query string
		first       func(rows [][]any) any
	}{
		{"count", "CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node RETURN count(node) AS n", func(rows [][]any) any { return rows[0][0] }},
		{"fields", "CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node, score RETURN node.id, node.title, node.current, score", func(rows [][]any) any { return int64(len(rows)) }},
	} {
		t.Run(form.name, func(t *testing.T) {
			exec, store := fulltextMaintainedFixture(t, 160, fulltextDistinctBodies)
			ctx := t.Context()
			base := store.NamespacedEngine.GetInnerEngine().(*storage.BadgerEngine)
			require.NoError(t, storage.SubscribeEvents(base, storage.EventHandlers{NodeWritten: func(storage.NodeWriteNotice) {}}))
			ask := func(step string, found, scans int64) {
				t.Helper()
				store.take() // what the writes read
				result, err := exec.Execute(ctx, form.query, nil)
				require.NoError(t, err, step)
				require.EqualValues(t, found, form.first(result.Rows), step)
				read, _ := store.take()
				require.EqualValues(t, scans, read, "%s: whole reads of the index", step)
			}
			held := func(id, label string) (release func()) {
				tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
				require.NoError(t, err)
				_, err = tx.CreateNode(ctx, &storage.Node{ID: storage.NodeID("fulltext_fixture:" + id), Labels: []string{label}, Properties: map[string]any{"id": id, "text": "hotel " + id}})
				require.NoError(t, err)
				published, let, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				go func() {
					finished <- tx.PublishCommit(ctx, storage.CommitPublication{AfterPublication: func() { close(published); <-let }})
				}()
				select {
				case <-published:
				case err := <-finished:
					t.Fatalf("the commit ended before its publication: %v", err)
				case <-time.After(10 * time.Second):
					t.Fatal("the commit was not published")
				}
				release = sync.OnceFunc(func() { close(let); require.NoError(t, <-finished) })
				t.Cleanup(release)
				return release
			}
			// written makes a commit wait behind an older one that is still being
			// written, and returns what lets both end.
			written := func(id string) (release func()) {
				let, err := storage.HoldPublicationForTesting(store)
				require.NoError(t, err)
				created := make(chan error, 1)
				go func() {
					_, err := store.CreateNode(ctx, &storage.Node{ID: storage.NodeID(id), Labels: []string{"Source"}, Properties: map[string]any{"id": id, "text": "hotel " + id}})
					created <- err
				}()
				release = sync.OnceFunc(func() { let(); require.NoError(t, <-created) })
				t.Cleanup(release)
				return release
			}
			// The store has an index in use. The first one of all would wait for the
			// commits that report before it.
			for _, statement := range []string{"CREATE FULLTEXT INDEX third_text FOR (n:Third) ON EACH [n.text]", "CALL db.index.fulltext.queryNodes('third_text', 'hotel') YIELD node RETURN node"} {
				_, err := exec.Execute(ctx, statement, nil)
				require.NoError(t, err)
			}
			release := written("w")
			ask("the copy is prepared while an older commit is being written", 4, 1)
			release()
			ask("both have ended", 5, 0)
			release = written("x")
			ask("asked while an older commit is being written", 5, 0)
			release()
			ask("both have ended again", 6, 0)
			_, err := exec.Execute(ctx, "MATCH (n:Source) WHERE n.id IN ['w', 'x'] DETACH DELETE n", nil)
			require.NoError(t, err)
			release = held("a", "Source")
			ask("a commit that is published and has not ended", 5, 0)
			ask("asked again", 5, 0)
			release()
			release = held("b", "Source")
			ask("a node more", 6, 0)
			release()
			release = held("c", "Other")
			ask("a node of another label", 6, 0)
			release()
			_, err = exec.Execute(ctx, "CREATE (:Source {id: 'd', text: 'hotel d'})", nil)
			require.NoError(t, err)
			ask("a quiet write", 7, 0)
			release = held("e", "Source")
			ask("a commit after the quiet write", 8, 0)
			release()
			_, err = exec.Execute(ctx, "MATCH (n:Source {id: 'd'}) SET n.unindexed = 1", nil)
			require.NoError(t, err)
			release = held("f", "Other")
			ask("a property that is not indexed", 8, 0)
			release()
		})
	}
}

func BenchmarkFulltextPublicationOverlap(b *testing.B) {
	for _, overlap := range []bool{false, true} {
		name := "delivered"
		if overlap {
			name = "delivery_held"
		}
		b.Run(name, func(b *testing.B) {
			exec, store := fulltextMaintainedFixture(b, 4000, fulltextDistinctBodies)
			base := store.NamespacedEngine.GetInnerEngine().(*storage.BadgerEngine)
			ctx := b.Context()
			const q = "CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node, score RETURN node.id, score ORDER BY score DESC, node.id LIMIT 20"
			expected, err := exec.Execute(ctx, q, nil)
			require.NoError(b, err)
			require.NotEmpty(b, expected.Rows)
			store.take()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
				require.NoError(b, err)
				_, err = tx.CreateNode(ctx, &storage.Node{ID: storage.NodeID("fulltext_fixture:bench-other-" + strconv.Itoa(i)), Labels: []string{"Other"}})
				require.NoError(b, err)
				published, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				go func() {
					finished <- tx.PublishCommit(ctx, storage.CommitPublication{AfterPublication: func() {
						close(published)
						<-release
					}})
				}()
				select {
				case <-published:
				case err = <-finished:
					b.Fatalf("write did not publish: %v", err)
				case <-ctx.Done():
					b.Fatal(ctx.Err())
				}
				if !overlap {
					close(release)
					require.NoError(b, <-finished)
				}
				b.StartTimer()
				result, err := exec.Execute(ctx, q, nil)
				b.StopTimer()
				if overlap {
					close(release)
					require.NoError(b, <-finished)
				}
				require.NoError(b, err)
				require.Equal(b, expected.Rows, result.Rows)
			}
			scans, docs := store.take()
			b.ReportMetric(float64(scans)/float64(b.N), "scans/op")
			b.ReportMetric(float64(docs)/float64(b.N), "docs/op")
		})
	}
}
