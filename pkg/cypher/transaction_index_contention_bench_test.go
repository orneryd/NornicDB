package cypher

import (
	"context"
	"strconv"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// BenchmarkPinnedEqualitySeekAfterPeerChurn follows N152-425: 60,000 indexed
// nodes, a pinned explicit reader, and 12,000 unrelated-label creations after it.
// Population is outside the measured seek; every measured result is checked.
func BenchmarkPinnedEqualitySeekAfterPeerChurn(b *testing.B) {
	ctx, _, readers := newPinnedPeerChurnFixture(b, 1)
	reader := readers[0]
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := reader.Execute(ctx, "MATCH (n:Lookup {id:1}) RETURN n.id", nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 1 || result.Rows[0][0] != int64(1) {
			b.Fatalf("unexpected indexed result: %v", result.Rows)
		}
	}
}

// newPinnedPeerChurnFixture is shared by the point-seek benchmark and the
// concurrent public write reproduction, so both cross the same eviction cut.
func newPinnedPeerChurnFixture(b testing.TB, count int) (context.Context, *storage.NamespacedEngine, []*StorageExecutor) {
	ctx := context.Background()
	engine := fixtureowner.Own(b, fixtureowner.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	store := storage.NewNamespacedEngine(engine, "seekbench")
	setup := NewStorageExecutor(store)
	run := func(e *StorageExecutor, q string) {
		if _, err := e.Execute(ctx, q, nil); err != nil {
			b.Fatal(err)
		}
	}
	run(setup, "UNWIND range(0,59999) AS i CREATE (:Lookup {id:i})")
	run(setup, "CREATE INDEX lookup_id FOR (n:Lookup) ON (n.id)")
	readers := make([]*StorageExecutor, count)
	for i := range readers {
		reader := NewStorageExecutor(store)
		readers[i] = reader
		run(reader, "BEGIN")
		b.Cleanup(func() { _, _ = reader.Execute(context.Background(), "ROLLBACK", nil) })
		run(reader, "MATCH (n:Lookup {id:1}) RETURN n.id")
	}
	run(setup, "UNWIND range(0,11999) AS i CREATE (:Other {id:i})")
	return ctx, store, readers
}

// BenchmarkIndexScopeWriteTracking checks ordinary write overhead as well as
// the distinct-identity retention required by one long-lived read snapshot.
func BenchmarkIndexScopeWriteTracking(b *testing.B) {
	for _, pinned := range []bool{false, true} {
		name := "ordinary"
		if pinned {
			name = "pinned_reader"
		}
		b.Run(name, func(b *testing.B) {
			ctx := context.Background()
			engine := fixtureowner.Own(b, fixtureowner.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			if _, err := engine.CreateNode(ctx, &storage.Node{ID: "tracking:seed"}); err != nil {
				b.Fatal(err)
			}
			if pinned {
				reader, err := engine.BeginTransaction(ctx, storage.OrdinaryBegin)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = reader.GetNode(ctx, "tracking:seed"); err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = reader.Rollback() })
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := engine.BeginTransaction(ctx, storage.OrdinaryBegin)
				if err != nil {
					b.Fatal(err)
				}
				for j := 0; j < 10; j++ {
					id := storage.NodeID("tracking:" + strconv.Itoa(i*10+j))
					if _, err = tx.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"Tracked"}, Properties: map[string]any{"id": int64(i*10 + j)}}); err != nil {
						_ = tx.Rollback()
						b.Fatal(err)
					}
				}
				if err = tx.Commit(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
