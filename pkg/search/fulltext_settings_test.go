package search

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// hidingEngine is what a reader with limited rights sees: no node whose ID begins with h.
type hidingEngine struct{ storage.Engine }

func (e hidingEngine) StreamNodesWithOptions(ctx context.Context, options storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	return e.Engine.StreamNodesWithOptions(ctx, options, func(node *storage.Node) error {
		if strings.HasPrefix(string(node.ID), "h") {
			return nil
		}
		return visit(node)
	})
}

// The settings that decide which way a question goes are run through: writes stored at once
// or behind, memory with room, short, or changing, readers with full and with limited
// rights or with a view of their own, all at the same moment, and a restart with a
// cache of four nodes. The test keeps
// its own account of what was written, and every answer has to be that.
func TestFulltextAnswersInEverySetting(t *testing.T) {
	prior := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prior) })
	for _, behind := range []bool{false, true} {
		for _, pressure := range []string{"room", "short", "changing"} {
			t.Run(fmt.Sprintf("behind=%t/%s", behind, pressure), func(t *testing.T) {
				directory, random := t.TempDir(), rand.New(rand.NewPCG(1470, uint64(len(pressure))))
				written := map[string]string{} // the text of each node that has the label
				var used atomic.Int64
				used.Store(1)
				for life := range 2 {
					base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: directory, WriteBehind: behind, WriteBehindInterval: time.Hour, NodeCacheMaxEntries: []int{0, 4}[life]}))
					require.NoError(t, err)
					store := storage.NewNamespacedEngine(base, "main")
					meter := memory.NewPolicy(100<<20, 1<<20, time.Hour, func() (memory.Sample, error) { return memory.Sample{Used: used.Load()}, nil }, time.Now)
					options := DefaultServiceOptions("")
					options.MemoryPolicy = meter
					svc := NewService(store, DefaultVectorDimensions, &options)
					index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
					for round := range 25 {
						if used.Store(1); pressure == "short" || pressure == "changing" && random.IntN(2) == 0 {
							used.Store(100 << 20)
						}
						require.NoError(t, meter.Refresh())
						for range random.IntN(6) {
							id := fmt.Sprintf("%s%02d", []string{"n", "h"}[random.IntN(2)], random.IntN(40))
							text := fmt.Sprintf("%d-%d-%d", life, round, random.IntN(1000))
							node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": text}}
							_, exists := written[id]
							switch {
							case !exists:
								_, err = store.CreateNode(t.Context(), node)
								written[id] = "text=" + text
							case random.IntN(3) == 0:
								err = store.DeleteNode(t.Context(), node.ID)
								delete(written, id)
							default:
								err = store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node})
								written[id] = "text=" + text
							}
							require.NoError(t, err)
						}
						if behind && random.IntN(3) == 0 {
							require.NoError(t, base.FlushWriteBehind(t.Context()))
						}
						visible := maps.Clone(written)
						maps.DeleteFunc(visible, func(id, _ string) bool { return strings.HasPrefix(id, "h") })
						var asking sync.WaitGroup
						for user := range 8 {
							asking.Go(func() {
								scope, engine, want := index.scope(true), storage.Engine(store), written
								switch {
								case user == 7: // a transaction, or a store whose nodes fade
									scope.Fresh = true
								case user > 1:
									engine, want = hidingEngine{store}, visible
									scope.PolicySource = store
									scope.PolicyRequest = &auth.FineGrainedRequest{Fingerprint: fmt.Sprint("user-", user), DatabaseID: func(string) string { return "main" }}
								}
								if err := svc.ReadFulltextDocuments(t.Context(), engine, scope, index.build, func(ctx context.Context, d FulltextDocuments) error {
									got := map[string]string{}
									if err := d.Each(ctx, func(id string, document *FulltextDocument) error {
										got[id] = document.Text
										node, _, err := d.Entity(ctx, id, document)
										if err != nil {
											return err
										}
										if index.document(node, nil).Text != document.Text {
											return errors.New("the row is another one than the document")
										}
										return nil
									}); err != nil {
										return err
									}
									if !maps.Equal(want, got) || d.Count() != len(want) {
										return fmt.Errorf("%d documents, %d were written: %v, %v", len(got), len(want), got, want)
									}
									return nil
								}); err != nil {
									t.Errorf("life %d round %d user %d: %v", life, round, user, err)
								}
							})
						}
						asking.Wait()
						if t.Failed() {
							break
						}
					}
					require.NoError(t, svc.Close())
					require.NoError(t, base.Close())
				}
			})
		}
	}
}
