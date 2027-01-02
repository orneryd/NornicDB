package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// quotaAtomicAttempts preserves the fixture's one-second retry bound. The
// caller identifies an authoritative rollback; this owner proves that no user
// body was published and reconciles actual bytes before starting a fresh probe.
// Policy bytes may legitimately change between those observations.
func quotaAtomicAttempts(t *testing.T, ctx context.Context, store storage.Engine, checkBytes func(), attempt func(context.Context) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for {
		before := quotaStoredBodies(t, store)
		if !attempt(ctx) {
			return
		}
		require.Equal(t, before, quotaStoredBodies(t, store), "conflicted quota attempt published user data")
		checkBytes()
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			if ctx.Err() != nil {
				return
			}
		}
	}
}

func quotaDirectPayload(t *testing.T, ctx context.Context, store storage.Engine, entity, payload string, checkBytes func()) (err error) {
	t.Helper()
	quotaAtomicAttempts(t, ctx, store, checkBytes, func(attemptCtx context.Context) bool {
		err = updateQuotaPayload(attemptCtx, store, entity, payload)
		return errors.Is(err, storage.ErrConflict) && nornicerrors.IsCommitRolledBack(err)
	})
	return err
}

// Gate only staging. The independent peer performs the real policy write;
// WithEntityChange itself invokes apply once and returns that exact result.
// No accepted receipt, storage error or publication result is fabricated.
type quotaStagingGate struct {
	*storage.BadgerEngine
	ctx     context.Context
	armed   atomic.Bool
	entered chan struct{}
	resumed chan struct{}
}

func (g *quotaStagingGate) GetInnerEngine() storage.Engine { return g.BadgerEngine }
func (g *quotaStagingGate) WithEntityChange(op storage.Operation, apply func() error) error {
	err := apply()
	if err == nil && (op.Type == storage.OpUpdateNode || op.Type == storage.OpUpdateEdge) && g.armed.CompareAndSwap(true, false) {
		close(g.entered)
		select {
		case <-g.resumed:
		case <-g.ctx.Done():
		}
	}
	return err
}

// Observe the real managed outcome outside its owner; never replace it.
type quotaProbeOutcomes struct {
	storage.Engine
	outcomes []error
	after    func(error)
}

func (p *quotaProbeOutcomes) GetInnerEngine() storage.Engine { return p.Engine }
func (p *quotaProbeOutcomes) record(err error) error {
	p.outcomes = append(p.outcomes, err)
	if p.after != nil {
		p.after(err)
	}
	return err
}
func (p *quotaProbeOutcomes) UpdateNode(ctx context.Context, request storage.NodeUpdateRequest) error {
	return p.record(p.Engine.UpdateNode(ctx, request))
}
func (p *quotaProbeOutcomes) UpdateEdge(ctx context.Context, request storage.EdgeUpdateRequest) error {
	return p.record(p.Engine.UpdateEdge(ctx, request))
}

func TestQuotaDirectPolicyRewriteRetry(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for _, entity := range []string{"node", "edge"} {
			for _, exhaust := range []bool{false, true} {
				t.Run(fmt.Sprintf("buffered=%v/%s/exhaust=%v", buffered, entity, exhaust), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					defer cancel()
					base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: buffered, WriteBehindInterval: time.Hour}))
					require.NoError(t, err)
					base.SetDecayEnabled(true)
					gate := &quotaStagingGate{BadgerEngine: base, ctx: ctx, entered: make(chan struct{}), resumed: make(chan struct{})}
					manager, err := multidb.NewDatabaseManager(ctx, gate, nil)
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, manager.Close()) })
					store, err := manager.GetStorage("nornic")
					require.NoError(t, err)
					scope := knowledgepolicy.ScopeNode
					binding := knowledgepolicy.DecayProfileBinding{Name: "quota", ProfileRef: "quota", TargetLabels: []string{"Doc"}}
					if entity == "edge" {
						scope = knowledgepolicy.ScopeEdge
						binding = knowledgepolicy.DecayProfileBinding{Name: "quota", ProfileRef: "quota", TargetEdgeType: "QUOTA", IsEdge: true}
					}
					schema := base.GetSchemaForNamespace("nornic")
					require.NoError(t, schema.CreateDecayProfileBundle(knowledgepolicy.DecayProfileBundle{Name: "quota", Scope: scope, Function: knowledgepolicy.DecayFunctionExponential, HalfLifeSeconds: 1, VisibilityThreshold: .1, ScoreFrom: knowledgepolicy.ScoreFromCreated, Enabled: true, DecayEnabled: true}))
					require.NoError(t, schema.CreateDecayProfileBinding(binding))
					old := time.Now().Add(-72 * time.Hour)
					id := "nornic:n"
					if entity == "node" {
						_, err = store.CreateNode(ctx, &storage.Node{ID: "n", Labels: []string{"Doc"}, Properties: map[string]any{"payload": "small"}, CreatedAt: old, UpdatedAt: old})
						require.NoError(t, err)
					} else {
						_, err = store.CreateNode(ctx, &storage.Node{ID: "a"})
						require.NoError(t, err)
						_, err = store.CreateNode(ctx, &storage.Node{ID: "b"})
						require.NoError(t, err)
						require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "e", StartNode: "a", EndNode: "b", Type: "QUOTA", Properties: map[string]any{"payload": "small"}, CreatedAt: old, UpdatedAt: old}))
						id = "nornic:e"
					}
					require.NoError(t, base.FlushWriteBehind(ctx))
					before := quotaStoredBodies(t, store)
					beforeBytes, beforePolicy := quotaStorageBytes(t, store, manager)
					require.NoError(t, manager.SetDatabaseLimits(ctx, "nornic", &multidb.Limits{Storage: multidb.StorageLimits{MaxBytes: beforeBytes}}))
					readHead := func() (storage.MVCCHead, error) {
						if entity == "edge" {
							return base.GetEdgeCurrentHead(ctx, storage.EdgeID(id))
						}
						return base.GetNodeCurrentHead(ctx, storage.NodeID(id))
					}
					beforeHead, err := readHead()
					require.NoError(t, err)
					type rewriteResult struct {
						changed bool
						err     error
					}
					peerResult := make(chan rewriteResult, 1)
					peerDone := make(chan struct{})
					t.Cleanup(func() { cancel(); <-peerDone })
					go func() {
						defer close(peerDone)
						defer close(gate.resumed)
						select {
						case <-gate.entered:
						case <-ctx.Done():
							return
						}
						changed, peerErr := base.EnqueueDeindexIfSuppressed(ctx, id, entity == "edge")
						peerResult <- rewriteResult{changed, peerErr}
					}()
					gate.armed.Store(true)
					probeCtx, stopProbe := context.WithCancel(ctx)
					defer stopProbe()
					observed := &quotaProbeOutcomes{Engine: store}
					if exhaust {
						observed.after = func(error) { stopProbe() }
					}
					accountingChecks := 0
					err = quotaDirectPayload(t, probeCtx, observed, entity, strings.Repeat("x", 8192), func() {
						accountingChecks++
						quotaStorageBytes(t, store, manager)
					})
					require.GreaterOrEqual(t, len(observed.outcomes), 1)
					require.ErrorIs(t, observed.outcomes[0], storage.ErrConflict)
					require.True(t, nornicerrors.IsCommitRolledBack(observed.outcomes[0]))
					select {
					case result := <-peerResult:
						require.NoError(t, result.err)
						require.True(t, result.changed, "a real physical policy rewrite must occur")
					default:
						t.Fatal("policy peer did not finish")
					}
					afterHead, headErr := readHead()
					require.NoError(t, headErr)
					require.Equal(t, beforeHead, afterHead, "policy rewrite preserves the logical user head")
					if exhaust {
						require.ErrorIs(t, err, storage.ErrConflict, "exhaustion must not turn a conflict into quota success")
						require.Len(t, observed.outcomes, 1)
					} else {
						require.ErrorIs(t, err, multidb.ErrStorageLimitExceeded)
						require.Len(t, observed.outcomes, 2, "fresh probe must reach strict quota rejection")
					}
					require.Equal(t, 1, accountingChecks, "one real atomic conflict is verified")
					require.Equal(t, before, quotaStoredBodies(t, store), "neither conflict nor quota rejection publishes the oversized payload")
					afterBytes, afterPolicy := quotaStorageBytes(t, store, manager)
					require.Equal(t, beforeBytes-beforePolicy, afterBytes-afterPolicy, "only legitimate policy bytes may change")
					require.NoError(t, manager.SetDatabaseLimits(ctx, "nornic", nil))
					require.NoError(t, updateQuotaPayload(ctx, store, entity, "healthy"), "both rejected attempts release native authority")
					quotaStorageBytes(t, store, manager)
				})
			}
		}
	}
}
