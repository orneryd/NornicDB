package cypher

import (
	"context"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// One ranked cursor owns the decisions. Never retain nodes, parameters,
// snapshots or arbitrarily large ID buffers in the memo.
const (
	rankedWhereMaxIDs      = 4096
	rankedWhereMaxKeyBytes = 128 << 10
)

// memoizeRankedWhere is only for the Cypher predicate compiled at cursor
// creation. A SearchOptions.Where supplied by an application has no such
// contract. Ordinary requests and ID scans do not need a cross-page memo.
func (e *StorageExecutor) memoizeRankedWhere(ctx context.Context, where string, evaluate func(context.Context, *storage.Node) (bool, error)) func(context.Context, *storage.Node) (bool, error) {
	// Include nested subqueries, but skip literals and quoted identifiers.
	opts := defaultKeywordScanOpts()
	opts.SkipParens, opts.SkipBrackets = false, false
	if !mayContainSubqueryExpression(where) || strings.Contains(where, "$") ||
		keywordIndexFrom(ctx, where, "CALL", 0, opts) >= 0 || useKeywordIndexFrom(ctx, where, 0, opts) >= 0 ||
		len(e.fabricRecordBindings) != 0 || len(valueBindingsFromContext(ctx)) != 0 {
		return evaluate
	}
	store, ok := e.storage.(*storage.NamespacedEngine)
	if !ok {
		return evaluate
	}
	switch store.GetInnerEngine().(type) {
	case *storage.BadgerEngine, *storage.MemoryEngine:
	default:
		return evaluate
	}
	svc := e.search()
	if svc == nil {
		return evaluate
	}
	version, ok := store.GraphMutationVersion()
	if !ok {
		return evaluate
	}
	index := svc.IndexRevision()
	// Reuse the parsed policy, not a one-time verdict. A plugin may
	// override a stable function while this cursor is open.
	policy := cachedExecutionPolicy(ctx, "RETURN "+where)
	valid := func(ctx context.Context) bool {
		reader, _ := ctx.Value(retrievalExecutorKey{}).(*StorageExecutor)
		if reader == nil || reader.storage != store || reader.fineGrainedGraph != nil ||
			auth.FineGrainedRequestFromContext(ctx) != nil || contextPermissions(ctx) != nil ||
			reader.inTransaction(ctx) || reader.queryPropertyDecayEnabled() ||
			!reader.StatementCacheSelectionValid() || reader.search() != svc ||
			svc.IndexRevision() != index || policy.generation != globalProcedureRegistry.generation.Load() {
			return false
		}
		if _, signedIn := authenticatedUserFromContext(ctx); signedIn {
			return false
		}
		if viewport, ok := TemporalViewportFromContext(ctx); ok && viewport.Enabled() {
			return false
		}
		if !policy.allows(ctx, newExecutionBindings(ctx), 0) {
			return false
		}
		current, known := store.GraphMutationVersion()
		return known && current == version
	}
	if !valid(ctx) {
		return evaluate
	}
	var mu sync.Mutex
	remaining := rankedWhereMaxKeyBytes
	decisions := make(map[storage.EntityIdentity]bool)
	return func(asking context.Context, candidate *storage.Node) (bool, error) {
		if err := asking.Err(); err != nil {
			return false, err
		}
		if candidate == nil {
			return evaluate(asking, candidate)
		}
		id := candidate.Identity()
		if id.LocalID == "" || len(id.Database)+len(id.LocalID) > 256 || !valid(asking) {
			return evaluate(asking, candidate)
		}
		mu.Lock()
		admitted, seen := decisions[id]
		mu.Unlock()
		if seen {
			if err := asking.Err(); err != nil {
				return false, err
			}
			return admitted, nil
		}
		admitted, err := evaluate(asking, candidate)
		if err != nil {
			return false, err
		}
		if err = asking.Err(); err != nil {
			return false, err
		}
		if valid(asking) {
			mu.Lock()
			n := len(id.Database) + len(id.LocalID)
			if _, exists := decisions[id]; !exists && n <= remaining && len(decisions) < rankedWhereMaxIDs {
				remaining -= n
				id.Database = strings.Clone(id.Database)
				id.LocalID = strings.Clone(id.LocalID)
				decisions[id] = admitted
			}
			mu.Unlock()
		}
		return admitted, nil
	}
}
