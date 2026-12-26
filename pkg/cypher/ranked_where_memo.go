package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// rankedWhereHolds tells a ranked cursor for how long the decisions of a Cypher
// predicate compiled at its creation hold (search.SearchOptions.WhereHolds): nil when
// they never do. The cursor owns the decisions (candidateMemories); a
// SearchOptions.Where supplied by an application has no such contract, and ordinary
// requests and ID scans need none.
func (e *StorageExecutor) rankedWhereHolds(ctx context.Context, where string) func(context.Context) bool {
	// Include nested subqueries, but skip literals and quoted identifiers.
	opts := defaultKeywordScanOpts()
	opts.SkipParens, opts.SkipBrackets = false, false
	if strings.Contains(where, "$") ||
		keywordIndexFrom(ctx, where, "CALL", 0, opts) >= 0 || useKeywordIndexFrom(ctx, where, 0, opts) >= 0 ||
		len(e.fabricRecordBindings) != 0 || len(valueBindingsFromContext(ctx)) != 0 {
		return nil
	}
	store := e.storage
	svc := e.search()
	if svc == nil {
		return nil
	}
	version, known, err := storage.ReadGraphMutationVersion(store)
	if !known || err != nil {
		return nil
	}
	index := svc.IndexRevision()
	// Reuse the parsed policy, not a one-time verdict. A plugin may
	// override a stable function while this cursor is open.
	policy := cachedExecutionPolicy(ctx, "RETURN "+where)
	holds := func(ctx context.Context) bool {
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
		current, known, err := storage.ReadGraphMutationVersion(store)
		return err == nil && known && current == version
	}
	if !holds(ctx) {
		return nil
	}
	return holds
}
