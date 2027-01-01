package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/contextslot"
	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// runPipelineClauseRows runs clauses over rows. preparedUnwind is the items
// the statement's leading UNWIND already evaluated; only the invocation that
// runs the statement itself is given them, and every other invocation passes
// nil and evaluates its own clauses' expressions. A caller whose first clause
// reduces its rows may give them as input instead of rows.
func (e *StorageExecutor) runPipelineClauseRows(ctx context.Context, rows []pipelineRow, scope map[string]struct{}, clauses, originalClauses []pipelineClause, output *pipelineRowOutput, preparedUnwind []interface{}, input ...pipelineRowSource) (*ExecuteResult, bool, error) {
	return e.runPipelineClauses(ctx, rows, scope, clauses, originalClauses, output, preparedUnwind, nil, input...)
}

// runPipelineClauses is runPipelineClauseRows for clauses that keep in run what the
// next rows need too, nil when they keep nothing.
func (e *StorageExecutor) runPipelineClauses(ctx context.Context, rows []pipelineRow, scope map[string]struct{}, clauses, originalClauses []pipelineClause, output *pipelineRowOutput, preparedUnwind []interface{}, run *clauseRuns, input ...pipelineRowSource) (scopeResult *ExecuteResult, scopeHandled bool, runErr error) {
	kept := run != nil && run.setUp.holds()
	var from plansInUse
	if run != nil && !kept {
		from = plansInUseOf(ctx) // before anything is read from them
	}
	if kept {
		ctx = run.setUp.ctx
	} else if e.pipelineClausesRequestMutationSources(ctx, clauses) {
		ctx = withPipelineMutationSources(ctx, e.getStorage(ctx))
	}
	if !kept {
		if finish := beginPipelineMutationSourceScope(ctx, e.getStorage(ctx)); finish != nil {
			defer func() {
				if err := finish(); err != nil && runErr == nil {
					scopeResult, scopeHandled, runErr = nil, true, err
				}
			}()
		}
		ctx = withMutationStatement(ctx, clauses)
		programClauses := originalClauses
		// Projections and effects are looked up by the executing clause's syntax.
		// When whitespace normalization re-read the statement, bind that source.
		if len(programClauses) == 0 || len(clauses) > 0 && clauses[0].syntax.Valid() && programClauses[0].syntax.Valid() &&
			clauses[0].syntax.Identity() != programClauses[0].syntax.Identity() &&
			clauses[0].syntax.Source() != programClauses[0].syntax.Source() {
			programClauses = clauses
		}
		var programErr error
		ctx, programErr = e.bindPipelineProgram(ctx, programClauses, scope)
		if programErr != nil {
			return nil, true, programErr
		}
	}
	stream := armedResultStream(ctx)
	// One collector observes the statement, and the record of the clause that
	// started this program is the parent of every clause it runs. An ordinary
	// statement has neither: both stay nil and zero.
	collector := profileRuntimeFromContext(ctx)
	programParent := profileRuntimeProgramParent(ctx)
	result := &ExecuteResult{
		Columns: []string{},
		Rows:    [][]interface{}{},
		Stats:   &QueryStats{},
	}
	wrote := false
	if output != nil {
		wrote = output.wrote
	}
	if kept {
		// A body that is kept deletes nothing.
	} else if pipelineClausesMayDelete(clauses) {
		ctx = contextslot.Ensure[deletedEntities](ctx)
	} else {
		// Every entity property read checks deletion state. Retain its current
		// value here, including absence, instead of searching the request's
		// whole context chain for every property of every row.
		ctx = contextslot.Bind[deletedEntities](ctx)
	}
	// A statement's MERGEs learn which of their nodes it writes once, from
	// all its clauses (a row-ordered stretch below sees only part of them);
	// a subquery or FOREACH body adds what its own clauses write.
	if !kept && output == nil && (pipelineHasClauseKind(clauses, pipelineClauseMerge) ||
		pipelineHasClauseKind(clauses, pipelineClauseCallSubquery) || pipelineHasClauseKind(clauses, pipelineClauseForeach)) {
		ctx = withMergeNodeWrites(ctx, clauses)
	}
	// own are the names that a MATCH of these clauses gave (mutationFilter).
	var own map[string]string
	independentCreate, _ := ctx.Value(pipelineIndependentCreateBatchKey{}).(bool)
	if len(rows) > 1 && !independentCreate {
		prefix, writes := 0, false
		for _, clause := range clauses {
			if clause.kind == pipelineClauseReturn {
				break
			}
			if clause.kind == pipelineClauseWith {
				if _, local := parsePipelineRowWith(ctx, clause); !local {
					break
				}
			}
			switch clause.kind {
			case pipelineClauseCreate, pipelineClauseMerge, pipelineClauseSet, pipelineClauseRemove, pipelineClauseDelete, pipelineClauseForeach:
				writes = true
			case pipelineClauseCall:
				if name, err := extractProcedureName(ctx, clause.text); err == nil {
					if procedure, found := globalProcedureRegistry.Get(name); found && procedure.Spec.writes() {
						writes = true
					}
				}
			}
			prefix++
		}
		// Row by row only while no clause of the stretch reads what another
		// one writes (pipelineWriteStretchConflicts); otherwise clause by
		// clause, as Neo4j does.
		if writes && !pipelineWriteStretchConflicts(ctx, clauses[:prefix], clauses[prefix:]) {
			var retained []pipelineRow
			for _, row := range rows {
				rowScope := make(map[string]struct{}, len(scope))
				for name := range scope {
					rowScope[name] = struct{}{}
				}
				state := &pipelineRowOutput{wrote: wrote}
				partial, handled, err := e.runPipelineClauseRows(ctx, []pipelineRow{row}, rowScope, clauses[:prefix], originalClauses[:prefix], state, nil)
				if !handled || err != nil {
					return partial, handled, err
				}
				addQueryStats(result.Stats, partial.Stats)
				retained = append(retained, state.rows...)
				wrote = state.wrote
				scope, own = state.scope, state.own
			}
			rows = retained
			clauses = clauses[prefix:]
			originalClauses = originalClauses[prefix:]
		}
	}
	var source pipelineRowSource
	if len(input) > 0 {
		source = input[0]
	}
	setupCtx := ctx
	derived, err := e.beginMutationDerivedRun(ctx, clauses)
	if err != nil {
		return nil, true, err
	}
	if derived != nil {
		ctx = context.WithValue(ctx, mutationDerivedRunKey{}, derived)
		// Inner invocations may finish before the statement takes its last
		// write lock. Preserve their facts for the outer native End.
		defer func() {
			if runErr == nil && scopeHandled {
				derived.finishContext = setupCtx
			}
		}()
	}
	frames := clauseFramesFor(ctx, derived)
	var lookupPage *pipelineLookupPage
	var terminalCallColumns []string
	// The rows a MATCH, OPTIONAL MATCH or WITH builds count against the
	// statement's memory limit (#1343).
	memory := memoryScopeFromContext(ctx)
	var callChain boundCallChain
	callChainEnd := 0
	programCtx := ctx
	if run != nil && !kept {
		run.setUp = nil
		if run.ready {
			run.setUp = &clauseSetUp{ctx: setupCtx, from: from, clauses: make([]clauseRun, len(clauses))}
		}
	}
	// filter follows the rows through a clause that turns some away.
	var filter *mutationFilter
	for idx := 0; idx < len(clauses); idx++ {
		clause := clauses[idx]
		if filter != nil {
			source, filter = filter.follow(source, rows, filter.out, filter.end), nil
		}
		// The clause runs under the record that names it, so what it hands on and
		// what its own readers read are reported to it.
		ctx = withClauseReadScope(profileRuntimeClauseContext(programCtx, collector, programParent, clause), clause)
		if frames != nil {
			var err error
			if ctx, err = frames(ctx, clause); err != nil {
				return nil, true, err
			}
		}
		if derived != nil {
			var err error
			if err := derived.start(ctx, idx, rows, scope, source); err != nil {
				return nil, true, err
			}
			ctx, err = derived.domainContext(ctx, idx)
			if err != nil {
				return nil, true, err
			}
		}
		var setup *clauseRun
		if run != nil && run.setUp != nil {
			setup = &run.setUp.clauses[idx]
		}
		if (clause.kind == pipelineClauseWith || clause.kind == pipelineClauseReturn) && !callChain.pagination[idx] && (setup == nil || !setup.unbounded) {
			bounded, err := e.validateRuntimePaginationClause(ctx, clause.text)
			if err != nil {
				return result, true, err
			}
			if setup != nil {
				setup.unbounded = !bounded
			}
		}
		var callBatch *boundTransactionBatch
		if clause.kind == pipelineClauseCallSubquery {
			inTransactions := cypherantlr.DescribeCall(clause.syntax).Batch != nil
			if inTransactions {
				if idx >= callChainEnd {
					maximumRows := len(rows)
					if source != nil {
						maximumRows = -1
					}
					plan, err := e.planPipelineCallChain(ctx, clauses, idx, maximumRows)
					if err != nil {
						return result, true, err
					}
					callChain, err = e.bindTransactionalCallChain(ctx, plan)
					if err != nil {
						return result, true, err
					}
					callChainEnd = plan.end
				}
				callBatch = callChain.batches[idx]
			}
		}
		// A lookup page's RETURN streams its source when the rows arrive in the
		// page's order; every other RETURN keeps the materializing route below.
		pageReturn := false
		var returnPlan *returnProjectionPlan
		if clause.kind == pipelineClauseReturn {
			// Fused input operators can change clause indexes; each retained
			// syntax node still names its own canonical projection.
			if returnPlan = returnProjectionPlanFor(ctx, clause.text, clause); returnPlan == nil {
				return nil, true, unresolvedStatementError()
			}
			pageReturn = source != nil && lookupPage != nil && lookupPage.window == idx && lookupPage.streaming() &&
				returnPlan.valid && !returnPlan.star && !returnPlan.hasAggregate && !returnPlan.distinct
			returnPlan, rows, source = e.openReturnWindow(ctx, returnPlan, stream.windowOf(&clauses[idx]), pageReturn, rows, source)
		}
		if source != nil && clause.kind != pipelineClauseMatch && clause.kind != pipelineClauseWith &&
			clause.kind != pipelineClauseUnwind && clause.kind != pipelineClauseLet && clause.kind != pipelineClauseFilter &&
			!(clause.kind == pipelineClauseCreate && independentCreate) &&
			!(clause.kind == pipelineClauseReturn && (pageReturn || pipelineClauseGroupsSource(ctx, clause) || stream.forClause(&clauses[idx]) != nil)) {
			var completed bool
			rows, completed = materializePipelineSource(ctx, source)
			source = nil
			if !completed {
				return pipelineDecline(ctx, wrote, clause.text)
			}
		}
		if own != nil {
			if !wrote {
				if filter = e.mutationFilterFor(ctx, clause, own); filter != nil {
					source = filter.follow(source, rows, filter.in, func() {})
				}
			}
			if clause.kind == pipelineClauseWith {
				handedOn := make(map[string]string, len(own))
				for _, alias := range carriedNames(ctx, clause, own) {
					if alias != "" {
						handedOn[alias] = alias
					}
				}
				own = handedOn
			}
		}
		switch clause.kind {
		case pipelineClauseLet, pipelineClauseFilter:
			input := source
			if input == nil {
				input = pipelineRowsSource(rows)
			}
			transformed, err := e.pipelineSharedClauseSource(ctx, input, clause)
			if err != nil {
				return nil, true, err
			}
			if clause.kind == pipelineClauseLet {
				projections, err := parsePipelineLet(clause.text)
				if err != nil {
					return nil, true, err
				}
				for _, projection := range projections {
					scope[projection.alias] = struct{}{}
				}
			}
			source, rows = profileRuntimeClauseOutputSource(ctx, collector, transformed), nil
			continue
		case pipelineClauseMatch:
			if setup != nil && setup.match.serves(source, rows) {
				source, rows = setup.match.feed(source, rows, scope), nil
				continue
			}
			hint := e.pipelineMatchHint(ctx, clauses[idx+1:])
			if lookupPage == nil && idx == 0 && source == nil && len(rows) == 1 && len(scope) == 0 &&
				len(pipelineImports(ctx)) == 0 && pipelinePageOnlyParameters(rows[0]) {
				// The statement's driving MATCH may fill a page over its
				// per-row node lookups: its source reads ahead only as far as
				// the window consumes.
				if page, supported := e.pipelineLookupPageFor(ctx, clauses); supported {
					lookupPage = page
					hint.lookupPage = page
				}
			}
			if w, ok := nativeTransactionView(e.getStorage(ctx)); ok && w.owner != nil {
				hint.writeTail = clauses[idx+1:]
			}
			if collector == nil && len(pipelineImports(ctx)) == 0 && idx+2 < len(clauses) {
				hint.orderedFirstTail = clauseTailFor(ctx, clauses[idx+1:]).orderedFirst(ctx) != nil
			}
			hint.oneRow = source == nil && len(rows) == 1
			hint.first = hint.oneRow && idx == 0
			if hint.first {
				hint.scored = e.cosineNeeds(ctx, clauses)
			}
			hint.streamScan = hint.oneRow && len(scope) == 0 && (stream.streamsScan(clauses) ||
				idx+1 < len(clauses) && pipelineScanFeeds(ctx, clauses[idx+1], hint) && len(pipelineImports(ctx)) == 0 && pipelinePageOnlyParameters(rows[0]))
			input := source
			var again *matchRun
			if setup != nil && hint.lookupPage == nil && !hint.streamScan && matchWindowIsFixed(ctx, e, clauses[idx+1:]) {
				again = &matchRun{oneRow: hint.oneRow}
				again.input = matchInput{source: source, rows: rows}
				input = again.input.visit
			} else if input == nil {
				input = pipelineRowsSource(rows)
			}
			hint.terminalReturnSource = again == nil && collector == nil && idx+2 == len(clauses) &&
				clauses[idx+1].kind == pipelineClauseReturn &&
				stream.forClause(&clauses[idx+1]) == nil
			matchText := e.pipelineNamedMatch(ctx, clause.text, "MATCH")
			shape := matchClauseShapeFor(ctx, matchText)
			var matched pipelineRowSource
			var supported bool
			var err error
			if !shape.repeatable {
				matched, supported, err = e.pipelineNodeMatchSourceWithHint(ctx, input, shape, hint)
			}
			if err != nil {
				return nil, true, err
			}
			if supported {
				matched = e.pipelineMatchAdmissionSource(ctx, matched, clause.text)
				source, rows = profileRuntimeClauseOutputSource(ctx, collector, matched), nil
				own = ownNames(ctx, e, own, scope, clause.text, "MATCH")
				addPipelinePatternBindings(ctx, e, scope, clause.text, "MATCH")
				if again != nil {
					setup.match = again.keep(ctx, e, source, clause.text)
				}
				continue
			}
			if source != nil {
				var completed bool
				rows, completed = materializePipelineSource(ctx, source)
				source = nil
				if !completed {
					return pipelineDecline(ctx, wrote, clause.text)
				}
			}
			newRows, ok, err := e.pipelineApplyMatchShape(ctx, rows, shape, hint)
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			if err := memory.growRows(newRows); err != nil {
				return nil, true, err
			}
			e.pipelineAdmitMatchedRows(ctx, newRows, clause, "MATCH")
			rows = newRows
			own = ownNames(ctx, e, own, scope, clause.text, "MATCH")
			addPipelinePatternBindings(ctx, e, scope, clause.text, "MATCH")
		case pipelineClauseOptionalMatch:
			if expanded, supported := e.pipelineOptionalGroupSource(ctx, rows, clause, clauses[idx+1:]); supported {
				source, rows = profileRuntimeClauseOutputSource(ctx, collector, expanded), nil
				addPipelinePatternBindings(ctx, e, scope, clause.text, "OPTIONAL MATCH")
				continue
			}
			matchCtx := ctx
			if optionalRelationshipGuardForCreate(ctx, clause, clauses[idx+1:]) {
				matchCtx = mutationRelationshipDecisionContext(ctx)
			}
			needed := e.pipelineMatchHint(ctx, clauses[idx+1:]).needed
			newRows, err := e.pipelineApplyOptionalMatch(matchCtx, rows, e.pipelineNamedMatch(ctx, clause.text, "OPTIONAL MATCH"), needed)
			if err != nil {
				return nil, true, err
			}
			if err := memory.growRows(newRows); err != nil {
				return nil, true, err
			}
			e.pipelineAdmitMatchedRows(ctx, newRows, clause, "OPTIONAL MATCH")
			rows = newRows
			addPipelinePatternBindings(ctx, e, scope, clause.text, "OPTIONAL MATCH")
		case pipelineClauseCreate:
			end := idx + 1
			for end < len(clauses) && clauses[end].kind == pipelineClauseCreate {
				// Publish every earlier CREATE row before a later CREATE
				// reads those writes. Only independent clauses share a plan.
				if pipelineWriteStretchConflicts(ctx, clauses[idx:end+1], nil) {
					break
				}
				end++
			}
			if frames != nil && end > idx+1 {
				var err error
				if ctx, err = frames(ctx, clause, clauses[idx+1:end]...); err != nil {
					return nil, true, err
				}
			}
			ctx := withMutationClause(ctx, clauses[idx:end]...)
			var newRows []pipelineRow
			var created *ExecuteResult
			var ok bool
			var err error
			if source != nil && independentCreate {
				newRows, created, ok, err = e.pipelineCreateSource(ctx, source, clauses[idx:end])
				source = nil
			} else {
				newRows, created, ok, err = e.pipelineApplyCreateClauses(ctx, rows, clauses[idx:end])
			}
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			rows = newRows
			e.holdRowEntities(ctx, rows)
			for _, createClause := range clauses[idx:end] {
				addPipelinePatternBindings(ctx, e, scope, createClause.text, "CREATE")
			}
			addQueryStats(result.Stats, created.Stats)
			if created.Metadata != nil {
				result.Metadata = created.Metadata
			}
			idx = end - 1
			wrote = true
		case pipelineClauseMerge:
			ctx := withMutationClause(ctx, clause)
			newRows, stats, err := e.pipelineApplyMerge(ctx, rows, clause.text, clauses[:idx])
			if err != nil {
				return nil, true, err
			}
			rows = newRows
			addPipelinePatternBindings(ctx, e, scope, clause.text, "MERGE")
			if stats != nil {
				addQueryStats(result.Stats, stats)
			}
			wrote = true
			e.holdRowEntities(ctx, rows)
		case pipelineClauseDelete:
			ctx := withMutationClause(ctx, clause)
			stats, ok, err := e.pipelineApplyDelete(ctx, rows, scope, clause.text, clauses[:idx])
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			addQueryStats(result.Stats, stats)
			wrote = true
		case pipelineClauseSet:
			admitted := clauses[:idx]
			for idx+1 < len(clauses) && clauses[idx+1].kind == pipelineClauseSet {
				idx++
			}
			assignment := clause.text
			if following := clauses[len(admitted)+1 : idx+1]; len(following) != 0 {
				if frames != nil {
					var err error
					ctx, err = frames(ctx, clause, following...)
					if err != nil {
						return nil, true, err
					}
					frame, _ := mutationReadUseFrameOf(ctx)
					assignment = frame.clauseSource
				} else {
					for _, next := range following {
						assignment += " " + next.text
					}
				}
			}
			ctx := withMutationClause(ctx, clauses[len(admitted):idx+1]...)
			stats, retained, ok, err := e.pipelineApplyAdmittedSet(ctx, rows, assignment, admitted)
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			// A row the committed image no longer admits is gone from what the
			// clauses after this one see.
			rows = retained
			addQueryStats(result.Stats, stats)
			wrote = true
		case pipelineClauseRemove:
			ctx := withMutationClause(ctx, clause)
			retained, err := e.pipelineApplyAdmittedRemove(ctx, rows, clause.text, result, clauses[:idx])
			if err != nil {
				return nil, true, err
			}
			rows = retained
			wrote = true
		case pipelineClauseWith:
			// The execution frame is the authoritative variable owner. It
			// already includes wildcard exports, scoped imports and UNION
			// branches; no syntax reader reconstructs those scopes.
			if name := clause.embeddingCandidate; name != "" {
				if binding, bound := pipelineFrameBinding(ctx, scope, name); !bound {
					if wrapper, ok := ctx.Value(ctxKeyTxStorage).(*transactionStorageWrapper); ok {
						mutated := wrapper.snapshotMutatedNodeIDs()
						if err := e.applyInlineEmbeddingMutations(ctx, mutated); err != nil {
							return nil, true, err
						}
						wrapper.clearMutatedNodeIDs(mutated)
					} else {
						return nil, true, localizedError(localization.CypherCoreEmbeddingTransactionStorageRequired(), nil)
					}
					continue
				} else {
					// The candidate projects the binding the frame resolved, not
					// the EMBEDDING name its own occurrence spells.
					clause = composedPipelineClause(ctx, pipelineClauseWith, "WITH "+binding)
				}
			}
			// Carry imports after an aggregating projection so they do not add
			// grouping or DISTINCT keys. Other WITH clauses project imports in
			// pipelineClausesCarrying.
			carried := pipelineImports(ctx)
			carryAfter := len(carried) > 0 && pipelineClauseAggregates(ctx, clause)
			if source != nil && len(carried) == 0 && idx+1 < len(clauses) && collector == nil {
				if plan := clauseTailFor(ctx, clauses[idx:]).orderedFirst(ctx); plan != nil {
					source = e.pipelineOrderedFirstSource(ctx, source, *plan)
					next, err := pipelineProjectionScope(ctx, scope, clause.text, nil)
					if err != nil {
						return nil, true, err
					}
					scope = next
					continue
				}
			}
			if source != nil && !carryAfter {
				if windowed, supported := e.pipelineWithWindowSource(ctx, source, rows, clause); supported {
					source = profileRuntimeClauseOutputSource(ctx, collector, windowed)
					next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
					if err != nil {
						return nil, true, err
					}
					scope = next
					continue
				}
				if lookupPage != nil && lookupPage.window == idx && lookupPage.orderProperty != "" && lookupPage.stream != nil {
					if windowed, supported := e.pipelineLookupPageWithSource(ctx, source, clause, lookupPage); supported {
						source = profileRuntimeClauseOutputSource(ctx, collector, windowed)
						next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
						if err != nil {
							return nil, true, err
						}
						scope = next
						continue
					}
				}
				if plan, local := parsePipelineRowWith(ctx, clause); local {
					source = profileRuntimeClauseOutputSource(ctx, collector, e.pipelineWithRowSource(ctx, source, plan))
					next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
					if err != nil {
						return nil, true, err
					}
					scope = next
					continue
				}
			}
			if source != nil {
				if !pipelineClauseGroupsSource(ctx, clause) {
					var completed bool
					rows, completed = materializePipelineSource(ctx, source)
					source = nil
					if !completed {
						return pipelineDecline(ctx, wrote, clause.text)
					}
				}
			}
			var windowed bool
			if source == nil {
				if rows, windowed = e.openWithWindow(ctx, clause, rows); !windowed && getExpressionFailure(ctx) != nil {
					return pipelineDecline(ctx, wrote, clause.text)
				}
			}
			if err := e.validatePipelineWithRows(ctx, rows, clause); err != nil {
				return nil, true, err
			}
			// The rows just validated are the clause's input when no
			// stream feeds it.
			rowsValidated := source == nil
			if source == nil {
				source = pipelineRowsSource(rows)
			}
			newRows, ok := e.pipelineApplyOpenedWith(ctx, rows, clause, source, rowsValidated, windowed)
			source = nil
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			if err := memory.growRows(newRows); err != nil {
				return nil, true, err
			}
			rows = newRows
			if derived != nil {
				if err := derived.produced(ctx, idx, rows); err != nil {
					return nil, true, err
				}
			}
			next, err := pipelineProjectionScope(ctx, scope, clause.text, pipelineImports(ctx))
			if err != nil {
				return nil, true, err
			}
			scope = next
			if carryAfter {
				carryPipelineImports(rows, scope, carried)
			}
		case pipelineClauseUnwind:
			iteration, found := iterationClauseFor(clause)
			if !found {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			// The statement's leading UNWIND runs on the one row the statement
			// starts with, so the items the statement prepared are that clause's
			// values. Every other UNWIND — a later clause, a repeated one, or one
			// of several input rows — evaluates its own expression here. The
			// preparation is claimed once and released either way.
			var prepared []interface{}
			if idx == 0 && len(rows) == 1 {
				prepared = preparedUnwind
			}
			preparedUnwind = nil
			input := source
			if source = nil; input == nil {
				input = pipelineRowsSource(rows)
			}
			unwound, consumed, ok := e.pipelineUnwindSource(ctx, input, clauses[idx:], prepared)
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			scope[iteration.variable] = struct{}{}
			for offset := 1; offset <= consumed; offset++ {
				next, err := pipelineProjectionScope(ctx, scope, clauses[idx+offset].text, pipelineImports(ctx))
				if err != nil {
					return nil, true, err
				}
				scope = next
			}
			idx += consumed
			// The WITHs that ran in the source have refused what they refuse.
			unwound = e.pipelineMatchHint(ctx, clauses[idx+1:]).needed.window().source(unwound)
			if idx+1 < len(clauses) && (clauses[idx+1].kind == pipelineClauseUnwind || pipelineClauseGroupsSource(ctx, clauses[idx+1]) || stream.forClause(&clauses[idx+1]) != nil) {
				source = profileRuntimeClauseOutputSource(ctx, collector, unwound)
				rows = nil
				continue
			}
			rows, ok = materializePipelineSource(ctx, unwound)
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			if len(rows) > 1 && idx+1 < len(clauses) {
				// The rows the UNWIND made are its own output, handed to the
				// clauses that run once for all of them.
				profileRuntimeClauseOutputRows(ctx, collector, len(rows))
				state := &pipelineRowOutput{wrote: wrote}
				if output != nil {
					state = output
					state.wrote = wrote
				}
				remaining, handled, err := e.runPipelineClauses(programCtx, rows, scope, clauses[idx+1:], originalClauses[idx+1:], state, nil, setup.following(run))
				if remaining != nil {
					addQueryStats(remaining.Stats, result.Stats)
				}
				return remaining, handled, err
			}
		case pipelineClauseCall:
			sole := idx == 0 && !clause.optional && len(rows) == 1 && len(scope) == 0
			callCtx := e.withProcedureDemand(withMutationClause(ctx, clause), clause.text, clauses[idx+1:], sole)
			var newRows []pipelineRow
			var yielded []string
			ok := true
			var err error
			if clause.optional {
				newRows, err = pipelineApplyOptionally(rows, func(row []pipelineRow) ([]pipelineRow, []string, bool, error) {
					rowsOut, names, handled, err := e.pipelineApplyProcedureCall(callCtx, row, clause.text, result.Stats)
					yielded = names
					return rowsOut, names, handled, err
				}, &ok)
			} else {
				newRows, yielded, ok, err = e.pipelineApplyProcedureCall(callCtx, rows, clause.text, result.Stats)
			}
			if err != nil {
				return nil, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			rows = newRows
			if len(yielded) != 0 {
				e.holdRowEntities(ctx, newRows, yielded...)
			}
			for _, name := range yielded {
				scope[name] = struct{}{}
			}
			if name, err := extractProcedureName(ctx, clause.text); err == nil {
				if procedure, found := globalProcedureRegistry.Get(name); found && procedure.Spec.writes() {
					wrote = true
				}
			}
		case pipelineClauseCallSubquery:
			callMetadata := &pipelineCallMetadata{scope: scope, batch: callBatch}
			var newRows []pipelineRow
			var stats *QueryStats
			ok := true
			var err error
			if clause.optional && len(rows) > 0 {
				stats = &QueryStats{}
				newRows, err = pipelineApplyOptionally(rows, func(row []pipelineRow) ([]pipelineRow, []string, bool, error) {
					rowsOut, rowStats, handled, err := e.pipelineApplyCallSubqueryWithMetadata(ctx, row, clause, callMetadata)
					addQueryStats(stats, rowStats)
					return rowsOut, callMetadata.columns, handled, err
				}, &ok)
			} else {
				newRows, stats, ok, err = e.pipelineApplyCallSubqueryWithMetadata(ctx, rows, clause, callMetadata)
			}
			addQueryStats(result.Stats, stats)
			if err != nil {
				return result, true, err
			}
			if !ok {
				return pipelineDecline(ctx, wrote, clause.text)
			}
			rows = newRows
			terminalCallColumns = append(terminalCallColumns[:0], callMetadata.columns...)
			for _, name := range callMetadata.columns {
				scope[name] = struct{}{}
			}
			// The CALL clause's effect is the statement-effect owner's answer for
			// the clause that runs: a registered WRITE procedure in the body is a
			// write even though the text carries no updating clause.
			callInfo, infoErr := e.analyzer.Analyze(ctx, clause.text)
			if infoErr != nil {
				return result, true, infoErr
			}
			if callInfo.Writes() || callMetadata.batch != nil {
				wrote = true
			}
		case pipelineClauseForeach:
			stats, err := e.pipelineApplyForeach(ctx, rows, clause)
			if err != nil {
				return nil, true, err
			}
			addQueryStats(result.Stats, stats)
			wrote = true
		case pipelineClauseReturn:
			if stream.forClause(&clauses[idx]) != nil {
				columns, streamedRows, handled, err := e.pipelineStreamReturn(ctx, stream, rows, source, clauses, originalClauses, idx, scope, wrote)
				if !handled || err != nil {
					return nil, handled, err
				}
				result.Columns, result.Rows = columns, streamedRows
				// pipelineStreamReturn records each row it successfully emits,
				// including buffered rows; counting the buffer again doubles it.
				return result, true, nil
			}
			if setup == nil || !setup.validated {
				if err := e.validatePipelineProjectionValues(ctx, rows, clause, "RETURN"); err != nil {
					return nil, true, err
				}
				if setup != nil {
					setup.validated, setup.validation = true, compileProjectionValidationPlans(ctx, projectionExpressions(ctx, clause, "RETURN"))
				}
			} else if err := e.validateProjectionValidationPlans(ctx, rows, setup.validation); err != nil {
				return nil, true, err
			}
			// The rows just validated are the clause's input when no
			// stream feeds it.
			rowsValidated := source == nil
			if source == nil {
				source = pipelineRowsSource(rows)
			}
			if pageReturn {
				rows = nil // the page's rows come from source, in the clause's order
			}
			final, ok := e.pipelineApplyReturnPlan(ctx, rows, returnPlan, source, rowsValidated)
			source = nil
			if !ok {
				if failure := getExpressionFailure(ctx); failure != nil && final != nil {

					return final, true, failure
				}
				return pipelineDecline(ctx, wrote, clause.text)
			}

			result.Columns = final.Columns
			result.Rows = final.Rows
			profileRuntimeClauseOutputRows(ctx, collector, len(final.Rows))
			// RETURN is always last.
			return result, true, nil
		}
		if collector != nil && profileRuntimeClauseRunsRows(clause.kind) {
			profileRuntimeClauseOutputRows(ctx, collector, len(rows))
		}
		_ = idx
	}
	if source != nil {
		var completed bool
		rows, completed = materializePipelineSource(ctx, source)
		if !completed {
			return pipelineDecline(ctx, wrote, "end of pipeline")
		}
	}
	// A statement ending with a write has no columns and no rows, as in
	// Neo4j (#676).
	if output != nil {
		output.rows = rows
		output.scope = scope
		output.own = own
		output.wrote = wrote
	}
	if output == nil && len(clauses) > 0 && clauses[len(clauses)-1].kind == pipelineClauseCallSubquery {
		// A terminal CALL contributes its columns only when its body returns.
		body, retained := callBodyFromSyntax(clauses[len(clauses)-1])
		if retained && queryBodyReturns(body) {
			result = callPipelineResultFromRows(rows, nil, result.Stats, terminalCallColumns)
		}
	}
	return result, true, nil
}
