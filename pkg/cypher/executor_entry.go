// Author: Codex, NOR-180 terminal WAL outcome propagation, 2026-10-26.
package cypher

import (
	"context"
	"encoding/hex"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/transportread"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/config"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/fabric"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"go.opentelemetry.io/otel/attribute"
)

// Execute parses and executes a Cypher query with optional parameters.
//
// This is the main entry point for Cypher query execution. The method handles
// the complete query lifecycle: parsing, validation, parameter substitution,
// execution planning, and result formatting.
//
// Parameters:
//   - ctx: Context for cancellation and timeouts
//   - cypher: Cypher query string
//   - params: Optional parameters for $param substitution
//
// Returns:
//   - ExecuteResult with columns and rows
//   - Error if query parsing or execution fails
//
// Example:
//
//	// Simple query without parameters
//	result, err := executor.Execute(ctx, "MATCH (n:Person) RETURN n.name", nil)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Parameterized query
//	params := map[string]interface{}{
//		"name": "Alice",
//		"minAge": 25,
//	}
//	result, err = executor.Execute(ctx, `
//		MATCH (n:Person {name: $name})
//		WHERE n.age >= $minAge
//		RETURN n.name, n.age
//	`, params)
//
//	// Process results
//	// emit "Columns: %v" via the configured logger
//	for _, row := range result.Rows {
//		// process row (e.g. emit "Row: %v" via the configured logger)
//	}
//
// Supported Query Types:
//
//	Core Clauses:
//	- MATCH: Pattern matching and traversal
//	- OPTIONAL MATCH: Left outer joins (returns nulls for no matches)
//	- CREATE: Node and relationship creation
//	- MERGE: Upsert operations with ON CREATE SET / ON MATCH SET
//	- DELETE / DETACH DELETE: Node and relationship deletion
//	- SET: Property updates
//	- REMOVE: Property and label removal
//
//	Projection & Chaining:
//	- RETURN: Result projection with expressions, aliases, aggregations
//	- WITH: Query chaining and intermediate aggregation
//	- UNWIND: List expansion into rows
//
//	Filtering & Ordering:
//	- WHERE: Filtering conditions (=, <>, <, >, <=, >=, IS NULL, IS NOT NULL, IN, CONTAINS, STARTS WITH, ENDS WITH, AND, OR, NOT)
//	- ORDER BY: Result sorting (ASC/DESC)
//	- SKIP / LIMIT: Pagination
//
//	Aggregation Functions:
//	- COUNT, SUM, AVG, MIN, MAX, COLLECT
//
//	Procedures & Functions:
//	- CALL: Procedure invocation (db.labels, db.propertyKeys, db.index.vector.*, etc.)
//	- CALL {}: Subquery execution with UNION support
//
//	Advanced:
//	- UNION / UNION ALL: Query composition
//	- FOREACH: Iterative updates
//	- LOAD CSV: Data import
//	- EXPLAIN / PROFILE: Query analysis
//	- SHOW: Schema introspection
//
//	Path Functions:
//	- shortestPath / allShortestPaths
//
// Error Handling:
//
//	Returns detailed error messages for syntax errors, type mismatches,
//	and execution failures with Neo4j-compatible error codes.
func (e *StorageExecutor) Execute(ctx context.Context, cypher string, params map[string]interface{}) (result *ExecuteResult, retErr error) {
	// A first-party transport claims the result it reads in place
	// (internal/transportread). The claim is this statement's: it is taken here,
	// before a procedure or custom callback runs, so a statement this one runs on
	// the caller's behalf delivers owned results again.
	ctx, claimed := transportread.Take(ctx)
	delivery := ownedDelivery
	if claimed {
		delivery = transportDelivery
	}
	return e.execute(ctx, cypher, params, nil, true, delivery)
}

// executeRouted continues the same semantic statement through a transparent
// dispatcher, so it continues the same delivery too. Public Execute, including
// independent reentrant calls made by consumers, always starts a fresh outcome
// instead.
func (e *StorageExecutor) executeRouted(ctx context.Context, cypher string, params map[string]interface{}, delivery resultDelivery) (*ExecuteResult, error) {
	var outcome *statementOutcome
	if statement, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext); ok {
		outcome = statement.outcome
	}
	return e.execute(ctx, cypher, params, outcome, false, delivery)
}

func (e *StorageExecutor) execute(ctx context.Context, cypher string, params map[string]interface{}, outcome *statementOutcome, clientText bool, delivery resultDelivery) (result *ExecuteResult, retErr error) {
	// Result-cache hits can bypass storage entirely. Existing transactions
	// must still be able to finish while the restore drains their reads.
	if engine := e.propertyDecayEngine; engine != nil {
		if err := engine.CheckQueryAdmission(); err != nil && !e.HasActiveTransaction() {
			return nil, err
		}
	}
	if err := admitHistoricalStatement(ctx, cypher); err != nil {
		return nil, err
	}
	member := e.membership(ctx)
	if member.statement != nil && member.statement.executor.nativeOrigin != nil {
		var release func()
		ctx, release = bindNativeStatementLifetime(ctx, member.statement.executor.nativeOrigin)
		defer release()
	}
	if member.storage != nil && (member.transaction == nil || member.transaction.controller != e) {
		ctx = context.WithValue(ctx, ctxKeyTxStorage, member.storage)
	}
	if member.statement != nil {
		ctx = &compositeContext{Context: ctx, statement: member.statement, storage: member.storage}
	}
	if member.transaction != nil && (member.statement == nil || member.statement.nativeRoot == nil) && e.txContext == nil && bareTransactionCommand(cypher) == "" && !transactionScriptShape(cypher) {
		e = e.cloneWithStorage(e.storage)
		e.txContext = member.transaction
	}

	// Preserve the existing explicit transaction failure contract. Terminal
	// completion owns bookkeeping; uncommitted MERGE replay policy stays outside.
	if e.txContext != nil && e.txContext.active && ctx.Value(ctxKeyTxStorage) == nil {
		// The owner's operation excludes an end from outside it
		// (transactionEnd); a termination that arrives meanwhile is applied
		// when it returns, after the failure rule below.
		if running := e.txContext.running; running != nil && running.end != nil {
			running.enterOwner()
			defer running.leaveOwner(ctx)
		}
		clientStream := passedResultStream(ctx)
		defer func() {
			if cause := recover(); cause != nil {
				e.failTransaction(ctx, fmt.Errorf("statement panicked: %v", cause))
				panic(cause)
			}
			if clientStream.streamed() && !EndsTransaction(retErr) {
				// The client has not reached this error, and may give the
				// answer up before it does: the caller fails the transaction
				// where it reports the error, as Neo4j does.
				return
			}
			e.failTransaction(ctx, retErr)
		}()
	}

	var statement *statementExecutionContext
	ctx, source := cyphertext.WithSource(ctx, cypher)
	if source.Err != nil {
		if invalid, ok := source.Err.(*cyphertext.UnicodeSourceError); ok {
			return nil, invalidUnicodeLiteralError(invalid.Offset)
		}
		return nil, source.Err
	}
	// Retain the original credential context across admission and routing errors.
	// journalCtx is the originating request context. A statement that panics
	// before creation has no terminal journal, so its completion must not be
	// recorded into an enclosing statement's journal.
	journalCtx := ctx
	defer func(original string) {
		owner, journaled := journalCtx, false
		if statement != nil {
			owner, journaled = statement, true
		}
		completeStatementTerminalOutcome(owner, journaled, &result, &retErr, func() {
			redactAdminCommandErrorSource(source, original, &retErr, statementCredentials(ctx))
			retErr = nornicerrors.ProjectTerminalOutcomeMessages(retErr, func(display error) error {
				redactAdminCommandErrorSource(source, original, &display, statementCredentials(ctx))
				return display
			})
		})
	}(cypher)
	// One classification decides both the credential context and the
	// collected statistics: an administration command carries the caller's
	// credentials for error redaction and is not recorded by the QUERIES
	// collector.
	administrative := StatementDatabase("", source.Text) == "system"
	if administrative {
		ctx = withStatementCredentials(ctx, cypher)
	}
	// The statement's context (deadlineCtx, once the database's query limits
	// apply) ends at the first of its deadlines, and its cause names that
	// deadline's owner: a Bolt client's tx_timeout, the server's statement
	// timeout, the database's query time limit. A deadline error the
	// statement returns is that owner's transaction timeout (#1339); a
	// deadline no owner installed (a caller's own budget, a dependency's
	// timeout) keeps its error as it is.
	deadlineCtx := ctx
	defer func() {
		if retErr != nil {
			retErr = nornicerrors.MarkStatementTimeout(retErr, context.Cause(deadlineCtx))
		}
	}()
	defer func() {
		if result != nil && retErr == nil && result.MapKeyOrders == nil {
			if orders := snapshotMapKeyOrders(ctx); len(orders) > 0 {
				result.MapKeyOrders = orders
			}
		}
	}()
	// A result stream the caller passed is for this statement only, not for
	// the statements it runs on its behalf (#939).
	stream := passedResultStream(ctx)
	if stream != nil {
		stream.taken = true
	}
	if stream != nil && stream.held.limit != nil {
		// A complete result is counted as the caller gets it, whichever route
		// made it. A refusal is the statement's error, also when a stage's
		// caller has recovered from it.
		heldStatements.Add(1)
		defer func() {
			heldStatements.Add(-1)
			if stream.held.refused != nil {
				result, retErr = nil, stream.held.refused
			} else if retErr == nil && result != nil && !stream.streamed() {
				if err := stream.Settle(result.Rows); err != nil {
					result, retErr = nil, err
				}
			}
		}()
	}
	e.resetHotPathTrace()
	// A result served from the result cache that returns no node or
	// relationship has no access to record (resultHasMaterializedEntities).
	recordAccess := true
	defer func() {
		if recordAccess && retErr == nil && result != nil {
			e.recordMaterializedResultAccess(ctx, result)
		}
	}()

	// TRC-15: top-level cypher execute span. Started before timing so the
	// span duration matches the metric observation window exactly. The span
	// is ended in the same defer that emits the slow-query log.
	ctx, execSpan := e.startExecuteSpan(ctx, "", cypher)

	// TRC-17: propagate span context to the storage layer so storage spans
	// nest as children of the cypher execute span.
	if te, ok := e.storage.(*storage.TracedEngine); ok {
		te.SetContext(ctx)
	}

	// D-04c slow-query log timing. Captured at the top so the threshold check
	// covers every Execute return path (early-out, fabric, normal). Pre-bind
	// the original query text — by the time the deferred emission fires,
	// `cypher` has been normalized; we want to log what the client submitted.
	slowStart := time.Now()
	elapsed := e.executionElapsed
	if elapsed == nil {
		elapsed = time.Since
	}
	ctx = e.bindStatementRecord(ctx)
	_, nested := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	statement = e.newStatementExecutionContext(ctx, slowStart.UTC(), outcome)
	if !nested {
		// The counters of the client's statement: a nested one can still be
		// rolled back with the statement that runs it.
		defer func() {
			if retErr == nil && result != nil && result.Stats.changes() {
				publishStatementChange(statement, e.changeKind())
			}
		}()
	}
	var embeddingGeneration uint64
	if statement.embedders != nil {
		embeddingGeneration = statement.embedders.published.generation
	}
	ctx = statement
	// Logging is part of the statement's deadline. Release registry and query
	// limit contexts after its deferred emission, so normal completion does
	// not look like cancellation to the redactor.
	originalCypher := cypher
	collectionGeneration := e.queryStatistics.start(originalCypher, slowStart, administrative)
	var executionDuration time.Duration
	var running runningStatement
	var queryLimitCancel context.CancelFunc
	defer func() {
		statementErr := ctx.Err()
		if retErr == nil && running.tx != nil && !running.autoCommit && e.txContext != nil && e.txContext.active {
			if tracker := running.tx.memory.Load(); tracker != nil {
				if storageTx, ok := e.txContext.tx.(*storage.BadgerTransaction); ok {
					if err := tracker.settleStaged(storageTx.StagedMemoryBytes()); err != nil {
						result, retErr = nil, err
					}
				}
			}
		}
		if err := running.memoryFailure(); err != nil && !statement.outcome.committed() {
			if statementErr != nil && (statementErr == context.Canceled || statementErr == context.DeadlineExceeded) {
				result, retErr = nil, statement.outcome.retainTerminalFailures(statementErr)
			} else {
				result, retErr = nil, statement.outcome.retainTerminalFailures(err)
			}
		} else if retErr == nil && result != nil && running.memory != nil && !statement.outcome.committed() {
			// A nested execution hands its retained rows to its parent scope.
			if err := running.memory.handOver(running.memoryMark, result.Rows); err != nil {
				result, retErr = nil, err
			}
			running.memory = nil
		}
		terminated := running.done()
		if !statement.outcome.committed() {
			if terminated {
				result, retErr = nil, statement.outcome.retainTerminalFailures(running.tx.terminationError())
			} else if retErr == nil && statementErr != nil {
				result, retErr = nil, statementErr
			}
		}
		e.queryStatistics.record(collectionGeneration, originalCypher, slowStart, executionDuration, retErr == nil)
		e.observeSlowQueryIfThresholded(executionDuration)
		redactAdminCommandError(originalCypher, &retErr, statementCredentials(ctx))
		recordSpanError(execSpan, retErr)
		execSpan.End()
		if queryLimitCancel != nil {
			queryLimitCancel()
		}
	}()
	defer func() {
		// Author: Codex, NOR-180. The producer already recorded every failed
		// terminal append, before a callback or aggregate could discard it.
		// Restore those outcomes before rejection logs and completion statistics.
		if statement.outcome.hasTerminalFailures() {
			retErr = statement.outcome.retainTerminalFailures(retErr)
			result = nil
		}
		executionDuration = elapsed(slowStart)
		dur := executionDuration
		redactAdminCommandError(originalCypher, &retErr, statementCredentials(ctx))
		e.emitRejectionReport(ctx, originalCypher, retErr)
		// Plan is unavailable for non-EXPLAIN/PROFILE queries; pass nil and
		// rely on PlanHash's zero-placeholder behavior. Phase 6 (TRC-04) will
		// thread the planned tree here once cypher EXPLAIN refactoring is in.
		e.emitSlowQueryLog(ctx, originalCypher, nil, dur)

	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Normalize query: trim BOM (some clients send it) then whitespace
	if cypher != source.Text {
		normalized := sourceQueryRewrite(source)
		defer func() { result, retErr = (resultRestoration{source: normalized}).restore(ctx, result, retErr, nil) }()
	}
	cypher = source.Text
	// The statement as the client sent it may not call NornicDB's internal
	// functions; the rewrites below produce them (#1105).
	// Transparent routing continues already-admitted text, including generated
	// functions. A public reentrant call still admits its own client text.
	if clientText {
		if err := e.admitUserCalls(ctx, cypher); err != nil {
			return nil, err
		}
	}
	// Comments and keyword spacing are canonical from here on; what the
	// client sees (column names, messages, plans) is the text it sent (#740).
	// NORNICDB_CYPHER_QUERY_NORMALIZATION=false skips the pass: the
	// statement runs as sent.
	canonical, rewrite := cypher, (*queryRewrite)(nil)
	// Fabric admission is lexical; its planner reads the statement only once engaged.
	fabricQuery := e.shouldUseFabricPlanner(ctx, cypher)
	if config.IsCypherQueryNormalizationEnabled() {
		var err error
		canonical, rewrite, err = normalizeQueryText(ctx, cypher)
		if err != nil {
			return nil, err
		}
	}
	if rewrite != nil {
		cypher = canonical
		ctx = withSourceRewrite(ctx, rewrite)
		defer func() { result, retErr = (resultRestoration{source: rewrite}).restore(ctx, result, retErr, nil) }()
	}
	// Digit-grouping underscores (1_000) go here, on every route; columns
	// and messages keep the client's text (#907).
	if grouped, numericRewrite := canonicalizeNumericLiterals(cypher); numericRewrite != nil {
		cypher = grouped
		ctx = withSourceRewrite(ctx, numericRewrite)
		defer func() { result, retErr = (resultRestoration{source: numericRewrite}).restore(ctx, result, retErr, nil) }()
	}
	// GQL function aliases (collect_list, ln, …) call the function they
	// name; columns and messages keep the client's text.
	if !rewriteFree(rewriteFreeFunctionAliases, false, cypher) {
		if aliased, aliasRewrite := canonicalizeFunctionAliases(cypher); aliasRewrite != nil {
			cypher = aliased
			ctx = withSourceRewrite(ctx, aliasRewrite)
			defer func() { result, retErr = (resultRestoration{source: aliasRewrite}).restore(ctx, result, retErr, nil) }()
		} else {
			markRewriteFree(rewriteFreeFunctionAliases, false, cypher)
		}
	}
	ctx, cypher = trimSourceText(ctx, cypher, trimSourceLeadingTrivia)
	ctx = withCypherVersion(ctx, cypher)
	if err := validateCypherPreamble(cypher); err != nil {
		return nil, err
	}
	if config.IsANTLRParser() {
		// PROFILE re-enters with the lowered body, including generated
		// FILTER clauses. That body inherits the admitted statement version.
		body, prefixed := stripCypherPreamble(cypher)
		version := cypherVersionFromContext(ctx)
		if prefixed {
			version = cypherGrammarVersion(cypher)
		}
		if version != "25" {
			if usesSharedGrammarClauses(ctx, body) {
				return nil, sharedClauseSyntaxError("LET, FILTER and FOR require CYPHER 25 with the ANTLR parser")
			}
			// Composition is additive syntax in the Nornic parser. Enforce
			// ANTLR's version rule here, before reusing shared plan metadata.
			_, statement := parseExecutionMode(body)
			if isShowTransactions(ctx, statement) {
				if _, err := restrictedShowTail(ctx, statement); err != nil {
					return nil, err
				}
			}
		}
	}
	// Neo4j 5 statement framing: leading CYPHER [version] [option=value …]
	// groups run the statement they precede, and a trailing FINISH (on every
	// UNION branch) runs it and returns no rows.
	var preambleRewrite *queryRewrite
	cypher, _, preambleRewrite = readCypherPreamble(cypher)
	if preambleRewrite != nil {
		ctx = withSourceRewrite(ctx, preambleRewrite)
		defer func() {
			result, retErr = (resultRestoration{source: preambleRewrite}).restore(ctx, result, retErr, nil)
		}()
	}
	ctx, cypher = trimSourceText(ctx, cypher, trimSourceTerminator)
	// Cypher 25 expression forms (RETURN ALL, s"…{x}…", map comprehensions)
	// become the expressions they stand for, once, here (#907).
	cypher25 := cypherVersionFromContext(ctx) == "25"
	// In Cypher 25 a '$' after a name starts a parameter (L$props is
	// L $props); Cypher 5 reads a$b as one name.
	if cypher25 {
		if separated, separateRewrite := separateCypher25Parameters(cypher); separateRewrite != nil {
			cypher = separated
			ctx = withSourceRewrite(ctx, separateRewrite)
			defer func() {
				result, retErr = (resultRestoration{source: separateRewrite}).restore(ctx, result, retErr, nil)
			}()
		}
	}
	if fabricQuery || !rewriteFree(rewriteFreeCypher25Expressions, cypher25, cypher) {
		expanded, expressionRewrites, err := desugarExpressionPasses(ctx, cypher, cypher25, !fabricQuery)
		if err != nil {
			return nil, err
		}
		if len(expressionRewrites) > 0 {
			cypher = expanded
			for _, expressionRewrite := range expressionRewrites {
				ctx = withSourceRewrite(ctx, expressionRewrite)
			}
			// One defer, not one per pass: a defer in a loop would make every
			// statement pay for heap-allocated defers. Restored last pass first.
			defer func() {
				for index := len(expressionRewrites) - 1; index >= 0; index-- {
					result, retErr = (resultRestoration{source: expressionRewrites[index]}).restore(ctx, withoutGeneratedColumns(result), retErr, nil)
				}
			}()
		} else if !fabricQuery {
			markRewriteFree(rewriteFreeCypher25Expressions, cypher25, cypher)
		}
	}
	// Cypher 25 composition (NEXT, WHEN, braced query parts) becomes the
	// CALL subqueries and UNIONs it stands for, once, here; columns and
	// errors are mapped back (#907).
	if !rewriteFree(rewriteFreeQueryStructure, false, cypher) {
		if composed, structureRewrite, err := desugarQueryStructure(ctx, cypher, e); err != nil {
			return nil, err
		} else if structureRewrite != nil {
			cypher = composed
			ctx = withSourceRewrite(ctx, structureRewrite)
			defer func() {
				result, retErr = (resultRestoration{source: structureRewrite}).restore(ctx, withoutGeneratedColumns(result), retErr, nil)
			}()
		} else if !mayUseQueryStructure(ctx, cypher) {
			// Only the quick check's verdict is the text's alone.
			if ctx.Err() == nil {
				markRewriteFree(rewriteFreeQueryStructure, false, cypher)
			}
		}
	}
	if err := e.validateStatementFraming(ctx, cypher); err != nil {
		return nil, err
	}
	finishTerminated := false
	if stripped, ok := stripUnionBranchFinishes(ctx, cypher); ok {
		cypher = strings.TrimSpace(stripped)
		finishTerminated = true
		ctx = withFinishedStatement(ctx, cypher)
	}
	if cypher == "" {
		if finishTerminated {
			return &ExecuteResult{}, nil
		}
		return nil, localizedError(localization.CypherCoreEmptyQuery(), nil)
	}
	// Knowledge-policy DDL that cannot be parsed (a missing profile or policy
	// name, a missing OPTIONS block) is a syntax error on every route, the
	// auto-commit and HTTP routes included (#514).
	if isKnowledgePolicyDDLStatement(ctx, cypher) {
		if _, _, err := ParseKnowledgePolicyDDL(ctx, cypher, AcceptedSource); err != nil {
			return nil, &classifiedCypherError{
				cause:  err,
				code:   "Neo.ClientError.Statement.SyntaxError",
				detail: "UnexpectedSyntax",
			}
		}
	}
	if finishTerminated {
		defer func() {
			completeFinishedResult(result)
		}()
	}

	// Typed Go maps and slices become Cypher maps and lists here, once, for
	// every route (#712).
	params = normalizeQueryParameters(params)

	// Handle Neo4j shell/browser commands like :USE and :param before validation.
	useBefore := GetUseDatabaseFromContext(ctx)
	processedQuery, processedCtx, shellResult, err := e.preprocessShellCommands(ctx, cypher, params)
	if err != nil {
		return nil, err
	}
	ctx = processedCtx
	cypher = processedQuery
	if cypher == "" {
		return shellResult, nil
	}
	// Parse a selected graph before transaction type admission, preserving
	// the public SyntaxError ordering for invalid USE statements.
	if startsWithUseClause(cypher) {
		if _, _, _, err := parseUseClause(ctx, cypher, false, cyphertext.AcceptedSource); err != nil {
			return nil, err
		}
	}
	control, err := e.admitTransactionStatement(ctx, cypher)
	if err != nil {
		return nil, err
	}
	// SHOW TRANSACTIONS lists the statement while it runs; TERMINATE
	// TRANSACTIONS cancels it (#718). A statement whose transaction
	// TERMINATE TRANSACTIONS terminated while it ran fails with Neo4j's
	// Neo.ClientError.Transaction.Terminated, whichever layer noticed the
	// cancellation (a storage call, the checked write path, the row loop) and
	// whether it read or wrote; only an auto-commit statement that had
	// already committed keeps its result (#751).
	registerStatement := func() error {
		statementCtx, statement, err := e.withRunningStatement(ctx, originalCypher)
		if err != nil {
			return err
		}
		running, ctx = statement, statementCtx
		return nil
	}
	// The explicit transaction's one statement gate (NOR-284): every
	// statement of an open client transaction is admitted above (a failed
	// transaction refuses it, #683, and a statement of the other transaction
	// type gets ForbiddenDueToTransactionType there, even after the
	// transaction ended) and registered here, before routing
	// splits it to the administration route, :USE, Fabric or this executor.
	// A terminated transaction refuses it with the termination's status and
	// stays the client's failed handle (only its COMMIT, ROLLBACK or
	// transport retires it); an admitted statement is registered, so
	// TERMINATE TRANSACTIONS cancels it on whichever route it runs. An
	// auto-commit statement is registered after the result cache below,
	// since a statement served from the cache runs nothing that could be
	// listed or terminated.
	if !control && e.txContext != nil && e.txContext.active {
		if runErr := registerStatement(); runErr != nil {
			return nil, runErr
		}
	}
	if !control {
		routed, err := e.routeAdministrationStatement(ctx, cypher)
		if err != nil {
			return nil, err
		}
		if routed != e {
			return routed.executeRouted(ctx, cypher, params, delivery)
		}
	}

	// A cached per-database executor is shared by every auto-commit client of
	// its database. A bare transaction command must not open a transaction on
	// it: any later statement (or one-statement script) would then run inside
	// another caller's transaction, and COMMIT/ROLLBACK would end writes the
	// caller never issued. Neo4j clients cannot send Cypher transaction
	// statements either; embedded callers that want explicit transactions
	// create their own session executor.
	if e.sharedExecutor && (e.txContext == nil || !e.txContext.active) {
		if word := bareTransactionCommand(cypher); word != "" {
			message := localization.CypherTransactionsCommandNotStatement(word)
			return nil, localizedError(message, newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", message.Fallback))
		}
	}
	// A query after :USE <db> runs on that database, like one after a USE
	// clause (#738).
	if useDB := GetUseDatabaseFromContext(ctx); useDB != "" && useDB != useBefore {
		return e.executeOnDatabase(ctx, useDB, cypher, params, false, delivery)
	}

	// The quoted-variable and label-expression rewrites map the finished
	// result's rows back, so a statement with either doesn't stream.
	rowsRewritten := false
	// Backtick-quoted variables become plain identifiers here, once, for
	// every route; the result's columns and errors are mapped back (#734).
	fabricQuery = fabricQuery || e.shouldUseFabricPlanner(ctx, cypher)
	if canonical, names := canonicalizeLocalQuotedVariables(ctx, cypher, fabricQuery); names != nil {
		cypher = canonical
		params = names.parameterValues(params)
		ctx = withQuotedVariableNames(ctx, names)
		rowsRewritten = true
		defer func() {
			result, retErr = (resultRestoration{names: names}).restore(ctx, result, retErr, func(text string) []returnItem { return e.parseReturnItems(ctx, text) })
		}()
	}

	// ORDER BY, SKIP / OFFSET and LIMIT as clauses of their own become the
	// WITH * they stand for, once, here; errors are mapped back (#907).
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if desugared, orderRewrite := desugarStandaloneOrderClauses(ctx, cypher); orderRewrite != nil {
		cypher = desugared
		ctx = withSourceRewrite(ctx, orderRewrite)
		defer func() { result, retErr = (resultRestoration{source: orderRewrite}).restore(ctx, result, retErr, nil) }()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Route multi-graph CALL { USE ... } queries through the Fabric planner/executor
	// so subquery decomposition and cross-graph routing use a single deterministic path.
	if fabricQuery || e.shouldUseFabricPlanner(ctx, cypher) {
		mergedParams := e.mergeShellParams(ctx, mergeInheritedQueryParams(ctx, params))
		ctx = withQueryParams(ctx, mergedParams)
		analysisText, interpolation, err := desugarInterpolation(ctx, cypher)
		if err != nil {
			return nil, err
		}
		analysisCtx := withSourceRewrite(ctx, interpolation)
		mode, modeQuery := parseExecutionMode(cypher)
		if finishTerminated {
			ctx = withFinishedStatement(ctx, modeQuery)
		}
		if mode != ModeNormal {
			_, analysisBody := parseExecutionMode(analysisText)
			analysisCtx = withModeBodySource(analysisCtx, analysisText, analysisBody)
			if err := e.validateSyntax(analysisCtx, analysisBody, cypherVersionFromContext(ctx) == "25", syntaxStatement); err != nil {
				return nil, err
			}
			if err := e.validateFabricSemanticScopes(analysisCtx, analysisBody, params, interpolation); err != nil {
				return nil, err
			}
			if err := e.statementParametersError(analysisCtx, analysisText, params); err != nil {
				return nil, err
			}
			if mode == ModeExplain {
				result, err := e.executeExplain(analysisCtx, analysisBody)
				return (resultRestoration{source: interpolation}).restore(analysisCtx, result, err, nil)
			}
			return e.executeProfile(ctx, modeQuery)
		}
		info, err := e.analyzer.Analyze(analysisCtx, analysisText)
		if err != nil {
			return nil, err
		}
		if err := e.resolveStatementNodeImages(analysisCtx, info, analysisText); err != nil {
			return nil, err
		}
		// Plan 04-03 Site 3 (fabric branch): isFabric=true → op_type="fabric"
		// per RISK-1 corrected classifier. Observation pre-execute so the
		// counter reflects intent regardless of execution outcome (errors
		// still bucket by intended op_type, matching how queries_total works
		// in the reference catalogs).
		e.observeQuery(classifyOpType(info, true /* isFabric */, false), true, slowStart)
		execSpan.SetAttributes(attribute.String("cypher.op_type", "fabric"))
		// As on one database, and as Neo4j compiles a statement, its
		// variable scopes are checked before it plans, enlists a participant
		// or runs any part: a CALL scope clause naming a variable the query
		// doesn't define is rejected here. A missing parameter is reported
		// after both, so these syntax errors come first.
		if err := e.validateFabricSemanticScopes(analysisCtx, analysisText, params, interpolation); err != nil {
			return nil, err
		}
		preparedFabric, err := e.prepareFabricExecution(ctx, cypher)
		if err != nil {
			return nil, err
		}
		if err := e.statementParametersError(analysisCtx, analysisText, params); err != nil {
			return nil, err
		}
		ctx = context.WithValue(ctx, fabricPreparedExecKey{}, preparedFabric)
		allowResultCache := !preparedFabric.hasRemote && auth.FineGrainedRequestFromContext(ctx) == nil
		fabricResultCacheKey := ""

		// Mirror normal query-cache policy for Fabric reads (autocommit only).
		// A cached result is served only to a caller the statement is
		// authorized for (fabricResultCacheKey).
		if allowResultCache && e.canUseResultCache(ctx, info, cypher) {
			if key, cacheable := e.fabricResultCacheKey(ctx, preparedFabric, cypher, mergedParams); cacheable {
				fabricResultCacheKey = key
				if cached, _, _, found := e.cache.getWithTraceForEmbedding(fabricResultCacheKey, embeddingGeneration, delivery, statement.embedders); found {
					return cached, nil
				}
			}
		}

		// The gateway alone selects the existing coordinator or rejects a native owner.

		result, execErr := e.executeViaFabricWithTx(ctx, cypher, mergedParams, nil, true, preparedFabric)
		if execErr != nil {
			return nil, execErr
		}

		if fabricResultCacheKey != "" {
			e.cache.putWithLabelsAndTraceForEmbedding(fabricResultCacheKey, result, e.queryCacheTTL, extractLabelsFromQuery(cypher), HotPathTrace{}, embeddingGeneration, statement.embedders.used()...)
		}

		e.invalidateResultCacheForQuery(info)

		return result, nil
	}

	// EXPLAIN / PROFILE USE <graph> …: the graph is resolved as for the
	// statement itself (Neo4j's DatabaseNotFound for a missing one, #744),
	// and the plan is the target database's.
	if mode, inner := parseExecutionMode(cypher); mode != ModeNormal {
		if use, remaining, hasUse, err := parseUseClause(ctx, inner, false, cyphertext.AcceptedSource); hasUse || err != nil {
			if err != nil {
				return nil, err
			}
			if err := e.dynamicUseError(use); err != nil {
				return nil, err
			}
			keyword := "EXPLAIN "
			if mode == ModeProfile {
				keyword = "PROFILE "
			}
			// The plan, not a row set, is this statement's result: it is
			// post-processed (attachPlanMetadata) rather than read in place, so
			// it keeps the owned delivery whatever the claim was.
			return e.executeOnDatabase(ctx, use.Name, keyword+remaining, params, false, ownedDelivery)
		}
	}
	// Handle leading Cypher USE clause (openCypher multi-graph syntax).
	if use, remaining, hasUse, err := parseUseClause(ctx, cypher, false, cyphertext.AcceptedSource); hasUse || err != nil {
		if err != nil {
			return nil, err
		}
		if err := e.dynamicUseError(use); err != nil {
			return nil, err
		}
		return e.executeOnDatabase(ctx, use.Name, remaining, params, false, delivery)
	}
	// The map and projection boundary is read before anything rewrites a pattern
	// property map into WHERE predicates: {key: value,} is a syntax error on
	// every route, including one whose MATCH never produces a row.
	if err := validateStaticMapKeys(ctx, cypher); err != nil {
		return nil, err
	}
	// Label expressions in patterns become the label forms and WHERE
	// predicates the local evaluator reads. Route source Cypher first: remote
	// evaluators do not implement our internal functions. The result's columns and
	// errors are mapped back (#860).
	desugared, labelRewrite, err := desugarLabelExpressions(ctx, cypher, params, cypherVersionFromContext(ctx) == "25")
	if err != nil {
		return nil, err
	}
	if labelRewrite != nil {
		rowsRewritten = true
		cypher = desugared
		ctx = withSourceRewrite(ctx, labelRewrite)
		defer func() {
			result, retErr = (resultRestoration{source: labelRewrite}).restore(ctx, withoutGeneratedColumns(result), retErr, nil)
		}()
	}
	if err := e.authorizeSelectedDatabase(ctx, "", cypher); err != nil {
		return nil, err
	}
	e.statementAdmitted(ctx)
	if err := e.systemDatabaseWriteError(ctx, cypher); err != nil {
		return nil, err
	}

	// Reject data queries on composite root — callers must USE a constituent.
	// System/admin commands (SHOW DATABASES, CREATE/DROP DATABASE, ALTER, SHOW COMPOSITE,
	// SHOW CONSTITUENTS, SHOW ALIASES, SHOW LIMITS, BEGIN, COMMIT, ROLLBACK) are allowed,
	// and so is a statement that reads or writes no graph (RETURN 1,
	// UNWIND graph.names() AS g RETURN g), which runs on the composite
	// itself, as in Neo4j.
	if isCompositeRoot(e.storage) && !isCompositeAllowedCommand(cypher) && statementAccessesGraphText(ctx, cypher) {
		return nil, localizedError(localization.CypherCoreCompositeTargetRequired(), nil)
	}

	// Merge session-scoped shell parameters with per-call parameters.
	// Explicit params win over shell params to preserve HTTP/Bolt semantics.
	params = mergeInheritedQueryParams(ctx, params)
	params = e.mergeShellParams(ctx, params)

	// Check for transaction control statements and transaction scripts FIRST.
	// These are Nornic extensions and must bypass strict ANTLR validation.
	// A one-statement script opens and closes its own transaction; it runs on
	// a private executor so a client statement can never leave the shared
	// per-database executor inside a transaction — concurrent auto-commit
	// statements would otherwise observe and collide with the script's
	// transaction state (acknowledged-write loss, mid-run panics). An
	// embedded caller that already owns an active transaction keeps running
	// the script on itself, where handleBegin fails as before.
	if transactionScriptShape(cypher) {
		// Script execution precedes ordinary query routing, so install the
		// same bound parameter values before its inner statements execute.
		ctx = withQueryParams(ctx, normalizeQueryParameters(params))
		if e.txContext != nil && e.txContext.active {
			if result, err := e.executeTransactionScript(ctx, cypher); result != nil || err != nil {
				return result, err
			}
		} else {
			scriptExec := e.cloneWithStorage(e.storage, selectedDatabaseStorage)
			scriptExec.txContext = nil
			if result, err := scriptExec.executeTransactionScript(ctx, cypher); result != nil || err != nil {
				return result, err
			}
		}
	} else if result, err := e.executeTransactionScript(ctx, cypher); result != nil || err != nil {
		return result, err
	}
	if result, err := e.parseTransactionStatement(ctx, cypher); result != nil || err != nil {
		if err == nil && e.txContext != nil && e.txContext.active {
			e.txContext.coordinatorOwned = e.txContext.coordinatorOwned || storage.CoordinatorOwnsTransaction(ctx)
			if tx, ok := e.txContext.tx.(*fabric.FabricTransaction); ok {
				tx.BindContext(ctx)
			}
			// BEGIN: the client's transaction metadata (WithTransactionMetadata).
			if tx, ok := e.txContext.tx.(*storage.BadgerTransaction); ok {
				if metadataErr := applyTransactionMetadata(ctx, tx); metadataErr != nil {
					_, cleanup := e.handleRollback(ctx, metadataErr)
					return nil, nornicerrors.CombineTerminalOutcomes(metadataErr, cleanup)
				}
			}
		}
		if err == nil && e.txContext != nil && e.txContext.active && e.txContext.running == nil {
			runningTransactions.beginExplicit(ctx, e.databaseName(), e.txContext)
		}
		return result, err
	}
	// A statement of an explicit transaction was admitted and registered at
	// the transaction's statement gate, before routing (NOR-284).

	// Validate basic syntax
	if err := e.validateSyntax(ctx, cypher, cypherVersionFromContext(ctx) == "25", syntaxStatement); err != nil {
		// Plan 04-03 Site 2 (parse-error chokepoint): emit op_type="parse_error"
		// per D-04b sixth enum value. No duration observation — parse cost is
		// sub-microsecond and not meaningful to bucket. The queries_total
		// counter still increments so the SRE can alert on parse-error rate.
		e.observeQuery("parse_error", false /* observeDuration */, slowStart)
		execSpan.SetAttributes(attribute.String("cypher.op_type", "parse_error"))
		return nil, err
	}
	// A statement whose last clause is a reading clause (UNWIND, MATCH,
	// OPTIONAL MATCH, WITH) has nothing after it — Neo4j rejects it. This is
	// a whole-statement rule that runs after syntax validation, so malformed
	// text keeps the parser's own syntax error; fabric fragments legitimately
	// end in UNWIND when the surrounding statement continues in another
	// fragment, and a FINISH terminator is itself the clause that follows, so
	// both are exempt.
	if !finishTerminated && (auth.FineGrainedRequestFromContext(ctx) == nil || !isMetadataCommand(ctx, cypher, metadataCatalogExecution)) {
		last := lastTopLevelClauseWord(ctx, cypher)
		// `WITH EMBEDDING` is a NornicDB execution option, not a WITH
		// projection: a statement that ends with it is complete. Only exempt
		// it when the text before the trailer is itself a complete statement.
		if last == "WITH" {
			if scope, ok := stripWithEmbeddingSuffix(ctx, cypher); ok {
				switch lastTopLevelClauseWord(ctx, scope) {
				case "", "UNWIND", "MATCH", "OPTIONAL", "WITH", "CALL", "LET", "FILTER", "FOR":
				default:
					last = ""
				}
			}
		}
		switch last {
		case "UNWIND", "MATCH", "OPTIONAL", "WITH", "LET", "FILTER", "FOR":
			return nil, newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				fmt.Sprintf("Invalid input: %s must be followed by a clause", last))
		}
		// A bare CALL has no procedure or subquery after it; the statement is
		// incomplete, not a lookup of a procedure named 'CALL' (#514).
		if strings.EqualFold(cypher, "CALL") {
			return nil, newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				"Invalid input: CALL must be followed by a procedure name or subquery")
		}
	}
	// WITH EMBEDDING is an execution option, not a WITH projection: the
	// scopes are those of the statement without it. EXPLAIN and PROFILE
	// check the statement they plan, as Neo4j compiles it.
	_, scopeText := parseExecutionMode(cypher)
	ctx = withModeBodySource(ctx, cypher, scopeText)
	scopeText, _ = stripWithEmbeddingSuffix(ctx, scopeText)
	if finishTerminated {
		scopeText += " FINISH"
	}
	admission, admissionErr := e.admitStatement(ctx, scopeText, fabricAdmission{})
	if admissionErr != nil {
		return nil, admissionErr
	}
	if admission.program != nil {
		ctx = withBoundStatementProgram(ctx, admission.program)
	}
	defer func() {
		if finishTerminated {
			completeFinishedResult(result)
		}
		if retErr == nil && result != nil {
			retErr = admission.verifyColumns(result.Columns)
		}
	}()
	if err := e.statementParametersError(ctx, cypher, params); err != nil {
		return nil, err
	}

	// IMPORTANT: Do NOT substitute parameters before routing!
	// We need to route the query based on the ORIGINAL query structure,
	// not the substituted one. Otherwise, keywords inside parameter values
	// (like 'MATCH (n) SET n.x = 1' stored as content) will be incorrectly
	// detected as Cypher clauses.
	//
	// Parameter substitution happens AFTER routing, inside each handler.
	// This matches Neo4j's architecture where params are kept separate.

	// Store params in context for handlers to use
	ctx = withQueryParams(ctx, params)
	if err := e.validateBoundParameterExpressions(ctx, cypher, params); err != nil {
		return nil, err
	}

	// Check query limits if storage engine supports it
	// Uses interface{} to avoid importing multidb package (prevents circular dependencies)
	if namespacedEngine, ok := e.storage.(interface {
		GetQueryLimitChecker() interface {
			CheckQueryRate() error
			CheckQueryLimits(context.Context) (context.Context, context.CancelFunc, error)
			GetQueryLimits() interface{}
		}
	}); ok {
		if qlc := namespacedEngine.GetQueryLimitChecker(); qlc != nil {
			// Check query rate limit
			if err := qlc.CheckQueryRate(); err != nil {
				return nil, err
			}

			// Check write rate limit for write queries
			// We need to check this early, but we don't know if it's a write query yet
			// So we'll check it in the write handlers too

			// Apply query timeout and concurrent query limits
			// Author: storage-format-owners lane (Codex), 1 November 2026.
			// A rejected admission has no replacement context. Cleanup still
			// belongs to the original request, including its deferred readers.
			limitedCtx, cancel, err := qlc.CheckQueryLimits(ctx)
			if err != nil {
				return nil, err
			}
			ctx, queryLimitCancel = limitedCtx, cancel
			deadlineCtx = ctx
		}
	}

	// TRC-15: plan span wraps the analysis/classification phase.
	_, planSpan := startPlanSpan(ctx)
	// Analyze query - uses cached analysis if available
	// This extracts query metadata (HasMatch, ReadOnly(), Labels, etc.) once
	// and caches it for repeated queries, avoiding redundant string parsing
	info, err := e.analyzer.Analyze(ctx, cypher)
	if err != nil {
		return nil, err
	}
	if err := e.resolveStatementNodeImages(ctx, info, cypher); err != nil {
		return nil, err
	}
	ctx, finishMode, modeErr := e.observeResolvedStatementMode(ctx, cypher)
	if modeErr != nil {
		return nil, modeErr
	}
	if state := e.resolvedStatementModeOf(ctx); state != nil {
		var release func()
		e, release = e.bindResolvedStatementMode(state)
		defer release()
	}
	if finishMode != nil {
		defer func() {
			if retErr == nil {
				result = finishMode(result)
			}
		}()
	}
	if err := e.admitResolvedStatementWrite(ctx, cypher); err != nil {
		return nil, err
	}

	// Plan 04-03 Sites 1 + 3 (RISK-1 corrected): classify ONCE post-Analyze.
	// isFabric=false here because the fabric branch returns at line ~963
	// before reaching this code path. isAdmin=true overrides the QueryInfo-
	// derived classification (e.g., SHOW DATABASES would otherwise classify
	// as "schema" via HasShow → IsSchemaQuery; D-04a says system/admin
	// commands bucket as "admin" instead). Single observation point covers
	// cache-hit early-return AND every downstream execution path so the
	// counter reflects intent regardless of how the query resolves.
	opType := classifyOpType(info, false /* isFabric */, isMetadataCommand(ctx, cypher, metadataCatalogExecution))
	e.observeQuery(opType, true /* observeDuration */, slowStart)
	if planSpan.IsRecording() {
		planSpan.SetAttributes(attribute.String("cypher.op_type", opType))
	}
	planSpan.End()
	// Update the execute span with the resolved op_type.
	if execSpan.IsRecording() {
		execSpan.SetAttributes(attribute.String("cypher.op_type", opType))
	}

	// For routing, we still need upperQuery for some handlers
	// TODO: Migrate handlers to use QueryInfo directly
	upperQuery := e.cachedUpperQuery(ctx, cypher)

	// Capture the storage and search-index revisions before execution so
	// mutations performed outside this executor cannot leave a stale cached
	// result behind. The search index is updated after the graph (a node's
	// vector is indexed after its embedding is saved), so a search procedure
	// that ran in between would otherwise keep its result until the TTL
	// (#945). The key carries a language version other than the default 5:
	// the same text can mean different things in Cypher 5 and Cypher 25
	// (#907); a Cypher 5 key pays for no version text.
	resultCacheKey := ""
	if e.canUseResultCache(ctx, info, cypher) {
		// A cache hit is still a statement by this principal. Check the
		// current database and privileges before looking up a retained result;
		// the execution path creates its scoped graph on a miss.
		if auth.FineGrainedRequestFromContext(ctx) != nil {
			if _, err := e.bindFineGrainedGraph(ctx, cypher); err != nil {
				return nil, err
			}
		}
		resultCacheKey = resultCacheEntryKey(ctx, cypher, params)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if version := cypherVersionFromContext(ctx); version != "5" {
			resultCacheKey += ":cypher:" + version
		}
		if request := auth.FineGrainedRequestFromContext(ctx); request != nil {
			accessHash, err := request.AccessHash()
			if err != nil {
				return nil, err
			}
			resultCacheKey += ":fgac:" + request.Fingerprint + ":rules:" + hex.EncodeToString(accessHash[:]) + ":db:" + request.DatabaseID(e.executionDatabaseName(ctx))
		}
		// A composite reports a participant it cannot open instead of a partial
		// revision. An unverifiable revision cannot key a cached result, so the
		// statement executes without reusing or publishing one.
		if version, supported, revisionErr := storage.ReadGraphMutationVersion(e.storage); revisionErr != nil {
			resultCacheKey = ""
		} else if supported {
			resultCacheKey += ":graph:" + strconv.FormatUint(version, 10)
		}
		if resultCacheKey != "" {
			if svc := e.search(); svc != nil {
				resultCacheKey += searchCacheKey(svc)
			}
			if cached, trace, entities, found := e.cache.getWithTraceForEmbedding(resultCacheKey, embeddingGeneration, delivery, statement.embedders); found {
				e.restoreHotPathTrace(trace)
				recordAccess = entities
				return cached, nil
			}
		}
	}
	if running.tx == nil && running.memory == nil {
		// Registering an auto-commit statement can't fail: only a
		// terminated explicit transaction refuses a statement, and a
		// statement of one is registered above.
		_ = registerStatement()
	}

	// Prefix consumption and dispatch share one reader, including comments
	// and EOF. A classifier flag must never re-enter the unchanged statement.
	if info.HasExplain || info.HasProfile {
		mode, innerQuery := parseExecutionMode(cypher)
		if finishTerminated {
			ctx = withFinishedStatement(ctx, innerQuery)
		}
		if mode == ModeExplain {
			if scoped, err := e.bindFineGrainedGraph(ctx, innerQuery); err != nil {
				return nil, err
			} else if scoped != nil {
				e = scoped
			}
			return e.executeExplain(ctx, innerQuery)
		}
		if mode == ModeProfile {
			return e.executeProfile(ctx, innerQuery)
		}
	}

	// The result-limit truncation and the restores of rewritten rows below
	// need the whole result, so a statement with either keeps it. A streamed
	// result is not cached.
	streamable := stream != nil && info.ReadOnly() && !rowsRewritten && !finishTerminated && e.maxResults() == 0

	// If in explicit transaction, execute within it
	if e.txContext != nil && e.txContext.active {
		ctx = withExpressionFailureSlot(ctx)
		ctx = withStatementClausePlans(ctx, cypher)
		if streamable {
			e.armClientStream(stream, delivery, cypher, rewrite)
			stream.transaction = e.txContext.running
		}

		held := e.explicitOperations()
		result, err := e.executeInTransaction(ctx, cypher, upperQuery)
		if failure := getExpressionFailure(ctx); failure != nil {
			return result, failure
		}
		// Users, roles and rights account for themselves (pkg/auth).
		if err == nil && e.changeKind() == audit.DataChange && e.explicitOperations() > held {
			publishStatementChange(ctx, e.changeKind())
		}
		if err == nil && delivery == ownedDelivery {
			e.ownMaterializedRows(ctx, result)
		}
		return result, err
	}

	// Catalog commands (CREATE/DROP DATABASE, SHOW DATABASES, etc.) must not use
	// implicit transactions: they operate on dbManager/metadata, not graph
	// storage. Routing them through executeWithoutTransaction directly ensures
	// correct handling and avoids the write path. Ordinary schema DDL is not a
	// catalog command: it is a write whose one implicit transaction stages the
	// declaration together with its fill and publishes both at commit
	// (schema_transaction.go), so no reader sees a declared but unfilled index.
	if isMetadataCommand(ctx, cypher, metadataCatalogExecution) {
		result, err := e.executeWithoutTransaction(ctx, cypher, upperQuery)
		if err != nil {
			return nil, err
		}
		// This owner executes metadata effects directly, with no implicit
		// transaction to publish their completed outcome. The owners of the
		// metadata have reported what they accepted.
		if statement := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext); statement.outcome.changed() != audit.NoChange && !e.inTransaction(ctx) {
			publishStatementCommit(ctx)
		}
		return result, nil
	}

	if streamable {
		e.armClientStream(stream, delivery, cypher, rewrite)
	}

	// Auto-commit single query through the implicit-transaction write path.
	ctx = withExpressionFailureSlot(ctx)
	ctx = withStatementClausePlans(ctx, cypher)
	result, err = e.executeImplicitAsync(ctx, cypher, upperQuery)
	if result != nil && err == nil {
		if orders := snapshotMapKeyOrders(ctx); len(orders) > 0 {
			result.MapKeyOrders = orders
		}
	}
	// An expression error recorded while the statement ran is its error,
	// whichever route ran it: no route's result stands in for it.
	if err == nil {
		if failure := getExpressionFailure(ctx); failure != nil {
			return nil, failure
		}
	}

	// Apply result limit if set
	if err == nil && result != nil {
		if maxResults := e.maxResults(); maxResults > 0 && int64(len(result.Rows)) > maxResults {
			result.Rows = result.Rows[:maxResults]
		}
	}

	// Nobody keeps an answer that the memory limit refuses, nor a large one: a
	// stream is not cached either.
	if err == nil && resultCacheKey != "" && result != nil && stream != nil && stream.held.limit != nil && !stream.streamed() {
		if err := stream.Settle(result.Rows); err != nil {
			return nil, err
		}
		if stream.held.values.Bytes() > resultFirstBytes {
			resultCacheKey = ""
		}
	}

	// A later embedded cache reader must also receive independent rows,
	// even if a read-only transport populated this entry. Do this before
	// cache admission: the cache itself preserves aliases within its input.
	if err == nil && !stream.streamed() && (delivery == ownedDelivery || resultCacheKey != "") {
		e.ownMaterializedRows(ctx, result)
	}

	// Retain the revision captured before execution. A read overlapping a
	// mutation must not publish its stale result under the newer revision.
	if err == nil && resultCacheKey != "" && !stream.streamed() {
		if finishMode != nil {
			result = finishMode(result)
		}
		e.cache.putWithLabelsAndTraceForEmbedding(resultCacheKey, result, e.queryCacheTTL, extractLabelsFromQuery(cypher), e.LastHotPathTrace(), embeddingGeneration, statement.embedders.used()...)
	}

	e.invalidateCachesForQuery(ctx, info, cypher)

	return result, err
}

// armClientStream lets the client's read, the text Execute routes, hand its rows
// to stream as it produces them (#939). rewrite maps the columns back to the client's text. A
// transport that borrows its result reads the rows of a statement that ended
// before it streamed as they are; rows it reads beside the running statement
// are always its own.
func (e *StorageExecutor) armClientStream(stream *ResultStream, delivery resultDelivery, statement string, rewrite *queryRewrite) {
	stream.borrows = delivery == transportDelivery
	stream.statement, stream.owner, stream.rewrite = statement, e, rewrite
	stream.armed = true
}

// maxResults is the database's result-row limit (0 for none): the result of
// a statement is cut to it.
func (e *StorageExecutor) maxResults() int64 {
	namespacedEngine, ok := e.storage.(interface {
		GetQueryLimitChecker() interface {
			CheckQueryRate() error
			CheckQueryLimits(context.Context) (context.Context, context.CancelFunc, error)
			GetQueryLimits() interface{}
		}
	})
	if !ok {
		return 0
	}
	qlc := namespacedEngine.GetQueryLimitChecker()
	if qlc == nil {
		return 0
	}
	queryLimits := qlc.GetQueryLimits()
	if queryLimits == nil {
		return 0
	}
	limits, ok := queryLimits.(interface{ GetMaxResults() int64 })
	if !ok {
		return 0
	}
	return limits.GetMaxResults()
}

// searchCacheKey is the part of a result-cache key that depends on the search
// service: its revision, and its instance, which tells a replacement service
// (a reset or restore of the database's search) from the one it replaced,
// whose revisions it would otherwise repeat.
func searchCacheKey(svc *search.Service) string {
	return ":search:" + strconv.FormatUint(svc.Instance(), 10) + ":" + strconv.FormatUint(svc.IndexRevision(), 10)
}
