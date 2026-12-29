package cypher

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/catalogadapter"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher/resultmetadata"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/fabric"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
)

type fabricPreparedExecKey struct{}

// participantSchemaForStatement is the participant schema boundary shared by
// statement metadata consumers and Fabric planning. The Fabric integration
// supplies the resolver; without it, participant-owned implicit signatures are
// deliberately unresolved before execution.
func (e *StorageExecutor) participantSchemaForStatement(ctx context.Context, query string) resultmetadata.ParticipantSchema {
	return nil
}

func (e *StorageExecutor) shouldUseFabricPlanner(ctx context.Context, cypher string) bool {
	if e.dbManager == nil {
		return false
	}
	// Engage Fabric only when a parsed USE target references a composite scope:
	//   - USE <composite>
	//   - USE <composite>.<constituent>
	// Word presence alone is insufficient (e.g., "USE" inside string payloads).
	// This lexical admission keeps ordinary statements on their single parse;
	// Fabric reads the statement's structure only once it is engaged.
	// A USE that begins the statement is a top-level USE clause, and its
	// grammar admits the top-level followers (SHOW, administration commands) a
	// subquery's does not. Only a USE with preceding statement text starts a
	// CALL { } subquery, so it keeps the subquery grammar the executor reads
	// there. Leading whitespace and comments are trivia, not statement text, and
	// normalization may be disabled, so the first significant offset comes from
	// the shared lexical owner rather than a whitespace trim.
	first := firstExecutableCypherOffset(cypher)
	opts := defaultKeywordScanOpts()
	searchFrom := 0
	for {
		useIdx := useKeywordIndexFrom(ctx, cypher, searchFrom, opts)
		if useIdx < 0 {
			break
		}
		use, _, hasUse, err := fabric.ParseUseClause(ctx, cypher[useIdx:], useIdx != first, cyphertext.AcceptedSource)
		if hasUse && err == nil && (e.useTargetRequiresFabric(use.Name) || (use.IsDynamic() && e.sessionIsComposite())) {
			return true
		}
		searchFrom = useIdx + len("USE")
	}
	return false
}

func (e *StorageExecutor) useTargetRequiresFabric(target string) bool {
	if target == "" || e.dbManager == nil {
		return false
	}
	if e.dbManager.IsCompositeDatabase(target) {
		return true
	}
	if dot := strings.IndexByte(target, '.'); dot > 0 {
		base := target[:dot]
		if base != "" && e.dbManager.IsCompositeDatabase(base) {
			return true
		}
	}
	return false
}

func (e *StorageExecutor) executeViaFabricWithTx(ctx context.Context, cypher string, params map[string]interface{}, tx *fabric.FabricTransaction, autoCommit bool, preparation ...*fabricPreparedExec) (result *ExecuteResult, resultErr error) {
	ownershipRejected := false
	if member := e.membership(ctx); member.statement != nil {
		tx, autoCommit = member.statement.tx, false
	} else if member.transaction != nil {
		if owned, composite := member.transaction.tx.(*fabric.FabricTransaction); composite {
			tx, autoCommit = owned, false
		} else {
			ownershipRejected = true
		}
	} else if member.owned() {
		ownershipRejected = true
	}
	if ownershipRejected {
		// Authorize the resolved selection at the existing dispatch gate before
		// reporting an unsupported transition. This temporary coordinator must
		// never enlist a participant or end the caller's native transaction.
		tx, autoCommit = nil, true
	}
	if tx == nil {
		tx = fabric.NewFabricTransaction(fmt.Sprintf("fab-%d", time.Now().UnixNano()))
	}
	var prepared *fabricPreparedExec
	if len(preparation) > 0 {
		prepared = preparation[0]
	} else {
		var err error
		prepared, err = e.preparedFabricFromContext(ctx)
		if err != nil {
			return nil, err
		}
		if prepared == nil {
			prepared, err = e.prepareFabricExecution(ctx, cypher)
			if err != nil {
				return nil, err
			}
		}
	}
	if prepared == nil {
		return nil, localizedError(localization.CypherCommandRoutingFabricNotPrepared(), nil)
	}
	contract, err := readFabricStatementContract(ctx, cypher)
	if err != nil {
		return nil, err
	}
	fragment, err := e.fabricProcedureWritePlan(ctx, prepared.fragment)
	if err != nil {
		return nil, err
	}
	if hasCallInTransactions(ctx, cypher) {
		return nil, transactionalCallContextError("transactional CALL on composite targets is not supported")
	}
	catalog := prepared.catalog

	authToken := GetAuthTokenFromContext(ctx)
	dispatch := &cypherFabricExecutor{
		base:        e,
		authToken:   authToken,
		autoCommit:  autoCommit,
		transaction: tx,
		catalog:     catalog, wholeStatementMutable: contract.writes || contract.calls || contract.dynamic,
	}
	localExec := fabric.NewLocalFragmentExecutor(dispatch, func(dbName string) (storage.Engine, error) {
		if e.dbManager != nil {
			engineIface, err := e.dbManager.GetStorageForUse(dbName, authToken)
			if err == nil {
				if engine, ok := engineIface.(storage.Engine); ok {
					return engine, nil
				}
				return nil, localizedError(localization.CypherCommandRoutingFabricStorageTypeInvalid(dbName), nil)
			}
		}
		scoped, _, err := e.scopedExecutorForUse(dbName, authToken)
		if err != nil {
			return nil, err
		}
		return scoped.storage, nil
	})
	var remoteExec *fabric.RemoteFragmentExecutor
	if member := e.membership(ctx); member.statement != nil {
		dispatch = member.statement.executor
		// Native dynamic roots acquire a catalog only when an actual composite
		// selection already prepared it. Reuse that owner for local/remote keys.
		if dispatch.nativeOrigin != nil {
			dispatch.mu.Lock()
			dispatch.catalog = catalog
			dispatch.mu.Unlock()
		}
		localExec = fabric.NewLocalFragmentExecutor(dispatch, func(db string) (storage.Engine, error) {
			selected, _, err := e.scopedExecutorForUse(db, authToken)
			if err != nil {
				return nil, err
			}
			return selected.storage, nil
		})
		remoteExec = dispatch.remote
	}
	if remoteExec == nil && !autoCommit && e.txContext != nil {
		remoteExec = e.txContext.fabricRemoteExe
	}
	if remoteExec == nil {
		remoteExec = fabric.NewRemoteFragmentExecutor()
		if autoCommit {
			defer func() { _ = remoteExec.Close() }()
		}
		if !autoCommit && e.txContext != nil {
			e.txContext.fabricRemoteExe = remoteExec
		}
	}
	dispatch.remote = remoteExec

	statsAcc := &queryStatsAccumulator{}
	ctx = context.WithValue(ctx, queryStatsAccumulatorKey{}, statsAcc)
	fabricTrace := &fabric.HotPathTrace{}
	ctx = fabric.WithHotPathTrace(ctx, fabricTrace)
	fabricExecutor := fabric.NewFabricExecutor(catalog, localExec, remoteExec)
	fabricExecutor.SetUnionContract(fabricUnionContract)
	fabricExecutor.SetRemoteValueCodec(fabricRemoteValueCodec)
	fabricExecutor.SetConcurrentExecution(autoCommit && !contract.dynamic && !contract.writes && !contract.calls)
	fabricExecutor.SetGraphArgumentEvaluator(e.evaluateGraphArguments)
	fabricExecutor.SetGraphVisibility(catalogDatabaseVisible)
	fabricExecutor.SetRemoteStatementPolicy(remoteStatementPolicy)
	fabricExecutor.SetGraphAuthorizer(func(ctx context.Context, database, query string) error {
		lowered, rewrite, err := desugarInterpolation(ctx, query)
		if err != nil {
			return err
		}
		return e.authorizeSelectedDatabase(withSourceRewrite(ctx, rewrite), database, lowered)
	})
	fabricExecutor.SetGraphResolved(func(ctx context.Context, database string) error {
		if ownershipRejected {
			return ownedTransactionControlError()
		}
		return e.recordStatementReference(cypher, database)
	})
	var stream *fabric.ResultStream
	ctx, err = dispatch.runStatementOwner(ctx, autoCommit, func(runCtx context.Context) error {
		var err error
		stream, err = fabricExecutor.Execute(runCtx, tx, fragment, params, authToken)
		if err != nil {
			return fabricGraphReferenceError(err)
		}
		e.setFabricBatchedApplyRowsUsed(fabricTrace.ApplyBatchedLookupRows.Load())
		return nil
	})
	if err != nil {
		return nil, err
	}
	if stream == nil {
		return &ExecuteResult{Columns: []string{}, Rows: [][]interface{}{}}, nil
	}
	// Schema commands have a void result established by their command executor.
	// USE selects the participant; it does not turn DDL into a graph projection.
	_, command, _, useErr := parseUseClause(ctx, cypher, false, cyphertext.AcceptedSource)
	if useErr != nil {
		return nil, useErr
	}
	if len(stream.Columns) == 0 && !isSchemaCommandStatement(command) {
		columns, err := e.ResultColumns(ctx, cypher, e.resultIncomingScope(), cypherVersionFromContext(ctx) == "25", AcceptedSource)
		if err != nil {
			return nil, err
		}
		stream.Columns = columns
	}
	if err := e.normalizeFabricRowWrapper(ctx, cypher, stream); err != nil {
		return nil, err
	}
	s := statsAcc.snapshot()
	return resolvedStatementModeResult(&ExecuteResult{
		Columns: stream.Columns,
		Rows:    stream.Rows,
		Stats:   &s,
	}, tx.WriteShard() != ""), nil
}

type fabricPreparedExec struct {
	catalog   *fabric.Catalog
	sessionDB string
	fragment  fabric.Fragment
	hasRemote bool
}

// fabricResultCacheKey binds each local target's identity, catalog generation
// and state (databaseState) in sorted order. Equal numeric revisions on different
// targets, or on a recreated selection, must never reuse the same result.
func (e *StorageExecutor) fabricResultCacheKey(ctx context.Context, prepared *fabricPreparedExec, cypher string, params map[string]interface{}) (string, bool) {
	selections, local := e.fabricLocalSelections(ctx, prepared)
	if !local || !e.StatementCacheSelectionValid() {
		return "", false
	}
	if len(selections) == 0 && e.authorizeSelectedDatabase(ctx, "", cypher) != nil {
		return "", false
	}
	resolver, ok := e.dbManager.(statementCacheScopeResolver)
	if !ok {
		return "", false
	}
	key := cacheKeyBuilder{}
	var scratch [binary.MaxVarintLen64 + 1]byte
	writeCacheKeyString(&key, &scratch, resultCacheEntryKey(ctx, cypher, params))
	key.buf = binary.AppendUvarint(key.buf, e.statementCacheScope.Generation())
	scopes := make([]*multidb.StatementCacheScope, 0, len(selections))
	for _, selection := range selections {
		scope, err := resolver.StatementCacheScope(selection.name)
		if err != nil || !scope.Valid() {
			return "", false
		}
		engine, err := e.dbManager.GetStorageForUse(selection.database, GetAuthTokenFromContext(ctx))
		if err != nil {
			return "", false
		}
		// A composite that cannot open a participant reports that failure
		// instead of a revision: no cache key can be proven for this target.
		state, known := e.selectedStateOf(engine)
		if !known {
			return "", false
		}
		writeCacheKeyString(&key, &scratch, selection.name)
		writeCacheKeyString(&key, &scratch, selection.database)
		key.buf = binary.AppendUvarint(key.buf, scope.Generation())
		writeCacheKeyString(&key, &scratch, state.key())
		scopes = append(scopes, scope)
	}
	if !e.StatementCacheSelectionValid() || !statementScopesValid(scopes) {
		return "", false
	}
	return string(key.buf), true
}

type fabricLocalSelection struct{ name, database string }

// Authorization and current catalog resolution precede every result lookup.
// Dynamic and remote targets keep executing through dispatch without caching.
func (e *StorageExecutor) fabricLocalSelections(ctx context.Context, prepared *fabricPreparedExec) (selections []fabricLocalSelection, local bool) {
	if prepared == nil || prepared.catalog == nil || prepared.fragment == nil {
		return nil, false
	}
	seen := make(map[fabricLocalSelection]struct{})
	var collect func(fabric.Fragment) bool
	collect = func(fragment fabric.Fragment) bool {
		switch current := fragment.(type) {
		case *fabric.FragmentExec:
			if current.Graph != nil && current.Graph.IsDynamic() || e.authorizeSelectedDatabase(ctx, current.GraphName, current.Query) != nil {
				return false
			}
			location, err := prepared.catalog.Resolve(current.GraphName)
			if err != nil {
				return false
			}
			target, ok := location.(*fabric.LocationLocal)
			if !ok {
				return false
			}
			name := current.GraphName
			if name == "" {
				name = target.DBName
			}
			selection := fabricLocalSelection{name: name, database: target.DBName}
			if _, listed := seen[selection]; !listed {
				seen[selection] = struct{}{}
				selections = append(selections, selection)
			}
			return collect(current.Input)
		case *fabric.FragmentApply:
			return collect(current.Input) && collect(current.Inner)
		case *fabric.FragmentUnion:
			return collect(current.LHS) && collect(current.RHS)
		case *fabric.FragmentLeaf:
			return collect(current.Input)
		case *fabric.FragmentInit:
			return true
		default:
			return false
		}
	}
	if !collect(prepared.fragment) {
		return nil, false
	}
	sort.Slice(selections, func(i, j int) bool {
		if selections[i].name != selections[j].name {
			return selections[i].name < selections[j].name
		}
		return selections[i].database < selections[j].database
	})
	return selections, true
}
func (e *StorageExecutor) prepareFabricExecution(ctx context.Context, cypher string) (*fabricPreparedExec, error) {
	catalog, err := e.buildFabricCatalog()
	if err != nil {
		return nil, err
	}
	sessionDB := e.databaseName()
	if dbFromCtx := GetUseDatabaseFromContext(ctx); dbFromCtx != "" {
		sessionDB = dbFromCtx
	}
	fragment, err := e.planFabricQuery(ctx, catalog, cypher, sessionDB)
	if err != nil {
		return nil, fabricGraphReferenceError(err)
	}
	return &fabricPreparedExec{
		catalog:   catalog,
		sessionDB: sessionDB,
		fragment:  fragment,
		hasRemote: fabricFragmentHasRemoteTarget(catalog, fragment),
	}, nil
}

func (e *StorageExecutor) preparedFabricFromContext(ctx context.Context) (*fabricPreparedExec, error) {
	v := ctx.Value(fabricPreparedExecKey{})
	if v == nil {
		return nil, nil
	}
	prepared, ok := v.(*fabricPreparedExec)
	if !ok {
		return nil, localizedError(localization.CypherCommandRoutingFabricPreparedContextInvalid(), nil)
	}
	return prepared, nil
}

func fabricFragmentHasRemoteTarget(catalog *fabric.Catalog, f fabric.Fragment) bool {
	if catalog == nil || f == nil {
		return false
	}
	switch frag := f.(type) {
	case *fabric.FragmentExec:
		loc, err := catalog.Resolve(frag.GraphName)
		if err != nil {
			return false
		}
		_, isRemote := loc.(*fabric.LocationRemote)
		return isRemote
	case *fabric.FragmentApply:
		return fabricFragmentHasRemoteTarget(catalog, frag.Input) || fabricFragmentHasRemoteTarget(catalog, frag.Inner)
	case *fabric.FragmentUnion:
		return fabricFragmentHasRemoteTarget(catalog, frag.LHS) || fabricFragmentHasRemoteTarget(catalog, frag.RHS)
	case *fabric.FragmentLeaf:
		return fabricFragmentHasRemoteTarget(catalog, frag.Input)
	case *fabric.FragmentInit:
		return false
	default:
		return false
	}
}

// fabricUnionContract gives the UNION branches Fabric combines the semantics
// executeUnion gives a UNION on one graph.
var fabricUnionContract = fabric.UnionContract{
	ColumnOrder:  unionColumnOrder,
	ColumnsError: unionColumnsError,
	NewDistinct: func() func(row []interface{}) bool {
		seen := make(map[string]bool)
		return func(row []interface{}) bool {
			key := cypherValueKey(row, cypherEquivalenceContract)
			if seen[key] {
				return true
			}
			seen[key] = true
			return false
		}
	},
}

// participantOwnsProcedureSignature resolves the selected graph's signature
// ownership before local arity or result-schema checks. Remote and dynamically
// selected participants validate their own procedure registrations.
func (e *StorageExecutor) participantOwnsProcedureSignature(ctx context.Context, source string, useStart, useEnd int) bool {
	if e.dbManager == nil || useStart < 0 || useEnd <= useStart || useEnd > len(source) {
		return false
	}
	// The binding owner has already validated this statement's grammar, so the
	// selection needs only its graph reference; the statement text after the
	// clause is the clause the USE grammar requires after a reference.
	selection, _, hasUse, err := parseUseClause(ctx, source[useStart:], false, cyphertext.AcceptedSource)
	if err != nil || !hasUse {
		return false
	}
	if selection.IsDynamic() {
		// The selection is chosen at run time, so no local registry owns it.
		return true
	}
	graph := resolveGraphSelection(e.dbManager, selection.Name)
	return graph.constituent && graph.remote
}

// validateFabricSemanticScopes checks the variable scopes of a Fabric
// statement as one graph does: translate quoted variables, then desugar
// label expressions before checking scopes. Only this validation copy is
// rewritten; the planner and remote participants keep the names as written.
// Diagnostics are mapped back to those names.
//
// Binding and type validation keep USE clauses because they carry the identity of
// the graph each CALL runs on: that graph owns the procedure the CALL names.
// Binding a USE-free copy would erase the selection and report the local
// registry's ProcedureNotFound for a procedure a participant owns. Both phases
// consume the same original clause boundaries and retained binding identities.
func (e *StorageExecutor) validateFabricSemanticScopes(ctx context.Context, cypher string, params map[string]interface{}, interpolation *queryRewrite) error {
	canonical, names := canonicalizeQuotedVariablesWithBindings(ctx, cypher, nil)
	if names != nil {
		ctx = withQuotedVariableNames(ctx, names)
		params = names.parameterValues(params)
	}
	desugared, _, err := desugarLabelExpressions(ctx, canonical, params, cypherVersionFromContext(ctx) == "25")
	if err == nil {
		// Clause-composition rejection belongs to statement admission, before
		// participant dispatch can wrap the diagnostic or execute a preceding
		// update. Reuse the native query-body validator.
		err = validateQueryBodyComposition(ctx, desugared)
	}
	if err == nil {
		// The local registry has already declined the procedure a participant may
		// own, so the answer belongs to the graph its CALL's USE clause selects. A
		// participant whose registry this coordinator cannot read before execution
		// owns its procedures' signatures and their columns and resolves them when
		// it compiles the fragment; every other selection keeps the local
		// registry's terminal answer, as one database reports it.
		_, err = e.admitStatement(ctx, desugared, fabricAdmission{
			schema: func(obligation resultmetadata.SchemaObligation) (resultmetadata.Columns, error) {
				if e.participantOwnsProcedureSignature(ctx, desugared, obligation.UseStart, obligation.UseEnd) {
					return resultmetadata.Columns{}, errParticipantSignatureDeferred
				}
				return resultmetadata.Columns{}, unknownProcedureError(obligation.Procedure)
			},
		})
		// A participant that owns a procedure's implicit signature completes it
		// when it compiles the fragment it runs; every scope, import and type
		// diagnostic the local owner can establish was reported before this.
		if errors.Is(err, errParticipantSignatureDeferred) {
			err = nil
		}
	}
	parseItems := func(text string) []returnItem { return e.parseReturnItems(ctx, text) }
	_, err = (resultRestoration{names: names}).restore(ctx, nil, err, parseItems)
	_, err = (resultRestoration{source: interpolation}).restore(ctx, nil, err, nil)
	return err
}

func (e *StorageExecutor) planFabricQuery(ctx context.Context, catalog *fabric.Catalog, cypher, sessionDB string) (fabric.Fragment, error) {
	if e.fabricPlanCache != nil {
		if cached, found := e.fabricPlanCache.Get(cypher, sessionDB); found && cached != nil {
			return cached, nil
		}
	}

	planner := fabric.NewFabricPlanner(catalog, fabricStatementEffect)
	// A name spelled UNION, OPTIONAL or RETURN is read as ordinary statements read it.
	planner.SetClauseKeywordNameReader(clauseKeywordUsedAsName)
	planner.SetCallImportReader(callSubqueryImportedVariables)
	fragment, err := planner.Plan(ctx, cypher, sessionDB, cyphertext.AcceptedSource)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e.fabricPlanCache != nil {
		e.fabricPlanCache.Put(cypher, sessionDB, fragment)
	}
	return fragment, nil
}

// fabricStatementEffect adapts the canonical execution contract to the planner's
// required effect reader. It resolves effects without executing the statement.
func fabricStatementEffect(ctx context.Context, query string) (bool, error) {
	contract, err := readFabricStatementContract(ctx, query)
	if err != nil {
		return false, err
	}
	return contract.effect() != statementEffectRead, nil
}

func readFabricStatementContract(ctx context.Context, query string) (statementExecutionContract, error) {
	lowered, rewrite, err := desugarInterpolation(ctx, query)
	if err != nil {
		return statementExecutionContract{}, err
	}
	return readStatementExecutionContract(withSourceRewrite(ctx, rewrite), lowered)
}

// fabricProcedureWritePlan resolves the registered CALL contract at statement
// admission, just as the native transaction route does. Cached structural plans
// stay immutable and do not retain an obsolete procedure mode after registration.
// The existing Fabric participant owner then handles writes and their rollback.
func (e *StorageExecutor) fabricProcedureWritePlan(ctx context.Context, fragment fabric.Fragment) (fabric.Fragment, error) {
	switch current := fragment.(type) {
	case *fabric.FragmentExec:
		input, err := e.fabricProcedureWritePlan(ctx, current.Input)
		if err != nil {
			return nil, err
		}
		write, err := fabricStatementEffect(ctx, current.Query)
		if err != nil {
			return nil, err
		}

		if e.dbManager != nil && e.dbManager.IsCompositeDatabase(current.GraphName) {
			write = false
		}
		if input == current.Input && write == current.IsWrite {
			return current, nil
		}
		copy := *current
		copy.Input, copy.IsWrite = input, write
		return &copy, nil
	case *fabric.FragmentApply:
		input, err := e.fabricProcedureWritePlan(ctx, current.Input)
		if err != nil {
			return nil, err
		}
		inner, err := e.fabricProcedureWritePlan(ctx, current.Inner)
		if err != nil {
			return nil, err
		}
		if input == current.Input && inner == current.Inner {
			return current, nil
		}
		copy := *current
		copy.Input, copy.Inner = input, inner
		return &copy, nil
	case *fabric.FragmentUnion:
		left, err := e.fabricProcedureWritePlan(ctx, current.LHS)
		if err != nil {
			return nil, err
		}
		right, err := e.fabricProcedureWritePlan(ctx, current.RHS)
		if err != nil {
			return nil, err
		}
		if left == current.LHS && right == current.RHS {
			return current, nil
		}
		copy := *current
		copy.LHS, copy.RHS = left, right
		return &copy, nil
	case *fabric.FragmentLeaf:
		input, err := e.fabricProcedureWritePlan(ctx, current.Input)
		if err != nil {
			return nil, err
		}
		if input == current.Input {
			return current, nil
		}
		copy := *current
		copy.Input = input
		return &copy, nil
	default:
		return fragment, nil
	}
}

func (e *StorageExecutor) normalizeFabricRowWrapper(ctx context.Context, cypher string, stream *fabric.ResultStream) error {
	if stream == nil || !stream.RowWrapper || len(stream.Columns) != 1 || len(stream.Rows) == 0 {
		return nil
	}
	inferred, err := e.ResultColumns(ctx, cypher, e.resultIncomingScope(), cypherGrammarVersion(cypher) == "25", AcceptedSource)
	if err != nil {
		return err
	}
	if len(inferred) == 0 {
		return nil
	}
	projectedRows := make([][]interface{}, 0, len(stream.Rows))
	for _, row := range stream.Rows {
		if len(row) == 0 {
			continue
		}
		m, ok := normalizeFabricRowMap(row[0])
		if !ok {
			continue
		}
		out := make([]interface{}, len(inferred))
		sourceID, _ := m["sourceId"]
		for i, col := range inferred {
			if v, ok := m[col]; ok {
				out[i] = v
				continue
			}
			if sourceID != nil {
				if v, ok := lookupColumnBySourceIDInRows(m["rows"], sourceID, col); ok {
					out[i] = v
				}
			}
		}
		projectedRows = append(projectedRows, out)
	}
	if len(projectedRows) == 0 {
		return nil
	}
	stream.Columns = inferred
	stream.Rows = projectedRows
	return nil
}

func normalizeFabricRowMap(v interface{}) (map[string]interface{}, bool) {
	switch m := v.(type) {
	case map[string]interface{}:
		return m, true
	case map[interface{}]interface{}:
		out := make(map[string]interface{}, len(m))
		for k, val := range m {
			out[fmt.Sprint(k)] = val
		}
		return out, true
	default:
		return nil, false
	}
}

func lookupColumnBySourceIDInRows(rowsAny interface{}, sourceID interface{}, col string) (interface{}, bool) {
	switch rows := rowsAny.(type) {
	case []interface{}:
		for _, item := range rows {
			m, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			if sameSourceID(m["sourceId"], sourceID) {
				v, exists := m[col]
				return v, exists
			}
		}
	case []map[string]interface{}:
		for _, m := range rows {
			if sameSourceID(m["sourceId"], sourceID) {
				v, exists := m[col]
				return v, exists
			}
		}
	}
	return nil, false
}

func sameSourceID(a interface{}, b interface{}) bool {
	normalize := func(v interface{}) string {
		s := strings.TrimSpace(fmt.Sprint(v))
		return strings.Trim(s, `"`)
	}
	return normalize(a) == normalize(b)
}

func (e *StorageExecutor) buildFabricCatalog() (*fabric.Catalog, error) {
	catalog := fabric.NewCatalog()
	for _, db := range e.dbManager.ListDatabases() {
		dbName := db.Name()
		if dbName == "" {
			continue
		}
		catalog.Register(dbName, &fabric.LocationLocal{DBName: dbName})
		for alias := range e.dbManager.ListAliases(dbName) {
			if alias != "" {
				catalog.Register(alias, &fabric.LocationLocal{DBName: dbName})
			}
		}

		if db.Type() != "composite" {
			continue
		}
		constituents, err := e.dbManager.GetCompositeConstituents(dbName)
		if err != nil {
			return nil, localizedError(localization.CypherCommandRoutingFabricConstituentsFailed(dbName, err), err)
		}
		for _, raw := range constituents {
			ref, ok := catalogadapter.ConstituentRef(raw, catalogadapter.StoredConstituentRecord)
			if !ok || ref.Alias == "" {
				continue
			}
			qualified := dbName + "." + ref.Alias
			if strings.EqualFold(strings.TrimSpace(ref.Type), "remote") {
				view, err := e.constituentDisplayView(ref)
				if err != nil {
					return nil, err
				}
				catalog.Register(qualified, &fabric.LocationRemote{
					GraphName:          qualified,
					DBName:             ref.DatabaseName,
					URI:                view.URI,
					AuthMode:           strings.TrimSpace(view.AuthMode),
					CredentialRevision: ref.ConnectionV1,
					ResolveEngine: func(authToken string) (storage.Engine, error) {
						resolved, err := e.dbManager.GetStorageForUse(qualified, authToken)
						if err != nil {
							return nil, err
						}
						engine, ok := resolved.(storage.Engine)
						if !ok {
							return nil, localizedError(localization.CypherCommandRoutingFabricStorageTypeInvalid(qualified), nil)
						}
						return engine, nil
					},
				})
				continue
			}
			catalog.Register(qualified, &fabric.LocationLocal{DBName: ref.DatabaseName})
		}
	}
	return catalog, nil
}

type cypherFabricExecutor struct {
	base                  *StorageExecutor
	authToken             string
	autoCommit            bool
	transaction           *fabric.FabricTransaction
	catalog               *fabric.Catalog
	remote                *fabric.RemoteFragmentExecutor
	statement             *compositeStatement
	wholeStatementMutable bool
	// nativeOrigin is set only for a native autocommit root, never an explicit/composite route.
	nativeOrigin     context.Context
	nativeCompletion *ExecuteResult

	mu sync.Mutex
	// localTxExecBySub holds the sub-transaction executors of a statement
	// run outside an explicit transaction; an explicit transaction keeps
	// them in its TransactionContext (localShardTxExecutors).
	localTxExecBySub map[string]*StorageExecutor
}

// localShardTxExecutors is the map of sub-transaction executors by shard
// name: the explicit transaction's, so its statements share one
// sub-transaction per constituent, or else this statement's own.
func (c *cypherFabricExecutor) localShardTxExecutors() map[string]*StorageExecutor {
	if c.base != nil && c.base.txContext != nil && c.base.txContext.active {
		if c.base.txContext.fabricLocalTxExec == nil {
			c.base.txContext.fabricLocalTxExec = make(map[string]*StorageExecutor)
		}
		return c.base.txContext.fabricLocalTxExec
	}
	if c.localTxExecBySub == nil {
		c.localTxExecBySub = make(map[string]*StorageExecutor)
	}
	return c.localTxExecBySub
}

func (c *cypherFabricExecutor) ExecuteRecordQuery(ctx context.Context, dbName, query string, params, recordBindings map[string]interface{}) ([]string, [][]interface{}, bool, error) {
	clauses, supported := canExecuteAsPipeline(ctx, query)
	if !supported || containsRelationshipPattern(query) {
		return nil, nil, false, nil
	}
	for _, clause := range clauses {
		if clause.kind != pipelineClauseWith && clause.kind != pipelineClauseUnwind && clause.kind != pipelineClauseReturn {
			return nil, nil, false, nil
		}
	}
	keywords := queryKeywords(query)
	if statementAccessesGraphText(ctx, query) || keywords["STARTNODE"] || keywords["ENDNODE"] {
		return nil, nil, false, nil
	}
	engine := c.base.storage
	executor := c.base.cloneWithStorage(engine)
	if err := executor.bindFabricStatementCacheScope(ctx, dbName); err != nil {
		return nil, nil, true, err
	}
	ctx = withExecutionDatabase(WithAuthToken(ctx, c.authToken), dbName)
	columns, rows, err := c.executeFragmentQuery(ctx, executor, query, params, recordBindings)
	return columns, rows, true, err
}

func (c *cypherFabricExecutor) ExecuteQueryWithRecord(ctx context.Context, dbName string, engine storage.Engine, query string, params map[string]interface{}, recordBindings map[string]interface{}) ([]string, [][]interface{}, error) {
	ctx = WithAuthToken(ctx, c.authToken)
	name := dbName
	if selection := fabric.GraphSelectionFromContext(ctx); selection != "" {
		name = selection
	}
	c.base.noteDatabase(ctx, name, query, dbName, engine)
	var exec *StorageExecutor
	statement := c.statementFor(ctx, c.fabricTransaction())
	if statement.tx != nil {
		contract, err := readFabricStatementContract(ctx, query)
		if err != nil {
			return nil, nil, err
		}
		c.mu.Lock()
		existing := c.localShardTxExecutors()[fabric.ParticipantKeyFromLocation(&fabric.LocationLocal{DBName: dbName})]
		c.mu.Unlock()
		if compositeEngineOf(engine) != nil || !c.autoCommit || c.wholeStatementMutable || contract.writes || contract.calls || contract.dynamic || existing != nil {
			var err error
			exec, ctx, err = statement.on(ctx, dbName, c.base, engine)
			if err != nil {
				return nil, nil, err
			}
		}
	}

	// A fragment view owns its removable catalog selection while the retained
	// shard executor keeps the underlying database transaction's lifetime.
	if exec == nil {
		exec = c.base.cloneWithStorage(engine, selectedDatabaseStorage)
	}
	if err := exec.bindFabricStatementCacheScope(ctx, dbName); err != nil {
		return nil, nil, err
	}
	if len(recordBindings) > 0 {
		query = stripLeadingWithImportsForFabricRecord(ctx, query, recordBindings)
	}
	ctx = withExecutionDatabase(ctx, dbName)
	return c.executeFragmentQuery(ctx, exec, query, params, recordBindings)
}

func (c *cypherFabricExecutor) executeFragmentQuery(ctx context.Context, exec *StorageExecutor, query string, params, recordBindings map[string]interface{}) ([]string, [][]interface{}, error) {
	query, interpolation, err := desugarInterpolation(ctx, query)
	if err != nil {
		return nil, nil, err
	}
	ctx = withSourceRewrite(ctx, interpolation)
	previousIdentityScope := exec.graphIdentityScope
	exec.graphIdentityScope = &graphIdentityScope{database: exec.executionDatabaseName(ctx), manager: exec.dbManager, authToken: c.authToken}
	defer func() { exec.graphIdentityScope = previousIdentityScope }()
	// Fragments retain the enclosing admitted image requirement. Selecting a
	// graph changes storage identity, never a native consumer's input contract.
	query, names := canonicalizeQuotedVariablesWithBindings(ctx, query, recordBindings)
	if names != nil {
		params = names.parameterValues(params)
		recordBindings = names.bindingValues(recordBindings)
		ctx = withQuotedVariableNames(ctx, names)
	}
	previousBindings := exec.fabricRecordBindings
	exec.fabricRecordBindings = recordBindings
	defer func() { exec.fabricRecordBindings = previousBindings }()
	parseReturnItems := func(text string) []returnItem { return exec.parseReturnItems(ctx, text) }
	// Fragment imports are installed before the engine's shared compile-time
	// scope/type owner runs. As at the composite entry, this validation copy
	// must desugar label expressions first. executeInternal owns rewriting the
	// actual local execution and restoring its result to the fragment source.
	scopeQuery, _, scopeErr := desugarLabelExpressions(ctx, query, params, cypherVersionFromContext(ctx) == "25")
	if scopeErr == nil {
		scopeErr = exec.validateMatchSemanticScopes(ctx, scopeQuery, cypherVersionFromContext(ctx) == "25")
	}
	if scopeErr != nil {
		_, scopeErr = (resultRestoration{names: names}).restore(ctx, nil, scopeErr, parseReturnItems)
		_, scopeErr = (resultRestoration{source: interpolation}).restore(ctx, nil, scopeErr, nil)
		return nil, nil, scopeErr
	}
	var result *ExecuteResult
	if stripped, embedding := stripWithEmbeddingSuffix(ctx, query); embedding || statementHasEmbeddingCandidate(ctx, query) {
		// Inline embeddings use the normal mutation/transaction owner. Internal
		// fragment execution alone deliberately does not start an implicit tx.
		result, err = exec.executeWithImplicitTransactionCallback(ctx, query, upperASCII(query), func(txCtx context.Context, txExec *StorageExecutor) (*ExecuteResult, error) {
			return txExec.executeInternal(txCtx, stripped, params)
		})
	} else {
		result, err = exec.executeInternal(ctx, query, params)
	}
	result, err = (resultRestoration{names: names}).restore(ctx, result, err, parseReturnItems)
	if interpolation != nil {
		result, err = (resultRestoration{source: interpolation}).restore(ctx, withoutGeneratedColumns(result), err, nil)
	}
	if err != nil {
		return nil, nil, err
	}
	if result == nil {
		return []string{}, [][]interface{}{}, nil
	}
	if acc := queryStatsAccumulatorFromContext(ctx); acc != nil {
		acc.add(result.Stats)
	}
	return result.Columns, result.Rows, nil
}

// stripLeadingWithImportsForFabricRecord removes only an import-only WITH
// whose identifiers are already installed in the fragment's record scope.
// Read those identifiers before looking for a clause: a bound name such as NOT
// must not make the following MATCH look like the operand of a unary operator.
func stripLeadingWithImportsForFabricRecord(ctx context.Context, query string, recordBindings map[string]interface{}) string {
	if len(recordBindings) == 0 {
		return query
	}
	trimmed := strings.TrimSpace(query)
	if !startsWithKeywordFold(trimmed, "WITH") {
		return query
	}
	position := queryGapEnd(trimmed, len("WITH"))
	for {
		if ctx.Err() != nil {
			return query
		}
		identifier, ok := cyphertext.ScanIdentifier(trimmed, position)
		if !ok {
			return query
		}
		if _, bound := recordBindings[identifier.Value]; !bound {
			return query
		}
		position = queryGapEnd(trimmed, identifier.End)
		if position < len(trimmed) && trimmed[position] == ',' {
			position = queryGapEnd(trimmed, position+1)
			continue
		}
		rest := strings.TrimSpace(trimmed[position:])
		if startsWithKeywordFold(rest, "MATCH") || startsWithKeywordFold(rest, "OPTIONAL MATCH") || startsWithKeywordFold(rest, "RETURN") || startsWithKeywordFold(rest, "UNWIND") || startsWithUseClause(rest) {
			return rest
		}
		return query
	}
}

func (c *cypherFabricExecutor) ensureLocalShardTxExecutor(ctx context.Context, sub *fabric.SubTransaction, dbName string, engine storage.Engine) (result *StorageExecutor, resultErr error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	executors := c.localShardTxExecutors()
	if existing := executors[sub.ShardName]; existing != nil {
		return existing, nil
	}

	var txExec *StorageExecutor
	if c.nativeOrigin != nil && engine == c.base.storage {
		// This is another lifetime on the root's existing database, not a new
		// selected database. Reuse its canonical runtime bindings and caches.
		txExec = c.base.cloneWithStorage(engine)
		txExec.txContext = nil
		txExec.sharedExecutor = false
	} else {
		txExec = NewStorageExecutor(engine)
		txExec.ShareStatementCachesFrom(c.base)
		txExec.deferFlush = c.base.deferFlush
		txExec.ShareEmbedderFrom(c.base)
		c.base.shareSearchFor(txExec, storageDatabaseName(engine))
		txExec.inferenceManager = c.base.inferenceManager
		txExec.onNodeMutated = c.base.onNodeMutated
		txExec.defaultEmbeddingDimensions = c.base.defaultEmbeddingDimensions
		txExec.dbManager = c.base.dbManager
		if err := txExec.bindStatementCacheScope(dbName); err != nil {
			return nil, err
		}
		txExec.vectorRegistry = c.base.vectorRegistry
		txExec.vectorIndexSpaces = c.base.vectorIndexSpaces

	}

	beginCtx := ctx
	if c.nativeOrigin == nil {
		// The participant is part of the client transaction whose failure
		// rule reaches it (localShardTxExecutors): end requests on it go to
		// that transaction's running entry (NOR-284). A single auto-commit
		// statement's participants have none: they end with the statement.
		var owner *runningTransaction
		if c.base != nil && c.base.txContext != nil && c.base.txContext.active {
			owner = c.base.txContext.running
		}
		beginCtx = withLocalParticipant(WithTransactionControl(WithAuthToken(storage.WithCoordinatorOwnedTransaction(withoutCompositeStatement(ctx)), c.authToken)), owner)
	}
	var beginErr error
	if c.nativeOrigin != nil {
		engines := txExec.resolveImplicitTxEngines()
		if engines.txEngine == nil {
			beginErr = localizedError(localization.CypherTransactionsEngineUnsupported(), nil)
		} else {
			beginErr = txExec.beginNativeTransaction(ctx, engines.txEngine, transactionStart{implicit: true, namespace: engines.namespace}, nil)
		}
		if beginErr == nil {
			txExec.txContext.coordinatorOwned = true
		}
	} else {
		_, beginErr = txExec.Execute(beginCtx, "BEGIN", nil)
	}
	if err := beginErr; err != nil {
		return nil, localizedError(localization.CypherCommandRoutingFabricShardTransactionFailed(dbName, err), err)
	}

	registered := false
	defer func() {
		if !registered && txExec.txContext != nil && txExec.txContext.active {
			_, cleanupErr := txExec.handleRollback(beginCtx, nil)
			resultErr = nornicerrors.CombineTerminalOutcomes(resultErr, cleanupErr)
		}
	}()

	physical := txExec.txContext.tx.(*storage.BadgerTransaction)
	physical.SetWriteAdmission(func() error { return c.admitNativeWrite(ctx, sub.ShardName, dbName) })
	outcome := func() string {
		if physical.IsCommitted() {
			return "committed"
		}
		return "rolledback"
	}

	// Native autocommit already owns a detached begin context for cleanup and
	// passes its actual admitted context at commit. Explicit/composite scopes
	// retain their independently bound transaction lifetime.
	terminalCtx := beginCtx
	if c.nativeOrigin == nil {
		terminalCtx = context.WithoutCancel(beginCtx)
		if tx := c.fabricTransaction(); tx != nil {
			terminalCtx = WithTransactionControl(WithAuthToken(tx.BindContext(beginCtx), c.authToken))
		}
	}
	commitFn := func(commitCtx context.Context, _ *fabric.SubTransaction) error {
		if c.nativeOrigin == nil {
			// Explicit/composite participants retain their already-bound owner;
			// native autocommit consumes the admitted terminal input directly.
			commitCtx = terminalCtx
		}
		if c.nativeOrigin != nil && !txExec.txContext.storageWrapper.hasPendingCommitEffects() {
			owner := txExec.txContext
			bookkeeping := transactionWAL{owner.wal, owner.walSeqStart, owner.txID, owner.database}
			return txExec.endEmptyNativeTransaction(commitCtx, physical, bookkeeping)
		}
		completion, err := txExec.handleCommit(commitCtx)
		if c.nativeOrigin != nil {
			c.nativeCompletion = completion
		}
		return err
	}
	rollbackFn := func(_ context.Context, _ *fabric.SubTransaction) error {
		// Native terminal owners detach once even when a WAL finish fails.
		// Coordinator compensation must not issue a second user ROLLBACK.
		if c.nativeOrigin != nil && txExec.txContext == nil {
			return nil
		}
		// Local storage rollback has no context API. Always release its state;
		// the protocol terminal owner bounds its wait independently.
		_, err := txExec.handleRollback(terminalCtx, nil)
		return err
	}
	if tx := c.fabricTransaction(); tx != nil {
		if err := tx.BindParticipantCallbacks(sub.ShardName, fabric.ParticipantCallbacks{Commit: commitFn, Rollback: rollbackFn, Outcome: outcome}); err != nil {
			return nil, err
		}
	}

	executors[sub.ShardName] = txExec
	registered = true
	return txExec, nil
}

// evaluateGraphArguments evaluates a dynamic graph reference's arguments
// (USE graph.byName(g)) for Fabric, with statement parameters and the
// current row's variables kept in their respective namespaces.
func (e *StorageExecutor) evaluateGraphArguments(ctx context.Context, expressions []string, values map[string]interface{}) ([]string, error) {
	out := make([]string, len(expressions))
	bindings, _ := fabric.RecordBindingsFromContext(ctx)
	for i, expression := range expressions {
		query, names := canonicalizeQuotedVariablesWithBindings(ctx, "RETURN "+expression, bindings)
		row, params := bindings, values
		if names != nil {
			row, params = names.bindingValues(bindings), names.parameterValues(values)
		}
		projected := strings.TrimSpace(query)
		if len(projected) <= len("RETURN") || !strings.EqualFold(projected[:len("RETURN")], "RETURN") {
			return nil, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				localization.CypherCommandRoutingGraphFunctionArgumentInvalid(expression))
		}
		value, ok := e.evaluateRowExpressionWithContext(withQueryParams(ctx, params), strings.TrimSpace(projected[len("RETURN"):]), pipelineRow(row))
		if !ok {
			if err, undefined := undefinedVariableError(expression); undefined {
				return nil, err
			}
			return nil, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				localization.CypherCommandRoutingGraphFunctionArgumentInvalid(expression))
		}
		text, isString := value.(string)
		if !isString {
			// Neo4j: "Expected <argument> to be a STRING, but it was an INTEGER".
			return nil, localizedStatusError("Neo.ClientError.Statement.TypeError", "TypeError",
				localization.CypherCommandRoutingGraphFunctionArgumentType(expression, cypherTypeSystemNameWithArticle(value)))
		}
		out[i] = text
	}
	return out, nil
}

// fabricGraphReferenceError reports a dynamic graph reference Fabric could
// not resolve with its Neo4j status: a graph that doesn't exist is
// DatabaseNotFound "Graph not found: <name>".
func fabricGraphReferenceError(err error) error {
	if errors.Is(err, fabric.ErrMixedUnion) {
		return unionMixedError()
	}
	var notFound *fabric.GraphNotFoundError
	if errors.As(err, &notFound) {
		return localizedStatusError("Neo.ClientError.Database.DatabaseNotFound", "DatabaseNotFound", localization.CypherCommandRoutingGraphNotFound(notFound.Name))
	}
	var reference *fabric.GraphReferenceError
	if errors.As(err, &reference) {
		return localizedStatusError(reference.Code, "GraphReference", reference.Message)
	}
	var syntax *fabric.UseSyntaxError
	if errors.As(err, &syntax) {
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", syntax.Message)
	}
	return err
}

func (e *cypherFabricExecutor) CachedResultColumns(ctx context.Context, query string, incoming []string) resultmetadata.Names {
	return e.base.CachedResultColumns(ctx, query, incoming)
}

func (e *cypherFabricExecutor) ResultProjection(ctx context.Context, query string, incoming []string, stage SourceStage) resultmetadata.Projection {
	return e.base.ResultProjection(ctx, query, incoming, stage)
}

// fabricTransaction is the coordinator's participant/lifetime owner on both
// implicit and explicit dispatch; direct helper callers keep the session owner.
func (c *cypherFabricExecutor) fabricTransaction() *fabric.FabricTransaction {
	if c.transaction != nil {
		return c.transaction
	}
	if c.base != nil && c.base.txContext != nil {
		tx, _ := c.base.txContext.tx.(*fabric.FabricTransaction)
		return tx
	}
	return nil
}
