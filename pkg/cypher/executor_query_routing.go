package cypher

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"maps"
	"strings"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
)

type metadataCommandPurpose uint8

const (
	metadataCatalogExecution metadataCommandPurpose = iota
	metadataCreateAdmission
)

// isMetadataCommand keeps catalog execution and CREATE semantic admission on
// one classifier. Schema creation is exempt from pattern validation but retains
// its existing transactional execution route; catalog commands bypass it.
func isMetadataCommand(ctx context.Context, cypher string, purpose metadataCommandPurpose) bool {
	if startsWithKeywords(ctx, cypher, "CREATE", "COMPOSITE DATABASE") ||
		isCreateOrReplaceDatabaseQuery(ctx, cypher) ||
		startsWithKeywords(ctx, cypher, "CREATE", "DATABASE") ||
		startsWithKeywords(ctx, cypher, "CREATE", "ALIAS") ||
		startsWithKeywords(ctx, cypher, "DROP", "COMPOSITE DATABASE") ||
		startsWithKeywords(ctx, cypher, "DROP", "DATABASE") ||
		startsWithKeywords(ctx, cypher, "DROP", "ALIAS") ||
		startsWithKeywords(ctx, cypher, "SHOW", "DATABASES") ||
		startsWithKeywords(ctx, cypher, "ALTER", "COMPOSITE DATABASE") ||
		startsWithKeywords(ctx, cypher, "ALTER", "DATABASE") ||
		isPrivilegeAdministrationCommand(ctx, cypher) || isFineGrainedRoleListing(ctx, cypher) || isFineGrainedTagStatement(ctx, cypher) || isFineGrainedDirectoryStatement(ctx, cypher) || isFineGrainedDatabaseStatus(ctx, cypher) || isFineGrainedAuthRuleStatement(ctx, cypher) ||
		auth.FineGrainedRequestFromContext(ctx) != nil && isShowUsersWithAuth(ctx, cypher) {
		return true
	}
	if purpose != metadataCreateAdmission {
		return false
	}
	return isCreateProcedureCommand(cypher) ||
		startsWithKeywords(ctx, cypher, "CREATE", "DECAY PROFILE") ||
		startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION PROFILE") ||
		startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION POLICY") ||
		isCreateConstraintStatement(ctx, cypher) ||
		startsWithKeywords(ctx, cypher, "CREATE", "INDEX") ||
		startsWithKeywords(ctx, cypher, "CREATE", "RANGE INDEX") ||
		startsWithKeywords(ctx, cypher, "CREATE", "FULLTEXT INDEX") ||
		startsWithKeywords(ctx, cypher, "CREATE", "VECTOR INDEX") ||
		startsWithKeywords(ctx, cypher, "CREATE", "TEXT INDEX") ||
		startsWithKeywords(ctx, cypher, "CREATE", "POINT INDEX") ||
		startsWithKeywords(ctx, cypher, "CREATE", "LOOKUP INDEX")
}

func isShowConstraintContractsCommand(ctx context.Context, cypher string) bool {
	return startsWithKeywords(ctx, cypher, "SHOW", "CONSTRAINT CONTRACTS")
}

// topLevelUnion reports whether cypher composes complete single queries with
// UNION at its top level, and whether it is UNION ALL. Such a statement is a
// UNION before it is anything else: every route sends it to executeUnion
// before a handler for its first clause can take the leading branch for the
// whole statement, including the auto-commit async CREATE fast paths (#781).
// The substring guard keeps other queries off the structural scanner, which
// tells top-level separators from nested subqueries.
func topLevelUnion(ctx context.Context, cypher, upperQuery string) (unionAll, union bool) {
	if !strings.Contains(upperQuery, "UNION") {
		return false, false
	}
	split := unionSplitFor(ctx, cypher)
	if !split.union {
		return false, false
	}
	// Mixed UNION modes return no branch list because they are invalid, but
	// they still need to reach executeUnion so it can return the canonical
	// mixed-operator error.
	if split.mixed {
		return false, true
	}
	return split.all, len(split.branches) > 1
}

// executeWithoutTransaction executes query without transaction wrapping (original path).
func (e *StorageExecutor) executeWithoutTransaction(ctx context.Context, cypher string, upperQuery string) (result *ExecuteResult, err error) {
	if scoped, scopeErr := e.bindFineGrainedGraph(ctx, cypher); scopeErr != nil {
		return nil, scopeErr
	} else if scoped != nil {
		e = scoped
	}
	if request := auth.FineGrainedRequestFromContext(ctx); request != nil && request.Runtime != nil {
		if isFineGrainedDatabaseStatus(ctx, cypher) {
			return e.executeFineGrainedDatabaseStatus(ctx, request, cypher)
		}
		if isFineGrainedTagStatement(ctx, cypher) {
			return executeFineGrainedUserTags(ctx, request, cypher)
		}
		if isFineGrainedAuthRuleStatement(ctx, cypher) {
			return e.executeFineGrainedAuthRuleStatement(ctx, request, cypher)
		}
		if isFineGrainedDirectoryStatement(ctx, cypher) {
			return e.executeSecurityDirectoryStatement(ctx, request, cypher)
		}
		if command, handled, parseErr := parseFineGrainedExecutablePrivilege(ctx, cypher); handled {
			if parseErr != nil {
				return nil, parseErr
			}
			return e.executeFineGrainedPrivilege(ctx, request, command)
		}
		command, handled, parseErr := parseFineGrainedPrivilegeCommand(ctx, cypher)
		if handled || parseErr != nil {
			if parseErr != nil {
				return nil, parseErr
			}
			return e.executeFineGrainedPrivilege(ctx, request, command)
		}
	}
	reveal := hasRevealCall(cypher)
	if scope := e.executionReadScopeOf(); scope != nil {
		if reveal && !scope.reveal {
			return nil, newSemanticError("Neo.ClientError.Statement.AccessMode", "AccessMode", "Nested reveal requires reveal in the enclosing statement")
		}
		ctx = storage.InheritQueryRevealScopes(ctx, scope.scopes)
		reveal = reveal || scope.reveal
	}
	ctx, cleanupReveal, readScopeEngine := setRevealOnEngine(ctx, e.revealScopeStorage(), reveal)
	defer cleanupReveal()
	if readScopeEngine != nil {
		defer clearRevealScope(ctx, readScopeEngine)
	}
	if scoped := e.withStatementPropertyViews(ctx, cypher); scoped != nil {
		return scoped.executeWithoutTransaction(ctx, cypher, upperQuery)
	}
	if mayContainSubqueryExpression(cypher) && len(findSubqueryExpressions(cypher)) > 0 {
		scope := &expressionStatsContext{Context: ctx}
		ctx = scope
		defer func() {
			if err == nil && result != nil {
				stats := scope.snapshot()
				result.Stats = mergeQueryStats(result.Stats, &stats)
			}
		}()
	}
	defer func() { e.projectQueryResultProperties(ctx, result) }()
	defer func() {
		if recorded := getExpressionFailure(ctx); recorded != nil && err == nil {
			result, err = nil, recorded
		}
	}()
	// A top-level UNION composes complete single queries. Route it before any
	// handler can consume the leading MATCH, RETURN, or UNWIND branch.
	if unionAll, union := topLevelUnion(ctx, cypher, upperQuery); union {
		return e.executeUnion(ctx, cypher, unionAll, nil)
	}
	if result, handled, err := e.executeShowStatement(ctx, cypher); handled {
		return result, err
	}
	if strings.Contains(upperQuery, "CALL") {
		if firstTopLevelCallSubquery(ctx, cypher) >= 0 {
			return e.executeRequiredPipeline(ctx, cypher)
		}
	}

	if result, handled := e.tryFastPathSimpleMatchReturnLimit(ctx, cypher, upperQuery); handled {
		return result, nil
	}
	if result, handled := e.tryFastPathMatchVectorCosine(ctx, cypher, upperQuery); handled {
		return result, nil
	}
	if result, handled := e.tryFastPathMatchWithVectorCosineProjection(ctx, cypher, upperQuery); handled {
		return result, nil
	}
	if result, handled := e.tryFastPathMatchRelationshipVectorCosine(ctx, cypher, upperQuery); handled {
		return result, nil
	}
	if result, handled := e.tryFastPathMatchWithRelationshipVectorCosineProjection(ctx, cypher, upperQuery); handled {
		return result, nil
	}

	startsWithMatch := strings.HasPrefix(upperQuery, "MATCH")
	startsWithCreate := strings.HasPrefix(upperQuery, "CREATE")
	startsWithMerge := strings.HasPrefix(upperQuery, "MERGE")

	if startsWithMatch && topLevelKeywordIndex(ctx, cypher, "CALL") > 0 {
		return e.executeRequiredPipeline(ctx, cypher)
	}

	if startsWithMerge {
		return e.executeRequiredPipeline(ctx, cypher)
	}

	var mergeIdx, createIdx, withIdx, optionalMatchIdx int = -1, -1, -1, -1

	if startsWithMatch {
		mergeIdx = findKeywordIndex(ctx, cypher, "MERGE")
		createIdx = findKeywordIndex(ctx, cypher, "CREATE")
		optionalMatchIdx = findMultiWordKeywordIndex(ctx, cypher, "OPTIONAL", "MATCH")
	} else if startsWithCreate {
		if !isCreateProcedureCommand(cypher) &&
			!startsWithKeywords(ctx, cypher, "CREATE", "DECAY PROFILE") &&
			!startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION PROFILE") &&
			!startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION POLICY") {
			if _, ok := canExecuteAsPipeline(ctx, cypher); ok {
				return e.executeRequiredPipeline(ctx, cypher)
			}
		}
		withIdx = findKeywordIndex(ctx, cypher, "WITH")
	}

	if startsWithMatch && mergeIdx > 0 {
		return e.executeRequiredPipeline(ctx, cypher)
	}
	if startsWithMatch && createIdx > 0 {
		return e.executeRequiredPipeline(ctx, cypher)
	}
	if startsWithCreate && withIdx > 0 {
		return e.executeRequiredPipeline(ctx, cypher)
	}
	if startsWithKeywordFold(cypher, "UNWIND") || startsWithKeywordFold(cypher, "FOR") ||
		startsWithKeywordFold(cypher, "LET") || startsWithKeywordFold(cypher, "FILTER") {
		return e.executeRequiredPipeline(ctx, cypher)
	}

	hasDelete := findKeywordIndex(ctx, cypher, "DELETE") >= 0
	hasDetachDelete := containsKeywordOutsideStrings(ctx, cypher, "DETACH DELETE")
	if hasDelete || hasDetachDelete {
		return e.executeRequiredPipeline(ctx, cypher)
	}

	hasSet := containsKeywordOutsideStrings(ctx, cypher, "SET")
	hasOnCreateSet := containsKeywordOutsideStrings(ctx, cypher, "ON CREATE SET")
	hasOnMatchSet := containsKeywordOutsideStrings(ctx, cypher, "ON MATCH SET")
	if startsWithMatch && hasSet && containsKeywordOutsideStrings(ctx, cypher, "REMOVE") {
		return e.executeRequiredPipeline(ctx, cypher)
	}

	if startsWithCreate && hasSet && containsKeywordOutsideStrings(ctx, cypher, "REMOVE") {
		return e.executeRequiredPipeline(ctx, cypher)
	}
	if startsWithCreate && !isCreateProcedureCommand(cypher) && hasSet && !hasOnCreateSet && !hasOnMatchSet &&
		!startsWithKeywords(ctx, cypher, "CREATE", "DECAY PROFILE") &&
		!startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION PROFILE") &&
		!startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION POLICY") {
		return e.executeRequiredPipeline(ctx, cypher)
	}

	if startsWithKeywords(ctx, cypher, "ALTER", "DATABASE") {
		return e.executeAlterDatabase(ctx, cypher)
	}

	if hasSet && !isCreateProcedureCommand(cypher) && !hasOnCreateSet && !hasOnMatchSet &&
		!startsWithKeywords(ctx, cypher, "CREATE", "DECAY PROFILE") &&
		!startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION PROFILE") &&
		!startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION POLICY") &&
		!startsWithKeywords(ctx, cypher, "ALTER", "DECAY PROFILE") &&
		!startsWithKeywords(ctx, cypher, "ALTER", "PROMOTION PROFILE") &&
		!startsWithKeywords(ctx, cypher, "ALTER", "PROMOTION POLICY") {
		if startsWithMatch || findKeywordIndex(ctx, cypher, "SET") == 0 {
			return e.executeRequiredPipeline(ctx, cypher)
		}
	}

	if containsKeywordOutsideStrings(ctx, cypher, "REMOVE") {
		return e.executeRequiredPipeline(ctx, cypher)
	}

	if startsWithMatch && optionalMatchIdx > 0 {
		if outcome := e.executePipeline(ctx, cypher); outcome.terminal() {
			return outcome.result, outcome.err
		}
		// The pipeline is the one executor for MATCH … OPTIONAL MATCH: a
		// form it declines is rejected, not run by another handler (#898).
		return nil, unsupportedOptionalMatchShapeError(cypher)
	}

	switch {
	case isProcedurePrivilegeCommand(ctx, cypher):
		return e.executeProcedurePrivilegeCommand(ctx, cypher)
	case startsWithKeywordFold(strings.TrimSpace(cypher), "GRANT"), startsWithKeywordFold(strings.TrimSpace(cypher), "REVOKE"),
		startsWithKeywordFold(strings.TrimSpace(cypher), "DENY"):
		// Only procedure execution privileges are supported.
		return nil, unsupportedAdministrationCommandError(ctx, cypher)
	case isCreateProcedureCommand(cypher):
		return e.executeCreateProcedure(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "CREATE", "DECAY PROFILE"),
		startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION PROFILE"),
		startsWithKeywords(ctx, cypher, "CREATE", "PROMOTION POLICY"):
		return e.executeKnowledgePolicyDDL(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "OPTIONAL", "MATCH"),
		startsWithKeywords(ctx, cypher, "OPTIONAL", "CALL"):
		return e.executeRequiredPipeline(ctx, cypher)
	case startsWithMatch:
		return e.executeRequiredPipeline(ctx, cypher)
	case isCreateConstraintStatement(ctx, cypher),
		startsWithKeywords(ctx, cypher, "CREATE", "RANGE INDEX"),
		startsWithKeywords(ctx, cypher, "CREATE", "FULLTEXT INDEX"),
		startsWithKeywords(ctx, cypher, "CREATE", "VECTOR INDEX"),
		startsWithKeywords(ctx, cypher, "CREATE", "TEXT INDEX"),
		startsWithKeywords(ctx, cypher, "CREATE", "POINT INDEX"),
		startsWithKeywords(ctx, cypher, "CREATE", "LOOKUP INDEX"),
		findKeywordIndex(ctx, cypher, "CREATE INDEX") == 0:
		return e.executeSchemaCommand(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "CREATE", "COMPOSITE DATABASE"):
		return e.executeCompositeCommand(ctx, cypher, compositeCreateCommand)
	case isCreateOrReplaceDatabaseQuery(ctx, cypher):
		return e.executeDatabaseCreate(ctx, cypher, replaceExistingDatabase)
	case startsWithKeywords(ctx, cypher, "CREATE", "DATABASE"):
		return e.executeDatabaseCreate(ctx, cypher, createNewDatabase)
	case startsWithKeywords(ctx, cypher, "CREATE", "ALIAS"):
		return e.executeCreateAlias(ctx, cypher)
	case startsWithCreate:
		return e.executeRequiredPipeline(ctx, cypher)
	case startsWithKeywordFold(cypher, "CALL"):
		return e.executeCall(ctx, cypher)
	case startsWithKeywordFold(cypher, "RETURN"):
		return e.executeReturn(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "DROP", "COMPOSITE DATABASE"):
		return e.executeDatabaseDrop(ctx, cypher, dropCompositeDatabase)
	case startsWithKeywords(ctx, cypher, "DROP", "DATABASE"):
		return e.executeDatabaseDrop(ctx, cypher, dropStandardDatabase)
	case startsWithKeywords(ctx, cypher, "DROP", "ALIAS"):
		return e.executeDropAlias(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "DROP", "CONSTRAINT"):
		return e.executeSchemaCommand(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "DROP", "DECAY PROFILE"),
		startsWithKeywords(ctx, cypher, "DROP", "PROMOTION PROFILE"),
		startsWithKeywords(ctx, cypher, "DROP", "PROMOTION POLICY"):
		return e.executeKnowledgePolicyDDL(ctx, cypher)
	case isDropProcedureCommand(cypher):
		return e.executeDropProcedure(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "DROP", "INDEX"):
		return e.executeSchemaCommand(ctx, cypher)
	case isDropRoleCommand(ctx, cypher):
		return nil, localizedStatusError("Neo.ClientError.Statement.UnsupportedAdministrationCommand", "UnsupportedAdministrationCommand",
			localization.CypherAdminUnsupportedAdministrationCommand(strings.TrimSpace(cypher)))
	case findKeywordIndex(ctx, cypher, "DROP") == 0:
		return nil, newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "invalid DROP clause: "+truncateQuery(cypher, 80))
	case startsWithKeywordFold(cypher, "WITH"):
		return e.executeRequiredPipeline(ctx, cypher)
	case startsWithKeywordFold(cypher, "UNWIND"):
		return e.executeRequiredPipeline(ctx, cypher)
	case findKeywordIndex(ctx, cypher, "FOREACH") == 0:
		return e.executeRequiredPipeline(ctx, cypher)
	case findKeywordIndex(ctx, cypher, "LOAD CSV") == 0:
		return e.executeLoadCSV(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "ALTER", "COMPOSITE DATABASE"):
		return e.executeCompositeCommand(ctx, cypher, compositeAlterCommand)
	case startsWithKeywords(ctx, cypher, "ALTER", "DECAY PROFILE"),
		startsWithKeywords(ctx, cypher, "ALTER", "PROMOTION PROFILE"),
		startsWithKeywords(ctx, cypher, "ALTER", "PROMOTION POLICY"):
		return e.executeKnowledgePolicyDDL(ctx, cypher)
	default:
		// Terminal chokepoint of the converged router: a statement that passed
		// syntax validation but matches no handler is rejected here — never a
		// silent success, alternate text executor, or re-dispatch. Neo4j
		// reports unrecognized statements as syntax errors, so the localized
		// message keeps its text while Bolt carries the proper status code.
		firstWord, _, _ := cyphertext.CutWhitespace(upperQuery)
		err := localizedError(localization.CypherTransactionsQueryTypeUnsupported(firstWord), nil)
		return nil, &classifiedCypherError{
			cause:  err,
			code:   "Neo.ClientError.Statement.SyntaxError",
			detail: "UnexpectedSyntax",
		}
	}
}

func (e *StorageExecutor) executeRequiredPipeline(ctx context.Context, cypher string) (*ExecuteResult, error) {
	if outcome := e.executePipeline(ctx, cypher); outcome.terminal() {
		return outcome.result, outcome.err
	}
	return nil, newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "query could not be planned as a clause pipeline")
}

// executeReturn runs a statement that is only a RETURN (RETURN 1, RETURN
// DISTINCT $p AS x, RETURN count(*) AS c SKIP 1). The projection is the
// shared RETURN projection (pipelineApplyReturn) over one row holding the
// parameters and bound values, so DISTINCT, aggregation, ORDER BY, SKIP and
// LIMIT behave as after any other clause (#713).
func (e *StorageExecutor) executeReturn(ctx context.Context, cypher string) (*ExecuteResult, error) {
	// Parameters are row values ($name), not text: a substituted value would
	// read as a literal (RETURN $a / $b with a = 1.0, b = 0 would fold like
	// RETURN 1.0 / 0).
	// RETURN consumes its input row without modifying it. Reuse the query's
	// immutable parameter projection unless bound variable scopes need overlaying.
	parameters := parameterRowValues(ctx)
	bindings := valueBindingsFromContext(ctx)
	row := pipelineRow(parameters)
	if len(e.fabricRecordBindings) > 0 || len(bindings) > 0 {
		row = make(pipelineRow, len(e.fabricRecordBindings)+len(parameters)+len(bindings))
		for name, value := range e.fabricRecordBindings {
			row[name] = value
		}
		for name, value := range parameters {
			row[name] = value
		}
		// Innermost value bindings retain their precedence over parameters.
		for name, value := range bindings {
			row[name] = value
		}
	}

	// PROFILE attaches synchronous expression metadata to its input row.
	// Parameter projections (including the parameter-free Cypher 25 marker)
	// are shared immutable maps, and a parameter-free Cypher 5 row is nil.
	// Own the evaluation envelope before any projection binds provenance.
	if profileRuntimeFromContext(ctx) != nil {
		row = maps.Clone(row)
		if row == nil {
			row = make(pipelineRow)
		}
	}

	returnIdx := queryGapEnd(cypher, 0)
	if !startsWithKeywordFold(cypher[returnIdx:], "RETURN") {
		return nil, localizedError(localization.CypherTransactionsReturnClauseNotFound(truncateQuery(cypher, 80)), nil)
	}

	body := strings.TrimSpace(cypher[returnIdx+len("RETURN"):])
	// Validation and execution consume the same immutable clause plan. Parsing
	// each item again duplicates grammar work and discards its retained products.
	plan := returnProjectionPlanFor(ctx, cypher[returnIdx:])
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	projections := plan.projections
	if plan.star {
		projections = plan.starProjections
	}
	for _, projection := range projections {
		part := projection.expr
		if err := e.validateStaticBooleanOperands(ctx, part); err != nil {
			return nil, err
		}
		if err := e.validateRowSubscriptTypes(ctx, part, nil); err != nil {
			return nil, err
		}

		if variable := undefinedStandaloneMapValue(part); variable != "" {
			return nil, newSemanticError(
				"Neo.ClientError.Statement.SyntaxError",
				"UndefinedVariable",
				"variable is not defined: "+variable,
			)
		}
	}

	var result *ExecuteResult
	var projected bool
	if plan.isPlainReturn() {
		result, projected = e.pipelinePlainReturn(ctx, plan, []pipelineRow{row}, nil)
	} else {
		rows := []pipelineRow{row}
		result, projected = e.pipelineApplyReturnPlan(ctx, rows, plan, pipelineRowsSource(rows), false)
	}
	if projected {
		return result, nil
	}
	if failure := getExpressionFailure(ctx); failure != nil {
		return nil, failure
	}
	unparsed := body
	for _, projection := range projections {
		if _, defined := e.evaluateRowExpressionWithContext(ctx, projection.expr, row); !defined {
			unparsed = projection.expr
			break
		}
	}
	return nil, unresolvedReturnItemError(ctx, unparsed)
}

// firstTopLevelModifierIndex is the position of a projection's first
// top-level ORDER BY, SKIP or LIMIT, or -1. The shared RETURN projection and
// standalone RETURN both use it.
func firstTopLevelModifierIndex(ctx context.Context, clause string) int {
	cut := -1
	for _, kw := range []string{"ORDER BY", "SKIP", "LIMIT"} {
		// The keyword scan is costly; most projections have no modifier.
		if !containsFold(clause, kw[:4]) {
			continue
		}
		if idx := topLevelKeywordIndex(ctx, clause, kw); idx >= 0 && (cut == -1 || idx < cut) {
			cut = idx
		}
	}
	return cut
}

// splitReturnExpressions splits RETURN expressions by comma while preserving
// nested parentheses, lists, and map literals.
func splitReturnExpressions(clause string) []string {
	return splitTopLevelComma(clause)
}

// syntaxValidationMode selects the existing statement admission or an isolated
// parser slice. Core modes are used by parser diagnostics and measurements;
// they deliberately omit the shared statement validators.
type syntaxValidationMode uint8

const (
	syntaxStatement syntaxValidationMode = iota
	syntaxNativeCore
	syntaxANTLRCore
)

// validateSyntax is the sole syntax-validation pipeline. Statement admission
// uses the configured parser and shared checks; core modes preserve the isolated
// native benchmark and ANTLR diagnostic contracts. cypher25 selects scope rules.
func (e *StorageExecutor) validateSyntax(ctx context.Context, cypher string, cypher25 bool, mode syntaxValidationMode) error {
	if mode == syntaxNativeCore && e.hasCachedValidSyntax(cypher, syntaxValidNornic) {
		return nil
	}
	validator := uint8(syntaxValidNornic)
	if mode == syntaxANTLRCore || mode == syntaxStatement && config.IsANTLRParser() {
		validator = syntaxValidANTLR
	}
	if mode == syntaxStatement {
		// Cancellation precedes even a cached statement admission.
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if mode == syntaxStatement && e.hasCachedValidSyntax(cypher, validator) {
		return nil
	}
	if mode == syntaxStatement {
		if err := validateUnicodeOperators(cypher); err != nil {
			return err
		}
		if err := validateStaticMapKeys(ctx, cypher); err != nil {
			return err
		}
		if err := validateNumericLiterals(cypher); err != nil {
			return err
		}
		if err := validateArrowOperators(cypher); err != nil {
			return err
		}
		if err := validatePlaceholderOperands(cypher); err != nil {
			return err
		}
	}

	var parserError error
	if validator == syntaxValidANTLR && !isNornicExtensionStatement(ctx, cypher) {
		if mode == syntaxStatement {
			// Execution admits the canonical statement product, just as the
			// native readers do. ValidateContext's API-specific diagnostic
			// wrapper belongs only to isolated validator consumers.
			_, parserError = antlr.ParseSyntax(ctx, cypher, antlr.StatementEntry, false, cyphertext.AcceptedSource)
		} else {
			parserError = antlr.ValidateContext(ctx, cypher, cyphertext.AcceptedSource)
		}
		if parserError == context.Canceled || parserError == context.DeadlineExceeded {
			return parserError
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if parserError == nil {
			e.markCachedValidSyntax(ctx, cypher, syntaxValidANTLR|syntaxGrammarAccepted)
			return nil
		}
	}

	if mode == syntaxNativeCore || !e.hasCachedValidSyntax(cypher, syntaxValidNornic) {
		// Grammar checks consume code from the same lexical expression reader as
		// projections. Comments cannot introduce operands, quotes or delimiters;
		// keep the original statement as the validation-cache key.
		original := cypher
		cypher = lexicalExpressionText(cypher)
		if containsNotInOperator(cypher) {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				"Invalid input 'NOT': NOT IN is not a Cypher operator; write NOT x IN [list]")
		}
		if containsTrailingListComma(cypher) {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				"Invalid input ']': expected an expression")
		}
		if singleNodePatternComprehension(cypher) {
			// [(n) | …]: a pattern comprehension needs a relationship, as the
			// ANTLR parser and Neo4j require ("Invalid input '|'").
			return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				localization.CypherCoreInvalidInputExpectedExpression("|"))
		}
		if hasAdjacentStringLiterals(cypher) {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
				"Invalid input: adjacent string literals require an operator between them")
		}
		if explainProfileConflict(cypher) {
			return executionModeConflictError()
		}
		if _, ok := readTrailingFinish(ctx, cypher, detectFinishSuffix); ok {
			// FINISH can't follow RETURN, as in Neo4j; every valid trailing
			// FINISH was stripped before validation.
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "RETURN can only be used at the end of the query")
		}
		if !hasValidStartKeyword(ctx, cypher) {
			// Neo4j reports an unrecognized statement as a syntax error; classify
			// the localized terminal so Bolt carries the proper status code.
			return &classifiedCypherError{
				cause:  localizedError(localization.CypherTransactionsSyntaxStartInvalid(), nil),
				code:   "Neo.ClientError.Statement.SyntaxError",
				detail: "UnexpectedSyntax",
			}
		}
		if err := validateLeadingNodePatternTransition(cypher); err != nil {
			return err
		}

		if isGraphQueryStatement(cypher) && hasAdjacentOperands(cypher) {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "syntax error: an expression is followed by another expression without an operator")
		}

		parenCount := 0
		bracketCount := 0
		braceCount := 0
		pendingPlus := false

		for i := 0; i < len(cypher); i++ {
			c := cypher[i]
			// Resolve the previous plus at the next non-whitespace byte.
			// Check this before skipping an opaque token, which ends the gap.
			if pendingPlus {
				if c == '*' {
					return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "syntax error: malformed expression")
				}
				if c < utf8.RuneSelf && cyphertext.IsWhitespace(rune(c)) ||
					c >= utf8.RuneSelf && cyphertext.IsWhitespaceAt(cypher, i) {
					continue
				}
				pendingPlus = false
			}
			if isCypherQuoteByte(c) {
				end, closed := scanCypherQuotedText(cypher, i, c)
				if !closed {
					return &classifiedCypherError{cause: localizedError(localization.CypherTransactionsSyntaxUnclosedQuote(), nil), code: "Neo.ClientError.Statement.SyntaxError", detail: "UnexpectedSyntax"}
				}
				i = end - 1
				continue
			}
			if c == '/' {
				if end := queryCommentEnd(cypher, i); end >= 0 {
					i = end - 1
					continue
				}
			}
			if c == '.' && i+1 < len(cypher) && cypher[i+1] == '.' && bracketCount == 0 {
				return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "syntax error: malformed expression")
			}
			if c == '.' && (i == 0 || cypher[i-1] != '.') && (i+1 == len(cypher) || cypher[i+1] != '.') {
				// A dot other than a range's (1..2) starts a property key (n.k,
				// n.`k`), a map projection's all-properties (.*) or a number's
				// digits: RETURN n. is Neo4j's "expected an identifier".
				if next := queryGapEnd(cypher, i+1); next == len(cypher) || (!cyphertext.NamePartAt(cypher, next) || cypher[next] == '$') && !isCypherBacktickByte(cypher[next]) && cypher[next] != '*' {
					token := ""
					if next < len(cypher) {
						token = cypher[next : next+1]
					}
					return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax",
						localization.CypherCoreInvalidInputExpectedIdentifier(token))
				}
			}

			switch c {
			case '+':
				pendingPlus = true
			case '(':
				parenCount++
			case ')':
				parenCount--
			case '[':
				bracketCount++
			case ']':
				bracketCount--
			case '{':
				braceCount++
			case '}':
				braceCount--
			}

			if parenCount < 0 || bracketCount < 0 || braceCount < 0 {
				return newSemanticError(
					"Neo.ClientError.Statement.SyntaxError",
					"UnexpectedSyntax",
					fmt.Sprintf("syntax error: unbalanced delimiter at position %d", i),
				)
			}
		}

		if parenCount != 0 {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "syntax error: unbalanced parentheses")
		}
		if bracketCount != 0 {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "syntax error: unbalanced square brackets")
		}
		if braceCount != 0 {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "syntax error: unbalanced curly braces")
		}
		e.markCachedValidSyntax(ctx, original, syntaxValidNornic)
		cypher = original
	}
	if parserError != nil {
		if err := e.validateMatchSemanticScopes(ctx, cypher, cypher25); err != nil {
			return err
		}
		if err := validateKnownFunctions(ctx, cypher); err != nil {
			return err
		}
		err := syntaxAdmissionError(ctx, cypher, AcceptedSource, parserError)
		return observability.RedactError(err, observability.ContextCredentials(cypher)...)
	}
	if validator == syntaxValidANTLR {
		e.markCachedValidSyntax(ctx, cypher, syntaxValidANTLR)
	}
	return nil
}

// isNornicExtensionStatement reports whether cypher is a statement outside
// the ANTLR grammar, which the Nornic validator checks instead under
// NORNICDB_PARSER=antlr (#957): NornicDB's own knowledge-policy DDL,
// procedure DDL (CREATE [OR REPLACE] PROCEDURE, DROP PROCEDURE) and database
// limits (ALTER DATABASE … SET LIMIT, SHOW LIMITS), and the database options
// the grammar doesn't model yet (CREATE DATABASE … OPTIONS, ALTER DATABASE …
// SET / REMOVE OPTION, #937), and the fine-grained user provider listing the
// grammar doesn't model (SHOW USER[S] WITH AUTH).
func isNornicExtensionStatement(ctx context.Context, cypher string) bool {
	// EXPLAIN / PROFILE of one is one too, so both parsers treat EXPLAIN
	// GRANT … as the default parser does.
	_, cypher = parseExecutionMode(cypher)
	cypher = strings.TrimSpace(cypher)
	return isKnowledgePolicyDDLStatement(ctx, cypher) || isCreateProcedureCommand(cypher) || isDropProcedureCommand(cypher) ||
		isPrivilegeAdministrationCommand(ctx, cypher) || isDropRoleCommand(ctx, cypher) || isFineGrainedRoleListing(ctx, cypher) || isFineGrainedTagStatement(ctx, cypher) || isFineGrainedDirectoryStatement(ctx, cypher) || isFineGrainedDatabaseStatus(ctx, cypher) || isFineGrainedAuthRuleStatement(ctx, cypher) || isShowUsersWithAuth(ctx, cypher) ||
		startsWithKeywords(ctx, cypher, "SHOW", "LIMITS") ||
		(startsWithKeywords(ctx, cypher, "ALTER", "DATABASE") && (findKeywordIndex(ctx, cypher, "SET LIMIT") >= 0 ||
			findKeywordIndex(ctx, cypher, "SET OPTION") >= 0 || findKeywordIndex(ctx, cypher, "REMOVE OPTION") >= 0)) ||
		((startsWithKeywords(ctx, cypher, "CREATE", "DATABASE") || startsWithKeywords(ctx, cypher, "CREATE", "OR")) &&
			findKeywordIndex(ctx, cypher, "DATABASE") >= 0 && findKeywordIndex(ctx, cypher, "OPTIONS") >= 0)
}

// isDropRoleCommand reports DROP ROLE, which Neo4j parses and Neo4j
// Community refuses as an unsupported administration command; NornicDB
// does the same on both parsers. Roles are deleted through the HTTP role
// API, whose owner also updates the server's loaded role caches.
func isDropRoleCommand(ctx context.Context, cypher string) bool {
	return startsWithKeywords(ctx, cypher, "DROP", "ROLE")
}

// hasAdjacentOperands reports two operands with no operator between them,
// such as n.name 'x', (a =~ 'T.*')'T.*', 5 'x', [1] 'x' or n.a n.b, which
// Neo4j rejects as a syntax error in every expression (RETURN, WITH, WHERE,
// ORDER BY, SET, property maps). An operand ends with a string or number
// literal, ')' , ']' or a property access (x.name); the next token may not
// start another literal, $parameter or property access. A bare word followed
// by a literal is a variable next to an operand (n 'x') unless it is one of
// the keywords a literal may follow (literalLeadingKeywords); otherwise a bare
// word resets the check.
// It applies to graph queries only (isGraphQueryStatement): schema,
// administration and knowledge-policy statements have their own grammars,
// e.g. constraint contract blocks separate predicates by line breaks.
func hasAdjacentOperands(cypher string) bool {
	operandEnded := false
	for index := 0; index < len(cypher); {
		c := cypher[index]
		switch {
		case cyphertext.IsWhitespaceAt(cypher, index):
			index++
		case isCypherStringQuoteByte(c):
			if operandEnded {
				return true
			}
			end, _ := scanCypherQuotedText(cypher, index, c)
			index = end
			operandEnded = true
		case isCypherBacktickByte(c):
			end, closed := scanCypherQuotedText(cypher, index, c)
			if !closed {
				return false
			}
			property := index > 0 && cypher[index-1] == '.'
			index = end
			operandEnded = property
		case cyphertext.NumberStartsAt(cypher, index):
			if operandEnded {
				return true
			}
			token, _ := cyphertext.ScanNumber(cypher, index)
			index = token.TailEnd
			operandEnded = true
		case c == '$':
			if operandEnded {
				return true
			}
			index++
			index = cyphertext.NamePartEnd(cypher, index)
			operandEnded = true
		case cyphertext.NamePartAt(cypher, index):
			start := index
			index = cyphertext.NamePartEnd(cypher, index)
			startsProperty := index < len(cypher) && cypher[index] == '.' &&
				(index+1 >= len(cypher) || cypher[index+1] != '.')
			if operandEnded && startsProperty {
				return true
			}
			property := start > 0 && cypher[start-1] == '.' && (start < 2 || cypher[start-2] != '.')
			if operandEnded && !property && !startsProperty && !isSyntaxBoundaryKeyword(cypher[start:index]) {
				return true
			}
			if !property && !startsProperty && bareWordBeforeLiteral(cypher, start, index) {
				return true
			}
			operandEnded = property
		case c == ')' || c == ']':
			index++
			operandEnded = true
		default:
			index++
			operandEnded = false
		}
	}
	return false
}

func isSyntaxBoundaryKeyword(word string) bool {
	if _, allowed := literalLeadingKeywords[upperASCII(word)]; allowed {
		return true
	}
	switch upperASCII(word) {
	case "AS", "END", "STARTS", "ENDS", "MATCH", "OPTIONAL", "CREATE", "MERGE", "SET", "REMOVE", "DETACH", "FOREACH", "CALL", "ON", "ORDER", "ASC", "DESC", "ASCENDING", "DESCENDING", "NULL", "ROWS", "ROW", "TRANSACTIONS", "TRANSACTION", "REPORT", "STATUS", "BREAK", "CONTINUE", "FAIL", "ERROR", "UNION", "FINISH", "USING", "INDEX", "JOIN", "SCAN", "LET", "FILTER", "FOR":
		return true
	}
	return false
}

// literalLeadingKeywords are the words a string / number literal or a
// $parameter may directly follow in a graph query (RETURN 'x', LIMIT 5,
// n.name CONTAINS 'x', STARTS WITH $p, CASE 'a' WHEN 'a' THEN 1 ELSE 2,
// ORDER BY 1, LOAD CSV FROM 'url' ... FIELDTERMINATOR ';', IN TRANSACTIONS
// OF 10 ROWS, USING PERIODIC COMMIT 500, SHORTEST 2, ...).
var literalLeadingKeywords = map[string]struct{}{
	"RETURN": {}, "WITH": {}, "WHERE": {}, "AND": {}, "OR": {}, "XOR": {}, "NOT": {},
	"IN": {}, "IS": {}, "CASE": {}, "WHEN": {}, "THEN": {}, "ELSE": {}, "CONTAINS": {},
	"SKIP": {}, "LIMIT": {}, "UNWIND": {}, "FROM": {}, "FIELDTERMINATOR": {}, "OF": {},
	"DISTINCT": {}, "BY": {}, "YIELD": {}, "SHORTEST": {}, "ANY": {}, "ALL": {},
	"COMMIT": {}, "USE": {}, "OFFSET": {}, "DELETE": {},
	// trim([LEADING | TRAILING | BOTH] 'x' FROM s)
	"BOTH": {}, "LEADING": {}, "TRAILING": {},
}

// bareWordBeforeLiteral reports whether the word cypher[start:end] (not a
// property name) is followed by a string or number literal and
// is not one of literalLeadingKeywords, i.e. a variable directly followed by
// another operand. A word followed by '(' (a function call) or ':' (a map key
// or label) is never such a variable.
func bareWordBeforeLiteral(cypher string, start, end int) bool {
	next := skipSpaces(cypher, end)
	if next == end || next >= len(cypher) {
		return false
	}
	switch c := cypher[next]; {
	case isCypherStringQuoteByte(c) || cyphertext.IsDigit(c):
	case c == '$':
		// A $parameter after a node or relationship pattern's variable or
		// label is its property map ((n:Label $props), [r $props]);
		// elsewhere it is an operand after an operand (RETURN a $b) or a
		// parameter where a name must be (UNWIND [1] AS $x), Neo4j's
		// "Invalid input '$'".
		before := start
		for before > 0 && cyphertext.IsWhitespaceAt(cypher, before-1) {
			before--
		}
		if before > 0 && strings.IndexByte("([:|&!", cypher[before-1]) >= 0 {
			return false
		}
	default:
		return false
	}
	if cyphertext.IsDigit(cypher[start]) {
		return false
	}
	_, keyword := literalLeadingKeywords[upperASCII(cypher[start:end])]
	return !keyword
}

// isGraphQueryStatement reports whether a statement is a Cypher graph query:
// it starts (after EXPLAIN / PROFILE) with MATCH, OPTIONAL MATCH, WITH,
// RETURN, UNWIND, MERGE, CALL, FOREACH, LOAD CSV, UNION or USE, or with
// CREATE followed by a pattern ("CREATE (" or "CREATE p = "). CREATE INDEX /
// CONSTRAINT / DATABASE / USER and the other CREATE ... definitions are not.
func isGraphQueryStatement(cypher string) bool {
	query := strings.TrimSpace(cypher)
	for _, prefix := range []string{"EXPLAIN", "PROFILE"} {
		if matchKeywordAt(query, 0, prefix) {
			query = strings.TrimSpace(query[len(prefix):])
		}
	}
	for _, keyword := range []string{"MATCH", "OPTIONAL", "WITH", "RETURN", "UNWIND", "MERGE", "CALL", "FOREACH", "LOAD", "UNION", "USE"} {
		if matchKeywordAt(query, 0, keyword) {
			return true
		}
	}
	if !matchKeywordAt(query, 0, "CREATE") {
		return false
	}
	rest := strings.TrimSpace(query[len("CREATE"):])
	if strings.HasPrefix(rest, "(") {
		return true
	}
	name, ok := cyphertext.ScanIdentifier(rest, 0)
	return ok && name.Value != "" && strings.HasPrefix(strings.TrimSpace(rest[name.End:]), "=")
}

func validateLeadingNodePatternTransition(cypher string) error {
	query := strings.TrimSpace(cypher)
	keyword := ""
	if matchKeywordAt(query, 0, "MATCH") {
		keyword = "MATCH"
	} else if matchKeywordAt(query, 0, "CREATE") {
		keyword = "CREATE"
	} else {
		return nil
	}
	open := skipSpaces(query, len(keyword))
	if open >= len(query) || query[open] != '(' {
		return nil
	}
	if groupOpen, _, _, grouped := nextQuantifiedGroup(query, open); grouped && groupOpen == open {
		// A pattern may start with a quantified path pattern: ((x)-->(y))+.
		return nil
	}
	close := findMatchingParen(query, open)
	if close < 0 {
		return nil
	}
	remaining := strings.TrimSpace(query[close+1:])
	if remaining == "" || remaining[0] == ',' || remaining[0] == '-' || remaining[0] == '<' || remaining[0] == ';' {
		return nil
	}
	// A quantified path pattern follows its node directly: (a)((x)-->(y))+.
	if open, _, _, ok := nextQuantifiedGroup(remaining, 0); ok && open == 0 && keyword == "MATCH" {
		return nil
	}
	for _, allowed := range []string{"WHERE", "USING", "RETURN", "WITH", "MATCH", "OPTIONAL", "CREATE", "MERGE", "SET", "REMOVE", "DELETE", "UNWIND", "CALL", "FOREACH", "ORDER", "SKIP", "LIMIT", "UNION", "LET", "FILTER", "FOR"} {
		if matchKeywordAt(remaining, 0, allowed) {
			return nil
		}
	}
	if matchKeywordAt(remaining, 0, "DETACH") && matchKeywordAt(strings.TrimSpace(remaining[len("DETACH"):]), 0, "DELETE") {
		return nil
	}
	return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "syntax error: unexpected text after node pattern")
}

var validSyntaxStarts = [...]string{
	"MATCH", "CREATE", "MERGE", "DELETE", "DETACH", "CALL", "RETURN", "WITH",
	"UNWIND", "SET", "REMOVE", "OPTIONAL", "DROP", "SHOW", "FOREACH", "LOAD", "EXPLAIN",
	"PROFILE", "ALTER", "USE", "BEGIN", "COMMIT", "ROLLBACK", "TERMINATE", "LET", "FILTER", "FOR",
}

func hasValidStartKeyword(ctx context.Context, cypher string) bool {
	for _, start := range validSyntaxStarts {
		if startsWithKeywordFold(cypher, start) {
			return true
		}
	}
	return isPrivilegeCommandShaped(ctx, cypher) || isFineGrainedDirectoryStatement(ctx, cypher) || isFineGrainedDatabaseStatus(ctx, cypher) || isFineGrainedAuthRuleStatement(ctx, cypher)
}

// ensureSyntaxValidationCache lazily installs the syntax-validation cache
// pointer using sync.Once so concurrent CALL { ... } subqueries (which fan
// out via executeCallTailParallel) cannot race on the pointer write. The
// underlying cache itself is already mutex-guarded; the race was on the
// initial pointer assignment.
func (e *StorageExecutor) ensureSyntaxValidationCache() *syntaxValidationCache {
	e.syntaxValidationOnce.Do(func() {
		if e.syntaxValidationCache == nil {
			e.syntaxValidationCache = newSyntaxValidationCache()
		}
	})
	return e.syntaxValidationCache
}

// ShareStatementCachesFrom gives a fresh executor the source executor's
// caches that depend only on the statement text: the syntax verdicts and
// the upper-cased text. Configure it before executing queries. Protocol
// transactions (Bolt and HTTP explicit transactions) build a new executor
// per transaction; without the shared verdicts every statement in such a
// transaction was validated again from scratch, which under
// NORNICDB_PARSER=antlr is a full grammar parse of the statement.
//
//	transactionExecutor := NewStorageExecutor(databaseStorage)
//	transactionExecutor.ShareStatementCachesFrom(databaseExecutor)
func (e *StorageExecutor) ShareStatementCachesFrom(source *StorageExecutor) {
	if source == nil || source == e {
		return
	}
	e.UseStatementCaches(source.StatementCaches())
	e.statementCacheScope = source.statementCacheScope
}

// The validators a statement text is cached as valid for: each marks only
// its own acceptance, so the Nornic validator, which also runs when the
// ANTLR parse fails, never marks a text the ANTLR grammar rejected.
const (
	syntaxValidNornic uint8 = 1 << iota
	syntaxValidANTLR
	// syntaxGrammarAccepted marks a text the ANTLR grammar itself accepted.
	// It is not a validator: syntaxValidANTLR also covers NornicDB's
	// extension statements, which the grammar rejects. The log redactor
	// reads it on both parsers (redactForLog).
	syntaxGrammarAccepted
)

// activeSyntaxValidator is the validator the configured parser selects.
func activeSyntaxValidator() uint8 {
	if config.IsANTLRParser() {
		return syntaxValidANTLR
	}
	return syntaxValidNornic
}

func (e *StorageExecutor) hasCachedValidSyntax(cypher string, validator uint8) bool {
	if cypher == "" {
		return false
	}
	accepted := e.cachedSyntaxVerdict(cypher)
	if accepted&validator != 0 {
		return true
	}
	// Redaction reuses only an exact-text grammar verdict. Canonical
	// literal variants remain valid only for the execution validators.
	validator &^= syntaxGrammarAccepted
	if validator == 0 {
		return false
	}
	// Parser acceptance is structural: literal values never change it, so
	// statements that differ only in literals share one cached verdict
	// through the canonical form (PR #1043 #6). The canonical form is only
	// computed on an exact-text miss.
	if canonical, normalized := normalizeLiteralText(cypher); normalized {
		accepted = e.cachedSyntaxVerdict(canonical)
	}
	return accepted&validator != 0
}

func (e *StorageExecutor) markCachedValidSyntax(ctx context.Context, cypher string, validator uint8) {
	if ctx.Err() != nil || cypher == "" {
		return
	}
	scopes, cacheable := e.cacheDependencyScopes(ctx, cypher)
	if !cacheable {
		return
	}
	add := func(key string, verdict uint8) { e.addSyntaxCacheEntry(key, verdict, scopes) }
	add(cypher, validator)
	if structural := validator &^ syntaxGrammarAccepted; structural != 0 {
		if canonical, normalized := normalizeLiteralText(cypher); normalized {
			add(canonical, structural)
		}
	}
}

// unresolvedReturnItemError is the error of a RETURN item the row evaluator
// could not resolve: the failure it recorded (a division by zero, a runtime
// TypeError, ...), or a SyntaxError for the item. It records the error.
func unresolvedReturnItemError(ctx context.Context, item string) error {
	if failure := getExpressionFailure(ctx); failure != nil {
		return failure
	}
	if err := ctx.Err(); err != nil {
		recordExpressionFailure(ctx, err)
		return err
	}
	err := newSemanticError(
		"Neo.ClientError.Statement.SyntaxError",
		"UnexpectedSyntax",
		"could not parse RETURN expression: "+item,
	)
	recordExpressionFailure(ctx, err)
	return err
}

// unsupportedOptionalMatchShapeError is the error for a MATCH … OPTIONAL MATCH
// statement the clause pipeline declines. It carries the router terminal's
// SyntaxError classification: an unhandled shape fails, it never falls back to
// another executor.
func unsupportedOptionalMatchShapeError(cypher string) error {
	return &classifiedCypherError{
		cause:  localizedError(localization.CypherMatchingOptionalMatchShapeUnsupported(truncateQuery(cypher, 80)), nil),
		code:   "Neo.ClientError.Statement.SyntaxError",
		detail: "UnexpectedSyntax",
	}
}

// executeShowStatement runs a SHOW (or TERMINATE TRANSACTIONS) command,
// handled false when cypher is none. It runs before the routes that send a
// statement to the clause pipeline by the clauses it contains: since Cypher 25
// a SHOW command's YIELD may be followed by any clause (CALL { … }, DELETE,
// SET, …), and the command still runs as a SHOW (#907).
func (e *StorageExecutor) executeShowStatement(ctx context.Context, cypher string) (*ExecuteResult, bool, error) {
	// Every statement passes here: one prefix test spares the others the
	// command checks below.
	if !hasPrefixFold(cypher, "SHOW") && !hasPrefixFold(cypher, "TERMINATE") {
		return nil, false, nil
	}
	// SHOW [kind] CONSTRAINTS (showConstraintKindOf).
	if _, isConstraints, err := showConstraintKindOf(cypher, cypherVersionFromContext(ctx) == "25"); isConstraints {
		if err != nil {
			return nil, true, err
		}
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowConstraints)
		return result, true, err
	}
	switch {
	case startsWithKeywords(ctx, cypher, "SHOW", "FULLTEXT INDEXES"),
		startsWithKeywords(ctx, cypher, "SHOW", "FULLTEXT INDEX"),
		startsWithKeywords(ctx, cypher, "SHOW", "RANGE INDEXES"),
		startsWithKeywords(ctx, cypher, "SHOW", "RANGE INDEX"),
		startsWithKeywords(ctx, cypher, "SHOW", "VECTOR INDEXES"),
		startsWithKeywords(ctx, cypher, "SHOW", "VECTOR INDEX"),
		startsWithKeywords(ctx, cypher, "SHOW", "LOOKUP INDEXES"),
		startsWithKeywords(ctx, cypher, "SHOW", "LOOKUP INDEX"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowIndexes)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "INDEXES"),
		startsWithKeywords(ctx, cypher, "SHOW", "INDEX"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowIndexes)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "DECAY PROFILES"),
		startsWithKeywords(ctx, cypher, "SHOW", "PROMOTION PROFILES"),
		startsWithKeywords(ctx, cypher, "SHOW", "PROMOTION POLICIES"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeKnowledgePolicyDDL)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "PROCEDURES"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowProcedures)
		return result, true, err
	case findKeywordIndex(ctx, cypher, "SHOW FUNCTIONS") == 0:
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowFunctions)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "COMPOSITE DATABASES"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowCompositeDatabases)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "CONSTITUENTS"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowConstituents)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "DEFAULT DATABASE"),
		startsWithKeywords(ctx, cypher, "SHOW", "HOME DATABASE"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowDefaultDatabase)
		return result, true, err
	case isShowUserPrivileges(ctx, cypher):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowPrivileges)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "USERS"),
		startsWithKeywords(ctx, cypher, "SHOW", "CURRENT USER"),
		auth.FineGrainedRequestFromContext(ctx) != nil && isShowUsersWithAuth(ctx, cypher):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowUsers)
		return result, true, err
	case isShowTransactions(ctx, cypher):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowTransactions)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "TERMINATE", "TRANSACTIONS"),
		startsWithKeywords(ctx, cypher, "TERMINATE", "TRANSACTION"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeTerminateTransactions)
		return result, true, err
	case isShowPrivilegesCommand(ctx, cypher):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowPrivileges)
		return result, true, err
	case auth.FineGrainedRequestFromContext(ctx) != nil && startsWithKeywords(ctx, cypher, "SHOW", "ROLES"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowFineGrainedRoles)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "ROLES"),
		startsWithKeywords(ctx, cypher, "SHOW", "ROLE"),
		startsWithKeywords(ctx, cypher, "SHOW", "PRIVILEGES"),
		startsWithKeywords(ctx, cypher, "SHOW", "USER"),
		startsWithKeywords(ctx, cypher, "SHOW", "SERVERS"),
		startsWithKeywords(ctx, cypher, "SHOW", "SERVER"):
		return nil, true, unsupportedAdministrationCommandError(ctx, cypher)
	case startsWithKeywords(ctx, cypher, "SHOW", "DATABASES"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowDatabases)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "DATABASE"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowDatabase)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "ALIASES"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowAliases)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "SETTINGS"),
		startsWithKeywords(ctx, cypher, "SHOW", "SETTING"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowSettings)
		return result, true, err
	case startsWithKeywords(ctx, cypher, "SHOW", "LIMITS"):
		result, err := e.executeShowWithTail(ctx, cypher, e.executeShowLimits)
		return result, true, err
	}
	return nil, false, nil
}
