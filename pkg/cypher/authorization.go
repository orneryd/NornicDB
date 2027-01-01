package cypher

import (
	"context"
	"errors"
	"github.com/orneryd/nornicdb/internal/catalogadapter"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/multidb"
)

// PermissionRequirements describes the entitlements required to execute a query.
// Procedure requirements come from the registered procedure contract, while query
// requirements preserve the established top-level Cypher classification.
type PermissionRequirements struct {
	Read   bool
	Write  bool
	Schema bool
	Admin  bool
	// BoostedProcedures name the procedures the query calls when they alone
	// make the query need administrator rights: a role holding EXECUTE
	// BOOSTED PROCEDURE for every one of them may run the query without
	// them.
	BoostedProcedures []string
}

// AdminGrantedBy reports whether a role's procedure grants satisfy the
// query's administrator requirement: it needs admin only for the procedures
// it calls, and allowsBoosted grants every one of them boosted.
func (r PermissionRequirements) AdminGrantedBy(allowsBoosted func(procedure string) bool) bool {
	if !r.Admin || len(r.BoostedProcedures) == 0 || allowsBoosted == nil {
		return false
	}
	for _, procedure := range r.BoostedProcedures {
		if !allowsBoosted(procedure) {
			return false
		}
	}
	return true
}

// QueryPermissionRequirements returns the permissions required by a query and
// a registered procedure invoked by that query, when present.
func QueryPermissionRequirements(ctx context.Context, query string, stage SourceStage) PermissionRequirements {
	source := cyphertext.NewSource(ctx, query, stage)
	if source.Err != nil {
		return PermissionRequirements{Read: true, Write: true, Schema: true, Admin: true}
	}
	return permissionRequirementsOfSource(ctx, source)
}

// permissionRequirementsOfSource classifies an already normalized source view.
// Only normalization is shared with a caller that holds one retained source; the
// classification itself (schema and admin commands, the grammar-owned execution
// contract and the live procedure registry) runs on every request, so accepted
// text can never inherit another stage's or dialect's verdict.
func permissionRequirementsOfSource(ctx context.Context, source *cyphertext.Source) PermissionRequirements {
	query := source.Text
	query = classificationText(ctx, query)
	requirements := PermissionRequirements{
		Read:   true,
		Schema: isSchemaPermissionQuery(ctx, query),
		Admin:  isAdminPermissionQuery(ctx, query),
	}
	if !requirements.Schema && !requirements.Admin {
		_, body := parseExecutionMode(query)
		contract, _ := readStatementExecutionContract(ctx, body)
		requirements.Write = contract.writes
	}

	// Every procedure the query calls counts, not just the first: a later
	// CALL (chained after YIELD, or inside a subquery) needs its own mode's
	// permission too. A procedure needs admin exactly when its Admin flag
	// says so (the flag SHOW PROCEDURES lists, as in Neo4j); its mode says
	// only whether it reads, writes or changes the schema.
	// An administration command needs admin whatever it calls; otherwise
	// the admin procedures the query calls are listed for procedure grants.
	adminCommand := requirements.Admin
	for _, procedure := range registeredProceduresForSource(ctx, source) {
		switch procedure.Mode {
		case ProcedureModeWrite:
			requirements.Write = true
		case ProcedureModeSchema:
			requirements.Schema = true
		}
		if procedure.Admin {
			if !adminCommand {
				requirements.BoostedProcedures = append(requirements.BoostedProcedures, procedure.Name)
			}
			requirements.Admin = true
		}
	}
	// A write that reads nothing of the graph (CREATE, and SET / DELETE of
	// what it created) needs write but not read, as Neo4j lets a principal
	// with WRITE but no READ privilege run CREATE. Any other statement reads.
	if requirements.Write && !requirements.Schema && !requirements.Admin && !statementReadsGraphText(ctx, query) {
		requirements.Read = false
	}
	return requirements
}

// RegisteredProceduresForCalls returns the registered procedures named by every
// grammar-owned CALL clause, including nested subqueries. Strings and comments
// do not add calls; quoted name parts use the same registry identity as execution.
// For example, RegisteredProceduresForCalls(ctx, "CALL db.labels()", RawSource) resolves
// the declaration listed by SHOW PROCEDURES without exposing its handler.
func RegisteredProceduresForCalls(ctx context.Context, query string, stage SourceStage) []ProcedureSpec {
	source := cyphertext.NewSource(ctx, query, stage)
	if source.Err != nil {
		return nil
	}
	return registeredProceduresForSource(ctx, source)
}

// registeredProceduresForSource resolves the grammar-owned CALL clauses of an
// already normalized source view against the live registry. Its caller owns the
// source stage; this reader owns only the grammar read and the procedure
// lookup, so it never reinterprets accepted text as raw input, never expands a
// projected escape twice and never consults a second classification of it.
func registeredProceduresForSource(ctx context.Context, source *cyphertext.Source) []ProcedureSpec {
	if err := ctx.Err(); err != nil {
		return nil
	}
	structure, err := cypherantlr.ParseSyntax(ctx, source.Text, cypherantlr.FragmentEntry, cypherVersionFromContext(ctx) == "25", cypherantlr.AcceptedSource)
	if err != nil {
		return nil
	}
	var procedures []ProcedureSpec
	visitStatementProcedureSyntax(structure, func(procedure ProcedureSpec, _ string) bool {
		procedures = append(procedures, procedure)
		return false
	})
	return procedures
}

// visitStatementProcedureSyntax is the owner of which procedures a statement
// invokes. It resolves the cached structural call names through
// the live registry on every request. No registry declarations enter syntax cache.
func visitStatementProcedureSyntax(structure cypherantlr.StatementSyntax, visit func(ProcedureSpec, string) bool) bool {
	ensureBuiltInProceduresRegistered()
	effects := structure.Effects()
	for i := 0; i < effects.CallCount(); i++ {
		call := effects.Call(i)
		name := call.Name()
		if procedure, found := globalProcedureRegistry.Get(name); found {
			if visit(procedure.Spec, call.Text()) {
				return true
			}
			continue
		}
		for _, procedure := range globalProcedureRegistry.List() {
			if cyphertext.NameEqualFold(name, procedure.Name) && visit(procedure, call.Text()) {
				return true
			}
		}
	}
	if call, projects := projectingFunctionCall(effects); projects {
		procedure, _ := globalProcedureRegistry.Get(gdsProjectAggregate)
		return visit(procedure.Spec, call)
	}
	return false
}

// projectingFunctionCall is the text of a statement's first call of the
// aggregating function gds.graph.project(…), and whether it has one. It puts a
// graph into the catalog as the procedure of that name does: it has its effects
// and needs its rights.
func projectingFunctionCall(effects cypherantlr.StatementEffects) (string, bool) {
	for i := 0; i < effects.FunctionCount(); i++ {
		if function := effects.Function(i); syntaxCallName(function) == gdsProjectAggregate {
			return function.Text(), true
		}
	}
	return "", false
}

// procedureNameAt parses the dotted procedure name after a CALL keyword
// ending at offset: segments of identifier characters or backticked text,
// separated by dots, with whitespace allowed around them.
func procedureNameAt(query string, offset int) (string, bool) {
	i := offset
	skipSpace := func() {
		for i < len(query) && cyphertext.IsWhitespaceAt(query, i) {
			i++
		}
	}
	// Keep the ordinary dotted name as a source slice. Only quoted parts
	// or spaces around separators need normalization, shared by auth and CALL.
	var normalized strings.Builder
	normalizing := false
	startName, endName, components := offset, offset, 0
	expectComponent := false
	for {
		skipSpace()
		if i >= len(query) {
			break
		}
		partStart := i
		part, ok := cyphertext.ScanIdentifier(query, i)
		if !ok {
			if expectComponent {
				return "", false
			}
			break
		}
		expectComponent = false
		quoted := isCypherBacktickByte(query[i])
		i = part.End
		if components == 0 {
			startName = partStart
		}
		if !normalizing && (quoted || components > 0 && partStart != endName+1) {
			if components > 0 {
				normalized.WriteString(query[startName:endName])
			}
			normalizing = true
		}
		if normalizing {
			if components > 0 {
				normalized.WriteByte('.')
			}
			normalized.WriteString(part.Value)
		}
		endName = i
		components++
		skipSpace()
		if i < len(query) && query[i] == '.' {
			i++
			expectComponent = true
			continue
		}
		break
	}
	if components == 0 {
		return "", false
	}
	if normalizing {
		return normalized.String(), true
	}
	return query[startName:endName], true
}

// isSchemaPermissionQuery reports whether query declares or removes a schema
// index or constraint. It reads isOrdinarySchemaDDL, the classifier of ordinary
// schema DDL that the statement contract and the executor's autocommit routing
// also read, so every supported form -- CREATE INDEX, CREATE RANGE, TEXT, POINT,
// VECTOR, FULLTEXT and LOOKUP INDEX, CREATE CONSTRAINT and the DROP forms --
// needs schema permission, and no statement is ordinary schema DDL for one owner
// and a plain write, or a read, for another.
//
// Leading trivia (whitespace, comments, a byte order mark) is not statement
// text, so the statement is read from its first executable offset. An EXPLAIN,
// PROFILE or CYPHER version preamble is not stripped here: those statements keep
// their own routes, and a statement run under such a preamble is authorized
// again on its own text.
func isSchemaPermissionQuery(ctx context.Context, query string) bool {
	offset := firstExecutableCypherOffset(query)
	if offset >= len(query) {
		return false
	}
	return isOrdinarySchemaDDL(ctx, query[offset:])
}

func isAdminPermissionQuery(ctx context.Context, query string) bool {
	commandOffset := firstExecutableCypherOffset(query)
	if commandOffset >= len(query) {
		return false
	}
	// Every top-level administrative form below begins with one of these
	// tokens. Ordinary MATCH/RETURN statements need no repeated whole-text
	// searches; procedure permissions are resolved separately from the live registry.
	possible := false
	for _, first := range [...]string{"CREATE", "DROP", "ALTER", "SHOW", "TERMINATE", "GRANT", "REVOKE", "DENY"} {
		if startsWithKeywordFold(query[commandOffset:], first) {
			possible = true
			break
		}
	}
	if !possible {
		return false
	}
	// GRANT, REVOKE, DENY and SHOW … PRIVILEGES administer privileges.
	if commandOffset >= 0 && commandOffset < len(query) && isPrivilegeAdministrationCommand(ctx, query[commandOffset:]) {
		return true
	}
	// CREATE OR REPLACE DATABASE: the pair scan below misses the OR REPLACE
	// between CREATE and DATABASE.
	if isCreateOrReplaceDatabaseQuery(ctx, query) {
		return true
	}
	for _, command := range [][2]string{
		{"SHOW", "USERS"},
		{"SHOW", "TRANSACTIONS"},
		{"SHOW", "TRANSACTION"},
		{"TERMINATE", "TRANSACTIONS"},
		{"TERMINATE", "TRANSACTION"},
	} {
		if findMultiWordKeywordIndex(ctx, query, command[0], command[1]) == commandOffset {
			return true
		}
	}
	for _, command := range [][2]string{
		{"CREATE", "DATABASE"},
		{"DROP", "DATABASE"},
		{"ALTER", "DATABASE"},
		{"CREATE", "COMPOSITE DATABASE"},
		{"DROP", "COMPOSITE DATABASE"},
		{"ALTER", "COMPOSITE DATABASE"},
		{"CREATE", "ALIAS"},
		{"DROP", "ALIAS"},
		{"CREATE", "DECAY PROFILE"},
		{"ALTER", "DECAY PROFILE"},
		{"DROP", "DECAY PROFILE"},
		{"CREATE", "PROMOTION PROFILE"},
		{"ALTER", "PROMOTION PROFILE"},
		{"DROP", "PROMOTION PROFILE"},
		{"CREATE", "PROMOTION POLICY"},
		{"ALTER", "PROMOTION POLICY"},
		{"DROP", "PROMOTION POLICY"},
	} {
		if findMultiWordKeywordIndex(ctx, query, command[0], command[1]) == commandOffset {
			return true
		}
	}
	return isCreateProcedureCommand(query) || isDropProcedureCommand(query)
}

// isCreateOrReplaceDatabaseQuery reports whether query is
// CREATE OR REPLACE DATABASE <name>.
func isCreateOrReplaceDatabaseQuery(ctx context.Context, query string) bool {
	commandOffset := firstExecutableCypherOffset(query)
	opts := defaultKeywordScanOpts()
	create := keywordIndexFrom(ctx, query, "CREATE", commandOffset, opts)
	if create != commandOffset {
		return false
	}
	orReplace := keywordIndexFrom(ctx, query, "OR REPLACE", create+len("CREATE"), opts)
	if orReplace < 0 {
		return false
	}
	database := keywordIndexFrom(ctx, query, "DATABASE", orReplace+len("OR REPLACE"), opts)
	return database >= 0
}

func firstExecutableCypherOffset(query string) int {
	index := 0
	if strings.HasPrefix(query, "\xef\xbb\xbf") {
		index = 3
	}
	end, _ := cyphertext.GapEnd(query, index)
	return end
}

func queryKeywords(query string) map[string]bool {
	keywords := make(map[string]bool)
	for index := 0; index < len(query); {
		if end, quoted := skipCypherLexicalToken(query, index); quoted {
			index = end
			continue
		}

		if !cyphertext.NameStartAt(query, index) {
			index++
			continue
		}
		start := index
		index++
		index = cyphertext.NamePartEnd(query, index)
		if isQualifiedOrMapKey(query, start, index) {
			continue
		}
		keywords[upperASCII(query[start:index])] = true
	}
	return keywords
}

func isQualifiedOrMapKey(query string, start, end int) bool {
	left := start - 1
	for left >= 0 && cyphertext.IsWhitespaceAt(query, left) {
		left--
	}
	if left >= 0 && (query[left] == '.' || query[left] == ':' || query[left] == '$') {
		return true
	}
	right := end
	for right < len(query) && cyphertext.IsWhitespaceAt(query, right) {
		right++
	}
	return right < len(query) && query[right] == ':'
}

// PermissionChecker answers whether the caller holds an entitlement.
type PermissionChecker func(permission string) bool

type permissionCheckerKey struct{}

// DatabasePermissionResolver answers whether the caller holds an entitlement
// for the database where a statement is executing. "access" checks selection
// of a containing composite or alias; data permissions apply to its target.
type DatabasePermissionResolver func(database, permission string) bool

type databaseAuthorization struct {
	database string
	resolver DatabasePermissionResolver
}

type databaseAuthorizationKey struct{}

// WithPermissionChecker attaches a caller's effective entitlements to an
// execution context. Nested dynamic statements inherit the same checker.
func WithPermissionChecker(ctx context.Context, checker PermissionChecker) context.Context {
	if checker == nil {
		return ctx
	}
	return context.WithValue(ctx, permissionCheckerKey{}, checker)
}

// WithDatabasePermissionResolver attaches database-scoped entitlements to an
// execution context. USE routing updates the selected database automatically.
func WithDatabasePermissionResolver(ctx context.Context, database string, resolver DatabasePermissionResolver) context.Context {
	if resolver == nil {
		return ctx
	}
	return context.WithValue(ctx, databaseAuthorizationKey{}, databaseAuthorization{
		database: database,
		resolver: resolver,
	})
}

func withExecutionDatabase(ctx context.Context, database string) context.Context {
	ctx = context.WithValue(ctx, ctxKeyUseDatabase, database)
	authorization, ok := ctx.Value(databaseAuthorizationKey{}).(databaseAuthorization)
	if !ok {
		return ctx
	}
	authorization.database = database
	return context.WithValue(ctx, databaseAuthorizationKey{}, authorization)
}

// GraphDatabaseResolver is the catalog view needed to resolve graph selections.
// It accepts native typed constituent snapshots or the legacy generic adapter.
type GraphDatabaseResolver interface {
	IsCompositeDatabase(string) bool
	ResolveDatabase(string) (string, error)
}

// AccessDatabases returns the databases a principal must be allowed to use
// for a statement on database, the graph name it selects (a request or
// session database, a USE, :USE or subquery USE, a composite constituent):
//   - a composite constituent "composite.alias": the composite and the
//     constituent's database (the full name when the composite has no such
//     alias);
//   - any other name: the name and, when it is an alias, the database it
//     names.
//
// The executor checks each one (authorizeSelectedDatabase), and Bolt and
// HTTP check a request's or session's database with the same list, so a
// graph is allowed or refused the same way however a statement selects it.
// manager may be nil (no database manager): the name alone. When the
// composite's constituents can't be read, the list is the composite and the
// error is returned with it.
func AccessDatabases(manager GraphDatabaseResolver, database string) ([]string, error) {
	return resolveGraphSelection(manager, database).databases(database)
}

func (selection graphSelection) databases(database string) ([]string, error) {
	if selection.err != nil {
		return []string{selection.selected}, selection.err
	}
	if selection.selected != selection.target || selection.selected != database {
		return []string{selection.selected, selection.target}, nil
	}
	return []string{selection.target}, nil
}

// graphSelection is the resolved identity of a selected graph: the selection
// as named, the physical target it resolves to, whether that target is a
// remote constituent, the constituent's configured AccessMode, and whether a
// constituent reference matched at all. Mode and constituent are set only
// when a reference matched; an unresolved name leaves them zero.
type graphSelection struct {
	selected    string
	target      string
	remote      bool
	accessMode  string
	constituent bool
	err         error
}

// resolveGraphSelection owns selection/target resolution for both list consumers
// and direct graph checks. Remote graph names never resolve locally.
func resolveGraphSelection(manager GraphDatabaseResolver, database string) graphSelection {
	if manager == nil {
		return graphSelection{selected: database, target: database}
	}
	if dot := strings.IndexByte(database, '.'); dot > 0 && manager.IsCompositeDatabase(database[:dot]) {
		composite := database[:dot]
		// Manager snapshots contain canonical last winners. Match the catalog's
		// lowercase keys, including Unicode distinctions that EqualFold collapses.
		alias := cyphertext.NameLower(database[dot+1:])
		// Native adapters can return typed snapshots without boxing each reference.
		if typed, ok := manager.(interface {
			GetCompositeConstituents(string) ([]multidb.ConstituentRef, error)
		}); ok {
			refs, err := typed.GetCompositeConstituents(composite)
			if err != nil {
				return graphSelection{selected: composite, target: database, err: err}
			}
			for _, ref := range refs {
				if cyphertext.NameLower(ref.Alias) == alias {
					return constituentSelection(composite, ref)
				}
			}
		} else if legacy, ok := manager.(interface {
			GetCompositeConstituents(string) ([]interface{}, error)
		}); ok {
			refs, err := legacy.GetCompositeConstituents(composite)
			if err != nil {
				return graphSelection{selected: composite, target: database, err: err}
			}
			for _, item := range refs {
				if ref, ok := catalogadapter.ConstituentRef(item, catalogadapter.StoredConstituentRecord); ok && cyphertext.NameLower(ref.Alias) == alias {
					return constituentSelection(composite, ref)
				}
			}
		} else {
			return graphSelection{selected: composite, target: database, err: errors.New("composite constituents unavailable")}
		}
		return graphSelection{selected: composite, target: database}
	}
	if resolved, err := manager.ResolveDatabase(database); err == nil {
		return graphSelection{selected: database, target: resolved}
	}
	return graphSelection{selected: database, target: database}
}

// constituentSelection records a matched constituent reference: its target,
// remoteness and the AccessMode configured for the alias.
func constituentSelection(composite string, ref multidb.ConstituentRef) graphSelection {
	return graphSelection{
		selected:    composite,
		target:      ref.DatabaseName,
		remote:      ref.Type == "remote",
		accessMode:  ref.AccessMode,
		constituent: true,
	}
}

// GraphAccessTarget resolves selection permissions and identifies remote constituents. Direct readers do
// not copy parent metadata again or reinterpret foreign names as local aliases.
func GraphAccessTarget(manager GraphDatabaseResolver, graph string, canAccess func(string) bool) (database string, remote, allowed bool) {
	selection := resolveGraphSelection(manager, graph)
	if selection.err != nil {
		return graph, selection.remote, false
	}
	if canAccess != nil && (!canAccess(selection.selected) || selection.selected != selection.target && !canAccess(selection.target)) {
		return selection.target, selection.remote, false
	}
	return selection.target, selection.remote, true
}

// authorizeSelectedDatabase owns the selection and permission decision for a
// statement or fragment. Each containing composite or alias needs access;
// the physical target needs the statement's data permissions. An empty name
// selects the request's execution database from the context.
func (e *StorageExecutor) authorizeSelectedDatabase(ctx context.Context, database, query string) error {
	// A data procedure runs supplied text with data-statement authority even
	// for an administrator. Resolve this at the same boundary as the actual
	// normalized statement, so USE and version/mode prefixes cannot bypass it.
	if allowed, nested := ctx.Value(procedureSchemaAccessKey{}).(bool); nested && !allowed && isSchemaPermissionQuery(ctx, query) {
		return &PermissionDeniedError{Permission: "schema"}
	}
	authorization, hasAuthorization := ctx.Value(databaseAuthorizationKey{}).(databaseAuthorization)
	selectionOnly := false
	if database != "" {
		_, body := parseExecutionMode(query)
		body = body[firstExecutableCypherOffset(body):]
		// A shell selection can precede another USE or a Fabric statement.
		// Those statements decide data permissions on their own targets.
		selectionOnly = startsWithUseClause(body) ||
			e.dbManager != nil && e.dbManager.IsCompositeDatabase(database) && e.shouldUseFabricPlanner(ctx, body)
	}
	if database == "" {
		database, _ = ctx.Value(ctxKeyUseDatabase).(string)
		if database == "" {
			database = authorization.database
		}
		if database == "" {
			database = e.databaseName()
		}
	}
	var manager DatabaseManagerInterface
	if e.dbManager != nil {
		manager = e.dbManager
	}
	selection := resolveGraphSelection(manager, database)
	if !selectionOnly && selection.constituent && selection.accessMode != "write" && selection.accessMode != "read_write" {
		if err := authorizeReadOnlyConstituent(ctx, query, selection.remote); err != nil {
			return err
		}
	}
	if !hasAuthorization {
		return AuthorizeQuery(ctx, query)
	}
	databases, listErr := selection.databases(database)
	for i, selected := range databases {
		if selectionOnly || i < len(databases)-1 && listErr == nil {
			if err := authorizeDatabase(ctx, selected, "access"); err != nil {
				return err
			}
			continue
		}
		if err := AuthorizeQuery(withExecutionDatabase(ctx, selected), query); err != nil {
			return err
		}
	}
	return listErr
}

const permissionReadOnlyConstituent = "read-only"

// authorizeReadOnlyConstituent enforces configured access independently of the
// caller's grants. Opaque remote procedures cannot inherit stored write authority:
// their bodies execute remotely, outside local nested-statement admission.
func authorizeReadOnlyConstituent(ctx context.Context, query string, remote bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	mode, _ := parseExecutionMode(query)
	if mode == ModeExplain {
		return nil
	}
	contract, err := readStatementExecutionContract(ctx, query)
	if err != nil {
		return err
	}
	requirements := QueryPermissionRequirements(ctx, query, AcceptedSource)
	if err := ctx.Err(); err != nil {
		return err
	}
	if contract.writes || requirements.Write || requirements.Schema || requirements.Admin || remote && (contract.unknownProcedure || contract.dynamic) {
		return &PermissionDeniedError{Permission: permissionReadOnlyConstituent}
	}
	return nil
}

// PermissionDeniedError identifies the entitlement needed for a query.
type PermissionDeniedError struct {
	// Permission identifies the missing grant, or "read-only" when the
	// selected constituent forbids mutation regardless of caller grants.
	Permission string
}

// BoltErrorCode is the Neo4j status of a permission failure, on Bolt and
// HTTP alike (nornicerrors.Neo4jStatus).
func (e *PermissionDeniedError) BoltErrorCode() string {
	return "Neo.ClientError.Security.Forbidden"
}

// StatusMessage is the message clients see for a permission failure: the
// missing permission only, whatever statement or procedure it was found in.
func (e *PermissionDeniedError) StatusMessage() string {
	return e.Error()
}

func (e *PermissionDeniedError) Error() string {
	switch e.Permission {
	case permissionReadOnlyConstituent:
		return "Selected constituent is read-only"
	case "schema":
		return "Schema operations require schema permission"
	case "admin":
		return "Admin operations require admin permission"
	case "write":
		return "Write operations require write permission"
	default:
		return "Read operations require read permission"
	}
}

// statementAdmittedKey carries WithStatementAdmitted's executor and callback.
type statementAdmittedKey struct{}

type statementAdmission struct {
	executor *StorageExecutor
	admitted func()
}

// WithStatementAdmitted runs admitted when executor has authorized a
// statement on its own database (the decision Execute and nested execution
// take before running one, authorizeSelectedDatabase) and before that
// statement runs; it can run once per statement. A
// caller that builds an executor for a statement uses it to finish and share
// that executor only once the principal is admitted there. Other executors
// the statement reaches (a USE target, a nested statement) don't run it.
func WithStatementAdmitted(ctx context.Context, executor *StorageExecutor, admitted func()) context.Context {
	if executor == nil || admitted == nil {
		return ctx
	}
	return context.WithValue(ctx, statementAdmittedKey{}, statementAdmission{executor: executor, admitted: admitted})
}

// statementAdmitted runs the WithStatementAdmitted callback bound to e.
func (e *StorageExecutor) statementAdmitted(ctx context.Context) {
	if admission, ok := ctx.Value(statementAdmittedKey{}).(statementAdmission); ok && admission.executor == e {
		admission.admitted()
	}
}

// procedureGrantCheckerKey carries the principal's boosted procedure grants
// (WithProcedureGrantChecker).
type procedureGrantCheckerKey struct{}

// WithProcedureGrantChecker attaches allowsBoosted, which reports whether the
// principal's roles hold EXECUTE BOOSTED PROCEDURE for a procedure: a query
// that needs administrator rights only for the procedure it calls is then
// authorized without them (AuthorizeQuery).
func WithProcedureGrantChecker(ctx context.Context, allowsBoosted func(procedure string) bool) context.Context {
	if allowsBoosted == nil {
		return ctx
	}
	return context.WithValue(ctx, procedureGrantCheckerKey{}, allowsBoosted)
}

// databaseCreatedKey carries what follows the creation of a database by the
// principal (WithDatabaseCreated).
type databaseCreatedKey struct{}

// WithDatabaseCreated attaches created, which opens a new database to the roles
// that get it: the administrator's and the creator's. Every transport attaches
// the server's one owner of that step for its principal. The statement that
// creates a database, plain or composite, runs it before it answers, so it
// neither depends on the transport nor comes after the answer.
func WithDatabaseCreated(ctx context.Context, created func(ctx context.Context, database string) error) context.Context {
	if created == nil {
		return ctx
	}
	return context.WithValue(ctx, databaseCreatedKey{}, created)
}

// createdDatabase is the outcome of a statement that has created a database.
// If the database could not be opened to its roles, it exists and the statement
// fails with an error that says so.
func createdDatabase(ctx context.Context, database string) (*ExecuteResult, error) {
	if created, ok := ctx.Value(databaseCreatedKey{}).(func(context.Context, string) error); ok {
		if err := created(ctx, database); err != nil {
			return nil, nornicerrors.WithStatus(err, "Neo.DatabaseError.General.UnknownError", localization.NewDatabaseGrantFailed(database))
		}
	}
	return &ExecuteResult{Administration: &AdministrationOutcome{CreatedDatabase: database}, Columns: []string{}}, nil
}

// AuthorizeQuery enforces requirements when an entitlement checker is present.
// Top-level and nested execution boundaries both call it so dynamically
// supplied procedure statements cannot bypass transport authorization.
func AuthorizeQuery(ctx context.Context, query string) error {
	hasPermission := contextPermissions(ctx)
	if hasPermission == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	requirements := QueryPermissionRequirements(ctx, query, AcceptedSource)
	// An interrupted structural reader has no complete permission verdict.
	// Never authorize its declined write classification as a read statement.
	if err := ctx.Err(); err != nil {
		return err
	}
	allowsBoosted, _ := ctx.Value(procedureGrantCheckerKey{}).(func(string) bool)
	if missing := MissingPermission(requirements, hasPermission, allowsBoosted); missing != "" {
		return &PermissionDeniedError{Permission: missing}
	}
	return nil
}

// contextPermissions is the principal's permission check the context
// carries (WithDatabasePermissionResolver for the statement's database, else
// WithPermissionChecker), or nil when it carries none (no authorization).
func contextPermissions(ctx context.Context) func(permission string) bool {
	if databaseAuth, ok := ctx.Value(databaseAuthorizationKey{}).(databaseAuthorization); ok {
		return func(permission string) bool {
			return databaseAuth.resolver(databaseAuth.database, permission)
		}
	}
	if checker, _ := ctx.Value(permissionCheckerKey{}).(PermissionChecker); checker != nil {
		return checker
	}
	return nil
}

// principalPermissions is the permission check of the statement's principal,
// for what a principal sees rather than what it may run (dbms.listConnections
// lists other users' connections only to a principal holding admin): the
// transport's resolver (contextPermissions); without one (an embedded
// caller), the signed-in user's roles, resolved as HTTP and Bolt resolve an
// entitlement (auth.PermissionsForRoles, auth.EntitlementsAllow) with no
// stored entitlements, which the executor doesn't have, so the built-in
// roles' defaults decide. The second result marks an injected resolver, not
// the reviewed local role decision. The check is nil when the statement has neither a resolver
// nor a signed-in user: the executor authorizes nothing for that caller.
func principalPermissions(ctx context.Context) (func(permission string) bool, bool) {
	if allows := contextPermissions(ctx); allows != nil {
		return allows, true
	}
	user, signedIn := authenticatedUserFromContext(ctx)
	if !signedIn {
		return nil, false
	}
	entitlements := auth.PermissionsForRoles(user.Roles, nil)
	return func(permission string) bool { return auth.EntitlementsAllow(entitlements, permission) }, false
}

// MissingPermission is the entitlement decision used by statement execution
// (AuthorizeQuery) and non-Cypher consumers: the first
// permission requirements need that allows denies, in Neo4j's order
// (schema, admin, write, read), or "" when allows grants them all. A query
// that needs admin only for procedures that allowsBoosted grants every one
// of boosted needs no admin (AdminGrantedBy).
func MissingPermission(requirements PermissionRequirements, allows func(permission string) bool, allowsBoosted func(procedure string) bool) string {
	if requirements.Admin && !allows("admin") && requirements.AdminGrantedBy(allowsBoosted) {
		requirements.Admin = false
	}
	for _, permission := range []struct {
		name     string
		required bool
	}{
		{name: "schema", required: requirements.Schema},
		{name: "admin", required: requirements.Admin},
		{name: "write", required: requirements.Write},
		{name: "read", required: requirements.Read},
	} {
		if permission.required && !allows(permission.name) {
			return permission.name
		}
	}
	return ""
}

// PrincipalAccess is the one permission resolver for a principal, which
// HTTP and Bolt both build from their stores: whether the principal holds a
// permission on a graph.
type PrincipalAccess struct {
	// GraphAccess resolves a graph name (a database, alias or composite
	// constituent) to the database its data is in, and reports whether the
	// principal may use it; nil allows every graph.
	GraphAccess func(graph string) (database string, allowed bool)
	// DatabaseAccess is the principal's read and write on a database; nil
	// leaves read and write to Entitlement.
	DatabaseAccess func(database string) auth.ResolvedAccess
	// Entitlement reports a global entitlement (schema, admin, and read and
	// write when DatabaseAccess is nil); nil holds every one.
	Entitlement func(permission string) bool
}

// Allows reports whether the principal holds permission on graph: it may use
// the graph, read and write come from its access to the database the graph's
// data is in, and the other permissions from its global entitlements.
func (p PrincipalAccess) Allows(graph, permission string) bool {
	database := graph
	if p.GraphAccess != nil {
		target, allowed := p.GraphAccess(graph)
		if !allowed {
			return false
		}
		database = target
	}
	if permission == "access" {
		return true
	}
	if p.DatabaseAccess != nil && (permission == "read" || permission == "write") {
		access := p.DatabaseAccess(database)
		if permission == "read" {
			return access.Read
		}
		return access.Write
	}
	return p.Entitlement == nil || p.Entitlement(permission)
}

// authorizeDatabase requires permission on database when the context
// carries database-scoped entitlements, so a procedure that names another
// database (gds.graph.drop's dbName) is checked there, not only where the
// statement runs.
func authorizeDatabase(ctx context.Context, database, permission string) error {
	authorization, ok := ctx.Value(databaseAuthorizationKey{}).(databaseAuthorization)
	if !ok {
		return nil
	}
	queryprofile.Callback(ctx, "permission resolver", "")
	if authorization.resolver(database, permission) {
		return nil
	}
	return &PermissionDeniedError{Permission: permission}
}
