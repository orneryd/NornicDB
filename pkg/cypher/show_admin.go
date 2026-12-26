package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// Administration SHOW commands (#718): SHOW DEFAULT / HOME DATABASE,
// SHOW USERS / SHOW CURRENT USER, SHOW TRANSACTIONS / TERMINATE
// TRANSACTIONS, and Neo4j's status codes for the administration commands
// NornicDB doesn't offer. Every listing runs through executeShowWithTail, so
// YIELD / WHERE / RETURN behave as for every SHOW command.

type ctxKeyRequestIdentity struct{}
type ctxKeyRunningTransaction struct{}

// RequestIdentity is what the executor knows about where a statement comes
// from: the connection (SHOW TRANSACTIONS' connectionId, clientAddress and
// protocol), the signed-in user (SHOW CURRENT USER, SHOW TRANSACTIONS'
// username) and the user store SHOW USERS lists. A server builds it once per
// Bolt session or HTTP request and attaches it with WithRequestIdentity, so
// a statement carries one context value for all three.
type RequestIdentity struct {
	Connection ClientConnection
	// User is nil when no one signed in.
	User *AuthenticatedUser
	// Users lists the user store; nil without one, and SHOW USERS then
	// lists the signed-in user only.
	Users func() []UserListing
	// Connections snapshots the transport's accepted connections; nil for embedded callers.
	Connections func() []ConnectionListing
}

// ConnectionListing is an immutable accepted-connection snapshot for dbms.listConnections.
// Transports supply it through RequestIdentity.Connections instead of exposing live sessions.
type ConnectionListing struct {
	ConnectionID  string
	ConnectTime   string
	Connector     string
	Username      string
	UserAgent     string
	ServerAddress string
	ClientAddress string
}

// WithRequestIdentity attaches a request's identity.
func WithRequestIdentity(ctx context.Context, identity *RequestIdentity) context.Context {
	if identity == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyRequestIdentity{}, identity)
}

func requestIdentityFromContext(ctx context.Context) *RequestIdentity {
	identity, _ := ctx.Value(ctxKeyRequestIdentity{}).(*RequestIdentity)
	return identity
}

// AuthenticatedUser is the signed-in user of a request: SHOW CURRENT USER
// lists it, and SHOW TRANSACTIONS reports its name as the username.
type AuthenticatedUser struct {
	Name  string
	Roles []string
}

func authenticatedUserFromContext(ctx context.Context) (AuthenticatedUser, bool) {
	identity := requestIdentityFromContext(ctx)
	if identity == nil || identity.User == nil || strings.TrimSpace(identity.User.Name) == "" {
		return AuthenticatedUser{}, false
	}
	return *identity.User, true
}

// UserListing is one SHOW USERS row.
type UserListing struct {
	Name                   string
	Roles                  []string
	PasswordChangeRequired bool
	Suspended              bool
	HomeDatabase           string
}

// UserListingsFromAuth converts the auth store's users for SHOW USERS; a
// disabled user is suspended.
func UserListingsFromAuth(users []*auth.User) []UserListing {
	listings := make([]UserListing, 0, len(users))
	for _, user := range users {
		if user == nil {
			continue
		}
		roles := make([]string, 0, len(user.Roles))
		for _, role := range user.Roles {
			roles = append(roles, string(role))
		}
		listings = append(listings, UserListing{Name: user.Username, Roles: roles, PasswordChangeRequired: user.PasswordChangeRequired, Suspended: user.Disabled, HomeDatabase: user.HomeDatabase})
	}
	return listings
}

// ClientConnection identifies the connection a statement arrived on, for
// SHOW TRANSACTIONS (connectionId, clientAddress, protocol).
type ClientConnection struct {
	ID       string
	Address  string
	Protocol string
}

func clientConnectionFromContext(ctx context.Context) ClientConnection {
	if identity := requestIdentityFromContext(ctx); identity != nil {
		return identity.Connection
	}
	return ClientConnection{}
}

// showDefaultDatabaseColumns / showHomeDatabaseColumns: SHOW DEFAULT
// DATABASE and SHOW HOME DATABASE list SHOW DATABASES' columns without
// default and home, as in Neo4j 5.26.
var showSingleDatabaseDefaultColumns = []string{"name", "type", "aliases", "access", "address", "role", "writer", "requestedStatus", "currentStatus", "statusMessage", "constituents"}

// executeShowDefaultDatabase lists the default database. NornicDB has no
// per-user home database, so SHOW HOME DATABASE lists the default one too.
func (e *StorageExecutor) executeShowDefaultDatabase(ctx context.Context, cypher string) (*ExecuteResult, error) {
	all, err := e.executeShowDatabases(ctx, cypher)
	if err != nil {
		return nil, err
	}
	defaultColumn := -1
	selected := "default"
	if auth.FineGrainedRequestFromContext(ctx) != nil && startsWithKeywords(ctx, cypher, "SHOW", "HOME DATABASE") {
		selected = "home"
	}
	keep := make([]int, 0, len(all.Columns))
	columns := make([]string, 0, len(all.Columns))
	for i, column := range all.Columns {
		if column == selected {
			defaultColumn = i
		}
		if column != "default" && column != "home" {
			keep = append(keep, i)
			columns = append(columns, column)
		}
	}
	rows := make([][]interface{}, 0, 1)
	for _, row := range all.Rows {
		if defaultColumn < 0 || defaultColumn >= len(row) || row[defaultColumn] != true {
			continue
		}
		projected := make([]interface{}, len(keep))
		for i, source := range keep {
			projected[i] = row[source]
		}
		rows = append(rows, projected)
	}
	return withShowDefaultColumns(&ExecuteResult{Columns: columns, Rows: rows}, showSingleDatabaseDefaultColumns), nil
}

// showUsersColumns is SHOW USERS' column set in Neo4j 5.26 (default and full).
var showUsersColumns = []string{"user", "roles", "passwordChangeRequired", "suspended", "home"}

// executeShowUsers lists the user store (SHOW USERS) or the signed-in user
// (SHOW CURRENT USER), including native home and PUBLIC in FGAC mode.
func (e *StorageExecutor) executeShowUsers(ctx context.Context, cypher string) (*ExecuteResult, error) {
	current, signedIn := authenticatedUserFromContext(ctx)
	currentOnly := startsWithKeywords(ctx, cypher, "SHOW", "CURRENT USER")
	var users []UserListing
	if identity := requestIdentityFromContext(ctx); identity != nil && identity.Users != nil {
		users = identity.Users()
	} else if signedIn {
		users = []UserListing{{Name: current.Name, Roles: current.Roles}}
	}
	request := auth.FineGrainedRequestFromContext(ctx)
	if request != nil && request.Runtime != nil && isShowUsersWithAuth(ctx, cypher) {
		return executeShowFineGrainedUserProviders(ctx, request)
	}
	showTags := request != nil && request.Runtime != nil && cypherVersionFromContext(ctx) == "25" &&
		request.AllowsDBMS("dbms.user.metadata.show", "")
	columns := slices.Clone(showUsersColumns)
	if showTags {
		columns = append(columns, "tags")
	}
	rows := make([][]interface{}, 0, len(users))
	for _, user := range users {
		if currentOnly && (!signedIn || user.Name != current.Name) {
			continue
		}
		roles := append(make([]string, 0, len(user.Roles)), user.Roles...)
		var home any
		if request != nil {
			if currentOnly && request.Runtime != nil {
				roles = request.EffectiveRoles()
			} else {
				roles = append(roles, auth.FineGrainedPublicRole)
			}
			if user.HomeDatabase != "" {
				home = user.HomeDatabase
			}
		}
		sort.Strings(roles)
		row := []any{user.Name, roles, user.PasswordChangeRequired, user.Suspended, home}
		if showTags {
			tags := request.Runtime.UserTags(user.Name)
			if tags == nil {
				tags = []string{}
			}
			row = append(row, tags)
		}
		rows = append(rows, row)
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i][0].(string) < rows[j][0].(string) })
	return withShowDefaultColumns(&ExecuteResult{Columns: columns, Rows: rows}, showUsersColumns), nil
}

func isShowUsersWithAuth(ctx context.Context, text string) bool {
	return startsWithKeywords(ctx, text, "SHOW", "USERS WITH AUTH") ||
		startsWithKeywords(ctx, text, "SHOW", "USER WITH AUTH")
}

func executeShowFineGrainedUserProviders(ctx context.Context, request *auth.FineGrainedRequest) (*ExecuteResult, error) {
	if !request.AllowsDBMS("dbms.user.show", "") {
		return nil, auth.ErrFineGrainedForbidden
	}
	entries, err := request.Runtime.UserProviders(ctx)
	if err != nil {
		return nil, err
	}
	defaults := append(slices.Clone(showUsersColumns), "provider", "auth")
	columns := defaults
	withTags := cypherVersionFromContext(ctx) == "25"
	showTags := withTags && request.AllowsDBMS("dbms.user.metadata.show", "")
	if withTags {
		columns = append(slices.Clone(defaults), "tags")
	}
	result := &ExecuteResult{Columns: columns}
	for _, entry := range entries {
		roles := make([]string, 0, len(entry.User.Roles)+1)
		for _, role := range entry.User.Roles {
			roles = append(roles, string(role))
		}
		roles = append(roles, auth.FineGrainedPublicRole)
		slices.Sort(roles)
		var home, changeRequired any
		if entry.User.HomeDatabase != "" {
			home = entry.User.HomeDatabase
		}
		if entry.HasNative {
			changeRequired = entry.PasswordChangeRequired
		}
		metadata := map[string]any{"id": entry.Subject}
		if entry.Name == "native" {
			metadata = map[string]any{"password": "***", "changeRequired": entry.PasswordChangeRequired}
		}
		row := []any{entry.User.Username, roles, changeRequired, entry.User.Disabled, home, entry.Name, metadata}
		if withTags {
			var tags any
			if showTags {
				tags = append([]string{}, request.Runtime.UserTags(entry.User.Username)...)
			}
			row = append(row, tags)
		}
		result.Rows = append(result.Rows, row)
	}
	return withShowDefaultColumns(result, defaults), nil
}

// unsupportedAdministrationCommandError is Neo4j Community's error for an
// administration command it doesn't offer (SHOW ROLES, SHOW PRIVILEGES,
// SHOW USER … PRIVILEGES); SHOW SERVERS is NotSystemDatabaseError.
func unsupportedAdministrationCommandError(ctx context.Context, cypher string) error {
	code := "Neo.ClientError.Statement.UnsupportedAdministrationCommand"
	if startsWithKeywords(ctx, cypher, "SHOW", "SERVERS") || startsWithKeywords(ctx, cypher, "SHOW", "SERVER") {
		code = "Neo.ClientError.Statement.NotSystemDatabaseError"
	}
	return localizedStatusError(code, "UnsupportedAdministrationCommand",
		localization.CypherAdminUnsupportedAdministrationCommand(strings.TrimSpace(showCommandHead(ctx, cypher))))
}

// runningTransaction is one SHOW TRANSACTIONS row: an explicit transaction
// from BEGIN to COMMIT / ROLLBACK, or an auto-commit statement while it
// runs. TERMINATE TRANSACTIONS marks it terminated and cancels its running
// statement; an explicit transaction's next statement then fails with
// Neo.ClientError.Transaction.Terminated.
//
// Ids are numbers here; the "<database>-transaction-<n>" and "query-<n>"
// strings are built only when SHOW or TERMINATE TRANSACTIONS reads them, so
// a statement registers without formatting any.
type runningTransaction struct {
	number     uint64
	database   string
	username   string
	connection ClientConnection
	started    time.Time
	terminated atomic.Bool
	// timedOut records that the server's transaction timeout, not
	// TERMINATE TRANSACTIONS, terminated the transaction (NOR-284). It is
	// set before terminated.
	timedOut atomic.Bool
	// end is an explicit transaction's end owner (transactionEnd); nil for
	// an auto-commit statement and for a participant.
	end *transactionEnd
	// memory is the running statement's memory estimate, nil while no
	// limit is configured (#1343).
	memory atomic.Pointer[transactionMemoryTracker]

	mu           sync.Mutex
	query        string
	queryNumber  uint64 // 0 while no statement runs
	queryStarted time.Time
	statement    *statementContext // the running statement, cancelled by TERMINATE
}

// id is the transaction's Neo4j id, <database>-transaction-<n>.
func (tx *runningTransaction) id() string {
	return tx.database + "-transaction-" + strconv.FormatUint(tx.number, 10)
}

type runningTransactionRegistry struct {
	mu       sync.RWMutex
	byNumber map[uint64]*runningTransaction
	nextTx   atomic.Uint64
	nextQry  atomic.Uint64
	// owners maps each listed local participant to its owner: the running
	// entry of the composite transaction it is part of (withLocalParticipant,
	// NOR-284). End requests on the participant go to the owner, and the
	// owner's termination is the participant's. Kept here, not in the
	// entry, so an auto-commit statement's entry doesn't grow.
	owners map[*runningTransaction]*runningTransaction
}

// runningTransactions is the process's registry: SHOW TRANSACTIONS lists
// the transactions of every session and protocol, as in Neo4j.
var runningTransactions = &runningTransactionRegistry{byNumber: make(map[uint64]*runningTransaction)}

func (r *runningTransactionRegistry) begin(ctx context.Context, database string) *runningTransaction {
	tx := &runningTransaction{}
	r.register(ctx, tx, database, time.Now())
	return tx
}

// register fills in tx - a new transaction on database, run by ctx's
// connection and user - and lists it.
func (r *runningTransactionRegistry) register(ctx context.Context, tx *runningTransaction, database string, started time.Time) {
	if database == "" {
		database = "nornic"
	}
	tx.number = r.nextTx.Add(1)
	tx.database = database
	tx.connection = clientConnectionFromContext(ctx)
	tx.started = started
	if user, ok := authenticatedUserFromContext(ctx); ok {
		tx.username = user.Name
	}
	r.mu.Lock()
	r.byNumber[tx.number] = tx
	r.mu.Unlock()
}

// setOwner records owner (nil: none) as the owner of tx, a local
// participant, before tx is listed: an end request can find tx only with
// its owner.
func (r *runningTransactionRegistry) setOwner(tx, owner *runningTransaction) {
	if owner == nil {
		return
	}
	r.mu.Lock()
	if r.owners == nil {
		r.owners = make(map[*runningTransaction]*runningTransaction)
	}
	r.owners[tx] = owner
	r.mu.Unlock()
}

func (r *runningTransactionRegistry) end(tx *runningTransaction) {
	if tx == nil {
		return
	}
	tx.stopIdleTimeout()
	tx.releaseMemory()
	r.mu.Lock()
	delete(r.byNumber, tx.number)
	if tx.end == nil && r.owners != nil {
		delete(r.owners, tx) // a participant's owner
	}
	r.mu.Unlock()
}

// terminationOf is the entry whose termination is tx's: its owner for a
// local participant, else tx.
func (r *runningTransactionRegistry) terminationOf(tx *runningTransaction) *runningTransaction {
	r.mu.RLock()
	owner := r.owners[tx]
	r.mu.RUnlock()
	if owner != nil {
		return owner
	}
	return tx
}

func (tx *runningTransaction) releaseMemory() {
	if tx == nil {
		return
	}
	if tracker := tx.memory.Swap(nil); tracker != nil {
		tracker.end()
		transactionMemoryTrackers.Put(tracker)
	}
}

// startQuery records the statement tx runs, started at started; TERMINATE
// cancels it.
func (tx *runningTransaction) startQuery(query string, statement *statementContext, started time.Time) {
	tx.mu.Lock()
	tx.query = query
	tx.queryNumber = runningTransactions.nextQry.Add(1)
	tx.queryStarted = started
	tx.statement = statement
	tx.mu.Unlock()
	if tx.terminated.Load() {
		statement.cancel(context.Canceled)
	}
}

// runningStatementText is the statement that ctx belongs to, as the client sent
// it; "" when none is registered.
func runningStatementText(ctx context.Context) string {
	tx, _ := ctx.Value(ctxKeyRunningTransaction{}).(*runningTransaction)
	if tx == nil {
		return ""
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.query
}

func (tx *runningTransaction) endQuery() {
	tx.mu.Lock()
	tx.query, tx.queryNumber, tx.statement = "", 0, nil
	tx.mu.Unlock()
}

func (r *runningTransactionRegistry) snapshot() []*runningTransaction {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*runningTransaction, 0, len(r.byNumber))
	for _, tx := range r.byNumber {
		out = append(out, tx)
	}
	return out
}

// terminate terminates the transaction with id, a checked
// <database>-transaction-<n> (terminateTransactionID), for the TERMINATE
// TRANSACTIONS statement running with ctx.
func (r *runningTransactionRegistry) terminate(ctx context.Context, id string) (*runningTransaction, bool) {
	separator := strings.LastIndex(id, "-transaction-")
	if separator < 0 {
		return nil, false
	}
	number, err := strconv.ParseUint(id[separator+len("-transaction-"):], 10, 64)
	if err != nil {
		return nil, false
	}
	r.mu.RLock()
	tx, ok := r.byNumber[number]
	if !ok || !strings.EqualFold(tx.database, id[:separator]) {
		r.mu.RUnlock()
		return nil, false
	}
	// A participant is never an end owner: the request goes to its owner,
	// whose end reaches the participant through the failure rule (NOR-284).
	target := tx
	if owner := r.owners[tx]; owner != nil {
		target = owner
	}
	if !fineGrainedTransactionAccess(ctx, target, "database.transaction.terminate") {
		r.mu.RUnlock()
		return nil, false
	}
	target.mu.Lock()
	claimed := target.markTerminatedLocked(false)
	statement := target.statement
	target.mu.Unlock()
	r.mu.RUnlock()
	if statement != nil {
		statement.cancel(context.Canceled)
	}
	// An idle explicit transaction has no statement to notice: it is ended
	// here, so its keys and write admission are free when TERMINATE returns
	// (NOR-284).
	if claimed {
		target.endIdle(context.WithoutCancel(ctx))
	}
	return tx, true
}

// transactionTerminatedCode is Neo4j's status for a statement of a
// terminated transaction.
const transactionTerminatedCode = "Neo.ClientError.Transaction.Terminated"

// transactionTerminatedError is Neo4j's error for a statement of a
// terminated transaction.
func transactionTerminatedError() error {
	return localizedStatusError(transactionTerminatedCode, "Terminated",
		localization.CypherAdminTransactionTerminated())
}

// runningStatement is a registered statement: done ends it (and the
// auto-commit transaction it is). The zero value's done does nothing.
type runningStatement struct {
	tx         *runningTransaction
	statement  *statementContext
	autoCommit bool
	// memory is a nested execution's memory scope, and memoryMark its use
	// when the execution started: done gives back what it took (#1343).
	memory     *memoryScope
	memoryMark int64
}

func (s runningStatement) done() bool {
	if s.tx == nil {
		s.memory.releaseSince(s.memoryMark)
		return false
	}
	if tracker := s.tx.memory.Load(); tracker != nil {
		if s.autoCommit {
			tracker.end()
			s.tx.memory.Store(nil)
			transactionMemoryTrackers.Put(tracker)
		} else {
			tracker.mu.Lock()
			tracker.statement = nil
			tracker.mu.Unlock()
			tracker.retireStatementLists()
		}
	}
	// Serialize final statement retirement with successful TERMINATE lookup.
	// Once retired, a later termination belongs to the next statement.
	runningTransactions.mu.Lock()
	if s.autoCommit {
		delete(runningTransactions.byNumber, s.tx.number)
	} else {
		s.tx.endQuery()
	}
	terminated := s.tx.terminated.Load()
	runningTransactions.mu.Unlock()
	s.statement.cancel(context.Canceled)
	return terminated
}

// statementContext is a running statement's context: TERMINATE and the
// statement's end cancel it, and its value for ctxKeyRunningTransaction is
// the statement's transaction. It is its own cancellable context rather than
// a context.WithCancel (a context and a closure per statement): Done's
// channel is made only when something waits on it, and the parent's
// cancellation reaches it through context.AfterFunc from then on; Err reads
// the parent directly. An auto-commit statement's transaction lives in the
// same allocation (autoCommitStatementContext), so registering a statement
// is one allocation.
type statementContext struct {
	parent context.Context
	tx     *runningTransaction

	// failure is the statement's expression-failure slot, visible to
	// Value once withExpressionFailureSlot activates it (the point where
	// Execute starts collecting expression errors), so a statement needs
	// no allocation of its own for it.
	failure       expressionFailure
	failureActive atomic.Bool

	mu   sync.Mutex
	done chan struct{} // made by Done
	err  error         // set by cancel
	stop func() bool   // releases the AfterFunc on parent
}

func (c *statementContext) Deadline() (time.Time, bool) { return c.parent.Deadline() }

func (c *statementContext) Value(key any) any {
	switch key.(type) {
	case ctxKeyRunningTransaction:
		return c.tx
	case statementContextKey:
		return c
	case expressionFailureKey:
		if c.failureActive.Load() {
			return &c.failure
		}
	case memoryScopeKey:
		if c.tx != nil {
			if tracker := c.tx.memory.Load(); tracker != nil {
				return &tracker.root
			}
		}
		return nil
	}
	return c.parent.Value(key)
}

// statementContextKey finds the running statement's statementContext.
type statementContextKey struct{}

// Err is the statement's cancellation, or the parent's (which then cancels
// the statement, so Done is closed whenever Err is not nil).
func (c *statementContext) Err() error {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if err := c.parent.Err(); err != nil {
		c.cancel(err)
		return err
	}
	return nil
}

func (c *statementContext) Done() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done == nil {
		c.done = make(chan struct{})
		if c.err != nil {
			close(c.done)
		} else if c.parent.Done() != nil {
			parent := c.parent
			c.stop = context.AfterFunc(parent, func() { c.cancel(parent.Err()) })
		}
	}
	return c.done
}

// cancel cancels the statement with err; the first cancellation wins.
func (c *statementContext) cancel(err error) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	// A caller whose context was already canceled owns the first cause even
	// when the memory tracker reaches this checkpoint a moment later.
	if parentErr := c.parent.Err(); parentErr != nil {
		err = parentErr
	}
	c.err = err
	if c.done != nil {
		close(c.done)
	}
	stop := c.stop
	c.stop = nil
	c.mu.Unlock()
	if stop != nil {
		stop()
	}
}

type autoCommitStatementContext struct {
	statementContext
	transaction runningTransaction
}

// withRunningStatement registers the statement ctx runs: in the explicit
// transaction when one is open, otherwise as its own auto-commit
// transaction. The returned context is cancelled by TERMINATE; done
// unregisters. A statement nested in another (subquery re-execution) is
// part of the outer one.
func (e *StorageExecutor) withRunningStatement(ctx context.Context, query string) (context.Context, runningStatement, error) {
	if ctx.Value(ctxKeyRunningTransaction{}) != nil {
		// A nested execution's memory goes back when it ends; what its
		// caller keeps of its result counts where the caller keeps it.
		if scope := memoryScopeFromContext(ctx); scope != nil {
			return ctx, runningStatement{memory: scope, memoryMark: scope.mark()}, nil
		}
		return ctx, runningStatement{}, nil
	}
	if e.txContext != nil && e.txContext.active && e.txContext.running != nil {
		tx := e.txContext.running
		if tx.terminated.Load() {
			return ctx, runningStatement{}, tx.terminationError()
		}
		statement := &statementContext{parent: ctx, tx: tx}
		e.beginTransactionMemory(tx, statement)
		tx.startQuery(query, statement, time.Now())
		return statement, runningStatement{tx: tx, statement: statement}, nil
	}
	statement := &autoCommitStatementContext{statementContext: statementContext{parent: ctx}}
	tx := &statement.transaction
	statement.tx = tx
	// An auto-commit transaction and its statement start together: one
	// clock reading for both.
	started := time.Now()
	runningTransactions.register(ctx, tx, e.databaseName(), started)
	e.beginTransactionMemory(tx, &statement.statementContext)
	tx.startQuery(query, &statement.statementContext, started)
	return &statement.statementContext, runningStatement{tx: tx, statement: &statement.statementContext, autoCommit: true}, nil
}

// showTransactionsColumns is SHOW TRANSACTIONS' full column set in Neo4j
// 5.26's order; showTransactionsDefaultColumns its default set.
var (
	showTransactionsColumns        = []string{"database", "transactionId", "currentQueryId", "outerTransactionId", "connectionId", "clientAddress", "username", "metaData", "currentQuery", "parameters", "planner", "runtime", "indexes", "startTime", "currentQueryStartTime", "protocol", "requestUri", "status", "currentQueryStatus", "statusDetails", "resourceInformation", "activeLockCount", "currentQueryActiveLockCount", "elapsedTime", "cpuTime", "waitTime", "idleTime", "currentQueryElapsedTime", "currentQueryCpuTime", "currentQueryWaitTime", "currentQueryIdleTime", "currentQueryAllocatedBytes", "allocatedDirectBytes", "estimatedUsedHeapMemory", "pageHits", "pageFaults", "currentQueryPageHits", "currentQueryPageFaults", "initializationStackTrace"}
	showTransactionsDefaultColumns = []string{"database", "transactionId", "currentQueryId", "connectionId", "clientAddress", "username", "currentQuery", "startTime", "status", "elapsedTime"}
)

// undefinedVariableError is Neo4j's SyntaxError "Variable `x` not defined"
// for an expression that couldn't be evaluated and starts with a name that
// isn't a function call (x, x.y, x + 1); undefined is false for an
// expression that starts with anything else (a function call, a literal).
func undefinedVariableError(expression string) (err error, undefined bool) {
	expression = strings.TrimSpace(expression)
	name, isName := cyphertext.ScanIdentifier(expression, 0)
	if !isName {
		return nil, false
	}
	if rest := strings.TrimSpace(expression[name.End:]); rest != "" && rest[0] == '(' {
		return nil, false
	}
	return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UndefinedVariable",
		localization.CypherAdminVariableNotDefined(name.Value)), true
}

// transactionIDFilter reads the transaction ids after SHOW / TERMINATE
// TRANSACTION[S]: a string, a list of strings, or a parameter holding
// either. ok is false when there is no id expression. In a Cypher 25
// statement a null id, alone or in the list, is an id no transaction has
// (Neo4j 2026.09: SHOW lists nothing for it, TERMINATE reports it not
// found); ids holds it as nil. A Cypher 5 statement keeps Neo4j 5.26's
// TypeError.
func (e *StorageExecutor) transactionIDFilter(ctx context.Context, head, command string) ([]interface{}, bool, error) {
	rest := strings.TrimSpace(head)
	if startsWithKeywordFold(rest, command) {
		rest = strings.TrimSpace(rest[len(command):])
	}
	for _, noun := range []string{"TRANSACTIONS", "TRANSACTION"} {
		if startsWithKeywordFold(rest, noun) {
			rest = strings.TrimSpace(rest[len(noun):])
			break
		}
	}
	if rest == "" {
		return nil, false, nil
	}
	value, ok := e.evaluateRowExpressionWithContext(ctx, rest, e.parameterRow(ctx))
	if !ok {
		// Neo4j names the undefined variable an expression starts with, or
		// the input that isn't an expression.
		if err, undefined := undefinedVariableError(rest); undefined {
			return nil, true, err
		}
		message := localization.CypherAdminShowTransactionsInvalidInput(rest[:1])
		if command == "TERMINATE" {
			message = localization.CypherAdminTerminateTransactionsInvalidInput(rest[:1])
		}
		return nil, true, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", message)
	}
	// Neo4j 5.26: a string or a list of strings; an empty list is no filter;
	// anything else, null included, is a TypeError naming the value.
	cypher25 := cypherVersionFromContext(ctx) == "25"
	if id, isString := value.(string); isString || value == nil && cypher25 {
		if isString {
			return []interface{}{id}, true, nil
		}
		return []interface{}{nil}, true, nil
	}
	items, isList := cypherListValue(value)
	if !isList {
		return nil, true, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
			localization.CypherAdminTransactionIDsType(neo4jValueRepr(value)))
	}
	if len(items) == 0 {
		return nil, false, nil
	}
	ids := make([]interface{}, 0, len(items))
	for _, item := range items {
		if item == nil && cypher25 {
			ids = append(ids, nil)
			continue
		}
		id, isString := item.(string)
		if !isString {
			return nil, true, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
				localization.CypherAdminTransactionIDType(neo4jValueRepr(item)))
		}
		ids = append(ids, id)
	}
	return ids, true, nil
}

// parameterRow is a row holding the statement's parameters as $name.
func (e *StorageExecutor) parameterRow(ctx context.Context) pipelineRow {
	params := getParamsFromContext(ctx)
	row := make(pipelineRow, len(params))
	bindParameterRow(ctx, row)
	return row
}

// executeShowTransactions lists the running transactions. A Cypher 25
// statement also has Neo4j 2026.09's currentQueryProgress column (null:
// NornicDB has no running update counters).
func (e *StorageExecutor) executeShowTransactions(ctx context.Context, cypher string) (*ExecuteResult, error) {
	ids, filtered, err := e.transactionIDFilter(ctx, cypher, "SHOW")
	if err != nil {
		return nil, err
	}
	cypher25 := cypherVersionFromContext(ctx) == "25"
	wanted := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if text, isString := id.(string); isString {
			wanted[text] = struct{}{}
		}
	}
	now := time.Now()
	transactions := runningTransactions.snapshot()
	sort.Slice(transactions, func(i, j int) bool { return transactions[i].started.Before(transactions[j].started) })
	rows := make([][]interface{}, 0, len(transactions))
	for _, tx := range transactions {
		if !fineGrainedTransactionAccess(ctx, tx, "database.transaction.show") {
			continue
		}
		id := tx.id()
		if _, ok := wanted[id]; filtered && !ok {
			continue
		}
		tx.mu.Lock()
		query, queryNumber, queryStarted := tx.query, tx.queryNumber, tx.queryStarted
		tx.mu.Unlock()
		status := "Running"
		termination := runningTransactions.terminationOf(tx) // a participant's is its owner's
		if termination.terminated.Load() {
			status = "Terminated with reason: Transaction terminated."
			if termination.timedOut.Load() {
				status = "Terminated with reason: Transaction timed out."
			}
		}
		var currentQueryID, currentQueryStart, currentQueryElapsed interface{}
		currentQueryStatus := "idle"
		if queryNumber != 0 {
			currentQueryID = "query-" + strconv.FormatUint(queryNumber, 10)
			currentQueryStart = queryStarted.UTC().Format("2006-01-02T15:04:05.000Z")
			currentQueryElapsed = durationFromGo(now.Sub(queryStarted))
			currentQueryStatus = "running"
		} else {
			currentQueryID = ""
		}
		row := make([]interface{}, len(showTransactionsColumns))
		for i, column := range showTransactionsColumns {
			switch column {
			case "database":
				row[i] = tx.database
			case "transactionId":
				row[i] = id
			case "currentQueryId":
				row[i] = currentQueryID
			case "outerTransactionId":
				row[i] = ""
			case "connectionId":
				row[i] = tx.connection.ID
			case "clientAddress":
				row[i] = tx.connection.Address
			case "username":
				row[i] = tx.username
			case "metaData":
				row[i] = map[string]interface{}{}
			case "currentQuery":
				row[i] = query
			case "startTime":
				row[i] = tx.started.UTC().Format("2006-01-02T15:04:05.000Z")
			case "currentQueryStartTime":
				row[i] = currentQueryStart
			case "protocol":
				row[i] = tx.connection.Protocol
			case "status":
				row[i] = status
			case "currentQueryStatus":
				row[i] = currentQueryStatus
			case "statusDetails":
				row[i] = ""
			case "elapsedTime":
				row[i] = durationFromGo(now.Sub(tx.started))
			case "currentQueryElapsedTime":
				row[i] = currentQueryElapsed
			case "estimatedUsedHeapMemory":
				// The statement's estimate while a memory limit is
				// configured (#1343); unknown (null) otherwise.
				if tracker := tx.memory.Load(); tracker != nil {
					row[i] = tracker.used.Load()
				}
			}
		}
		if cypher25 {
			// currentQueryProgress: the running query's update counters.
			// NornicDB doesn't count a query's updates before it ends, so
			// the value is unknown (null), never invented zeros.
			row = append(row, nil)
		}
		rows = append(rows, row)
	}
	return showTransactionResult(cypher25).listing(rows), nil
}

// executeTerminateTransactions terminates the named transactions: one row
// per id with its username and "Transaction terminated." or "Transaction
// not found.", as in Neo4j.
func (e *StorageExecutor) executeTerminateTransactions(ctx context.Context, cypher string) (*ExecuteResult, error) {
	ids, filtered, err := e.transactionIDFilter(ctx, cypher, "TERMINATE")
	if err != nil {
		return nil, err
	}
	if !filtered {
		return nil, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidTransactionID",
			localization.CypherAdminTerminateTransactionsIDRequired())
	}
	for index, id := range ids {
		text, isString := id.(string)
		if !isString {
			continue // a Cypher 25 null id
		}
		normalized, err := terminateTransactionID(text)
		if err != nil {
			return nil, err
		}
		ids[index] = normalized
	}
	rows := make([][]interface{}, 0, len(ids))
	for _, id := range ids {
		text, isString := id.(string)
		if !isString {
			rows = append(rows, []interface{}{nil, nil, "Transaction not found."})
			continue
		}
		tx, found := runningTransactions.terminate(ctx, text)
		if !found {
			rows = append(rows, []interface{}{id, nil, "Transaction not found."})
			continue
		}
		publishStatementChange(ctx, audit.AdministrationChange)
		rows = append(rows, []interface{}{id, tx.username, "Transaction terminated."})
	}
	return &ExecuteResult{Columns: []string{"transactionId", "username", "message"}, Rows: rows}, nil
}

// terminateTransactionID checks a TERMINATE TRANSACTIONS id as Neo4j does:
// it must read <databasename>-transaction-<number>, with a database name of
// 3 to 63 characters, and the name is compared lower-cased. SHOW
// TRANSACTIONS doesn't check its ids.
func terminateTransactionID(id string) (string, error) {
	separator := strings.LastIndex(id, "-transaction-")
	if separator < 0 {
		return "", invalidTransactionIDError(localization.CypherAdminTransactionIDUnparseable())
	}
	database, number := id[:separator], id[separator+len("-transaction-"):]
	if _, err := strconv.ParseUint(number, 10, 64); err != nil {
		return "", invalidTransactionIDError(localization.CypherAdminTransactionIDUnparseable())
	}
	if length := len(database); length < 3 || length > 63 {
		return "", invalidTransactionIDError(localization.CypherAdminTransactionIDDatabaseNameLength())
	}
	return lowerASCII(database) + "-transaction-" + number, nil
}

// invalidTransactionIDError is Neo4j's error for a malformed transaction id.
func invalidTransactionIDError(message localization.Message) error {
	return localizedStatusError("Neo.ClientError.General.InvalidArguments", "InvalidTransactionID", message)
}

// durationFromGo is a Cypher duration of d.
func durationFromGo(d time.Duration) *CypherDuration {
	seconds := int64(d / time.Second)
	return &CypherDuration{Seconds: seconds, Nanos: int64(d % time.Second)}
}

func fineGrainedTransactionAccess(ctx context.Context, transaction *runningTransaction, action string) bool {
	request := auth.FineGrainedRequestFromContext(ctx)
	if request == nil {
		return true
	}
	if identity := requestIdentityFromContext(ctx); identity != nil && identity.User != nil && identity.User.Name == transaction.username {
		return true
	}
	return request.AllowsDatabase(action, transaction.database, transaction.username)
}
