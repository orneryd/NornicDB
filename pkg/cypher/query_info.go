// Package cypher - Query analysis and AST capture.
package cypher

import (
	"context"
	stderrors "errors"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/prometheus/client_golang/prometheus"
)

// QueryInfo contains analyzed metadata extracted during query parsing.
// This is populated once and cached to avoid repeated string parsing.
type QueryInfo struct {
	// Query type flags - set during analysis
	HasMatch         bool
	HasOptionalMatch bool
	HasCreate        bool
	HasMerge         bool
	HasDelete        bool
	HasDetachDelete  bool
	HasSet           bool
	HasRemove        bool
	HasReturn        bool
	HasWith          bool
	HasUnwind        bool
	HasCall          bool
	HasExplain       bool
	HasProfile       bool
	HasShow          bool
	HasSchema        bool
	HasUnion         bool
	HasForeach       bool
	HasLoadCSV       bool
	HasShortestPath  bool
	HasOrderBy       bool
	HasLimit         bool
	HasSkip          bool
	HasAggregation   bool // COUNT, SUM, AVG, etc. (cached with conservative TTL)

	// First clause type for routing
	FirstClause ClauseType

	// Derived properties
	IsSchemaQuery   bool
	IsCompoundQuery bool

	// Labels mentioned (for cache invalidation)
	Labels []string

	// Relationship types mentioned
	RelationshipTypes []string

	// The parsed AST clauses (if full parsing done)
	Clauses []Clause

	// Original query (normalized)
	NormalizedQuery string

	// Compiled by the determinism owner with this cached analysis. A registry
	// replacement refreshes it; ordinary hits only evaluate actual bindings.
	cachePolicy atomic.Pointer[executionDeterminismPolicy]

	// readShape reports that the statement's text returns graph or
	// introspection rows (MATCH, RETURN, a CALL db.* introspection procedure
	// or SHOW). With the statement-effect owner's answer it gates the
	// read-only optimization; it never decides whether the statement writes.
	readShape bool

	// effect caches the statement-effect owner's answer
	// (readStatementExecutionContract) for the procedure registry generation
	// it was read at. Analyze refreshes it before it returns an analysis, so
	// every Writes and ReadOnly read carries a current answer. Only
	// refreshStatementEffect writes it; readers load the pointer once.
	effect atomic.Pointer[queryStatementEffect]

	// Structured AST (lazily built, cached)
	// Use GetAST() to access - builds on first call
	ast      *AST
	astBuilt bool
	rawQuery string
	astMu    sync.RWMutex
}

// queryStatementEffect is the statement-effect owner's answer for one analysis
// at one procedure registry generation. It is immutable once stored.
type queryStatementEffect struct {
	generation uint64
	effect     statementEffect
	nodeImages ProcedureNodeImages
	functions  cypherantlr.StatementEffects // Retained sites; plugin binding remains live.
}

// ClauseType represents the type of a Cypher clause
type ClauseType int

const (
	ClauseUnknown ClauseType = iota
	ClauseMatch
	ClauseCreate
	ClauseMerge
	ClauseDelete
	ClauseSet
	ClauseRemove
	ClauseReturn
	ClauseWith
	ClauseUnwind
	ClauseCall
	ClauseForeach
	ClauseLoadCSV
	ClauseShow
	ClauseDrop
	ClauseOptionalMatch
)

// QueryAnalyzer extracts query metadata with caching.
type QueryAnalyzer struct {
	cache   map[string]*QueryInfo
	raw     map[string]*QueryInfo
	cacheMu sync.RWMutex
	maxSize int
	hits    prometheus.Counter
	misses  prometheus.Counter
	size    prometheus.Gauge
}

// NewQueryAnalyzer creates a new query analyzer with cache.
func NewQueryAnalyzer(maxSize int) *QueryAnalyzer {
	if maxSize <= 0 {
		maxSize = 1000
	}
	return &QueryAnalyzer{
		cache:   make(map[string]*QueryInfo),
		raw:     make(map[string]*QueryInfo),
		maxSize: maxSize,
	}
}

// SetCypherMetrics observes the statement-analysis cache used by live query
// execution. The bound counter handles avoid a label lookup on every hit.
func (a *QueryAnalyzer) SetCypherMetrics(m *observability.CypherMetrics) {
	a.cacheMu.Lock()
	defer a.cacheMu.Unlock()
	if m == nil {
		a.hits, a.misses, a.size = nil, nil, nil
		return
	}
	a.hits = m.PlannerCacheHits.WithLabelValues()
	a.misses = m.PlannerCacheMisses.WithLabelValues()
	a.size = m.PlannerCacheSize
	a.size.Set(float64(len(a.cache)))
}

// Analyze extracts query information, using cache when available. Every
// returned analysis carries the statement-effect owner's answer; a procedure
// registry change refreshes the cached answer instead of re-reading it on
// every hit, and a cancellation while computing one is returned.
func (a *QueryAnalyzer) Analyze(ctx context.Context, cypher string) (*QueryInfo, error) {
	// Fast path: exact query text cache hit avoids normalization cost on hot loops.
	a.cacheMu.RLock()
	if info, ok := a.raw[cypher]; ok {
		hits := a.hits
		a.cacheMu.RUnlock()
		if err := info.refreshStatementEffect(ctx, cypher); err != nil {
			return nil, err
		}
		if hits != nil {
			hits.Inc()
		}
		return info, nil
	}
	a.cacheMu.RUnlock()

	// The analysis and its cache key read the canonical text, so comments
	// and spacing don't change it whatever the normalization setting
	// (classificationText).
	text := classificationText(ctx, cypher)
	normalized := normalizeQuery(text)

	// Check cache
	a.cacheMu.RLock()
	if info, ok := a.cache[normalized]; ok {
		hits := a.hits
		a.cacheMu.RUnlock()
		if err := info.refreshStatementEffect(ctx, text); err != nil {
			return nil, err
		}
		if hits != nil {
			hits.Inc()
		}
		return info, nil
	}
	a.cacheMu.RUnlock()

	// Analyze query
	info := analyzeQuery(text)
	info.NormalizedQuery = normalized
	if err := info.refreshStatementEffect(ctx, text); err != nil {
		return nil, err
	}
	if info.ReadOnly() {
		info.cachePolicy.Store(cachedExecutionPolicy(ctx, text))
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Cache result
	a.cacheMu.Lock()
	// Simple eviction if at capacity
	if len(a.cache) >= a.maxSize {
		// Delete oldest (first found - not true LRU but simple and fast)
		for k := range a.cache {
			delete(a.cache, k)
			break
		}
	}
	if len(a.raw) >= a.maxSize {
		for k := range a.raw {
			delete(a.raw, k)
			break
		}
	}
	a.cache[normalized] = info
	a.raw[cypher] = info
	if a.size != nil {
		a.size.Set(float64(len(a.cache)))
	}
	misses := a.misses
	a.cacheMu.Unlock()
	if misses != nil {
		misses.Inc()
	}

	return info, nil
}

// refreshStatementEffect reads the statement-effect owner when the procedure
// registry changed since the cached answer, so a registered WRITE procedure is
// a write on this path as on every other. The generation is read before the
// owner, so a registration that races this read leaves a stale mark the next
// access refreshes rather than a fresh one over an older answer. Text the owner
// cannot read has an unknown effect, which counts as a write for optimizations;
// its syntax diagnostic belongs to admission, not here. A cancellation while
// computing a new effect is returned.
func (info *QueryInfo) refreshStatementEffect(ctx context.Context, text string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ensureBuiltInProceduresRegistered()
	// +1 keeps a never-read effect (zero value) from matching generation 0.
	generation := globalProcedureRegistry.generation.Load() + 1
	if current := info.effect.Load(); current != nil && current.generation == generation {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	effect := queryStatementEffect{generation: generation, effect: statementEffectWrite}
	if contract, err := readStatementExecutionContract(ctx, text); err == nil {
		// An unresolvable procedure keeps its effect unknown, which stays a
		// write here: no optimization may treat it as read-only.
		effect.effect = contract.effect()
		effect.nodeImages = contract.nodeImages
		effect.functions = contract.functions
	} else if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	info.effect.Store(&effect)
	return nil
}

// Writes reports the statement-effect owner's answer: the statement changes
// state through the grammar's updating clauses, a registered WRITE procedure,
// ordinary schema DDL or a catalog/administration mutation. An analysis whose effect was
// never read counts as a write, so no optimization treats unknown text as a
// read.
func (info *QueryInfo) Writes() bool {
	effect := info.effect.Load()
	return effect == nil || effect.effect != statementEffectRead
}

// runtimeEffect reports the statement-effect owner's runtime answer: the
// statement runs text supplied at execution time and fixes no write of its own,
// so only the statements it resolved can establish that it wrote. A never-read
// effect is unknown and is never a resolved runtime read.
func (info *QueryInfo) runtimeEffect() bool {
	effect := info.effect.Load()
	return effect != nil && effect.effect == statementEffectRuntime
}

// readResult reports the row-returning, non-schema shape of an analysis. It
// says nothing about effects: each read-only optimization decides separately
// whether it needs the statement-effect owner's proof or resolves the bound
// execution policy instead.
func (info *QueryInfo) readResult() bool {
	return info.readShape && !info.HasSchema
}

// ReadOnly reports a statement that changes nothing and returns rows, so the
// read-only optimizations (result caching, streaming, vector-free node reads)
// may serve it.
func (info *QueryInfo) ReadOnly() bool {
	return !info.Writes() && info.readResult()
}

// ClearCache clears the analysis cache.
func (a *QueryAnalyzer) ClearCache() {
	a.cacheMu.Lock()
	a.cache = make(map[string]*QueryInfo)
	a.raw = make(map[string]*QueryInfo)
	if a.size != nil {
		a.size.Set(0)
	}
	a.cacheMu.Unlock()
}

// CacheSize returns current cache size.
func (a *QueryAnalyzer) CacheSize() int {
	a.cacheMu.RLock()
	defer a.cacheMu.RUnlock()
	return len(a.cache)
}

// GetAST returns the structured AST for the query.
// The AST is lazily built on first call and cached for subsequent calls.
// This is useful for LLM features that need structured query representation.
//
// The statement-effect owner is refreshed first so the AST and Writes carry
// one answer, and a cached analysis keeps the answer it already resolved
// instead of resolving the effect again. When a registry change turns the
// statement from a read into a write, GetAST publishes a new AST for the
// current answer and leaves the AST a caller may still hold untouched. An
// unchanged warm AST is returned as the same pointer without another
// allocation.
func (info *QueryInfo) GetAST(ctx context.Context) (*AST, error) {
	if err := info.refreshStatementEffect(ctx, info.rawQuery); err != nil {
		return nil, err
	}
	readOnly := !info.Writes()

	// Fast path: a built AST whose effect answer still holds.
	info.astMu.RLock()
	if info.astBuilt {
		if ast := info.ast; ast.IsReadOnly == readOnly {
			info.astMu.RUnlock()
			return ast, nil
		}
	}
	info.astMu.RUnlock()

	info.astMu.Lock()
	defer info.astMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if info.astBuilt {
		if info.ast.IsReadOnly == readOnly {
			return info.ast, nil
		}
		// Publish the refreshed effect without mutating an AST a caller may
		// still hold.
		refreshed := *info.ast
		refreshed.IsReadOnly = readOnly
		info.ast = &refreshed
		return info.ast, nil
	}

	source := cyphertext.NewSource(ctx, info.rawQuery, cyphertext.AcceptedSource)
	if source.Err != nil {
		return nil, source.Err
	}
	ast, err := NewASTBuilder().build(ctx, source, readOnly)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info.ast = ast
	info.astBuilt = true

	return info.ast, nil
}

// HasAST returns true if the AST has already been built.
func (info *QueryInfo) HasAST() bool {
	info.astMu.RLock()
	defer info.astMu.RUnlock()
	return info.astBuilt
}

// analyzeQuery performs the actual query analysis.
//
// SECURITY CONSIDERATIONS:
// This analyzer uses simple keyword detection for performance. It may produce
// FALSE POSITIVES (marking read-only queries as writes) but NOT false negatives.
// False positives can occur when keywords appear in:
//   - Property names: n.delete, n.create
//   - String literals: WHERE n.name = 'DELETE'
//   - Comments: // DELETE this later
//
// This is intentionally conservative - it's safe to treat a read as a write
// (performance penalty) but dangerous to treat a write as a read (stale data).
//
// The analyzer is used ONLY for caching optimization, NOT for access control.
// Actual query execution validates syntax and permissions independently.
func analyzeQuery(cypher string) *QueryInfo {
	info := &QueryInfo{
		rawQuery: cypher, // Store for lazy AST building
	}
	upper := upperASCII(cypher)

	// Detect clause types using keyword search
	// This is O(n) per keyword but very fast for typical query lengths

	// Match clauses
	info.HasMatch = containsKeyword(upper, "MATCH")
	info.HasOptionalMatch = containsKeyword(upper, "OPTIONAL MATCH")

	// Write clauses
	info.HasCreate = containsKeyword(upper, "CREATE")
	info.HasMerge = containsKeyword(upper, "MERGE")
	info.HasDelete = containsKeyword(upper, "DELETE")
	info.HasDetachDelete = containsKeyword(upper, "DETACH DELETE")
	info.HasSet = containsKeyword(upper, "SET")
	info.HasRemove = containsKeyword(upper, "REMOVE")

	// Read/projection clauses
	info.HasReturn = containsKeyword(upper, "RETURN")
	info.HasWith = containsKeyword(upper, "WITH")
	info.HasUnwind = containsKeyword(upper, "UNWIND")
	info.HasOrderBy = containsKeyword(upper, "ORDER BY")
	info.HasLimit = containsKeyword(upper, "LIMIT")
	info.HasSkip = containsKeyword(upper, "SKIP")

	// Other clauses
	info.HasCall = containsKeyword(upper, "CALL")
	info.HasUnion = containsKeyword(upper, "UNION")
	info.HasForeach = containsKeyword(upper, "FOREACH")
	info.HasLoadCSV = containsKeyword(upper, "LOAD CSV")

	// Special handling
	mode, _ := parseExecutionMode(upper)
	info.HasExplain = mode == ModeExplain
	info.HasProfile = mode == ModeProfile
	info.HasShow = strings.HasPrefix(upper, "SHOW")
	info.HasSchema = containsKeyword(upper, "CREATE INDEX") ||
		containsKeyword(upper, "CREATE RANGE INDEX") ||
		containsKeyword(upper, "CREATE FULLTEXT INDEX") ||
		containsKeyword(upper, "CREATE VECTOR INDEX") ||
		containsKeyword(upper, "CREATE TEXT INDEX") ||
		containsKeyword(upper, "CREATE POINT INDEX") ||
		containsKeyword(upper, "DROP INDEX") ||
		containsKeyword(upper, "CREATE CONSTRAINT") ||
		containsKeyword(upper, "DROP CONSTRAINT")

	// Path functions
	info.HasShortestPath = strings.Contains(upper, "SHORTESTPATH") ||
		strings.Contains(upper, "ALLSHORTESTPATHS")

	// Aggregation functions (COUNT/SUM/AVG/MIN/MAX/COLLECT).
	// These are cached with conservative TTL and invalidation on writes.
	info.HasAggregation = strings.Contains(upper, "COUNT(") ||
		strings.Contains(upper, "SUM(") ||
		strings.Contains(upper, "AVG(") ||
		strings.Contains(upper, "MIN(") ||
		strings.Contains(upper, "MAX(") ||
		strings.Contains(upper, "COLLECT(")

	// Determine first clause (for routing)
	info.FirstClause = detectFirstClause(upper)

	// Derive compound flags
	// The row-returning shape gates the read-only optimization (schema
	// introspection included); whether anything writes is the statement-effect
	// owner's answer (refreshStatementEffect).
	isDbCall := info.HasCall && strings.Contains(upperASCII(cypher), "CALL DB.")
	info.readShape = info.HasMatch || info.HasReturn || isDbCall || info.HasShow
	info.IsSchemaQuery = info.HasSchema || info.HasShow

	// Count major clauses for compound detection
	clauseCount := 0
	if info.HasMatch {
		clauseCount++
	}
	if info.HasCreate {
		clauseCount++
	}
	if info.HasMerge {
		clauseCount++
	}
	if info.HasDelete {
		clauseCount++
	}
	info.IsCompoundQuery = clauseCount > 1

	// Extract labels for cache invalidation
	info.Labels = extractLabelsFromQuery(cypher)

	return info
}

// IsRetrySafeMergeCommitQuery reports whether a query's write shape is limited
// to a MERGE commit race that can be retried safely. MERGE may be combined
// with MATCH, OPTIONAL MATCH, SET, WITH, UNWIND, and RETURN, but side-effecting
// clauses such as CREATE, DELETE, REMOVE, FOREACH, LOAD CSV, or CALL make the
// statement non-retryable.
//
// The analyzer's keyword flags are conservative (CREATE in ON CREATE SET or
// in a string sets HasCreate), so when one of them is set the statement's
// clauses decide (#961): MERGE … ON CREATE SET … is MERGE work, not CREATE.
// A canceled classification is not retry-safe; it never replaces the commit error.
func IsRetrySafeMergeCommitQuery(ctx context.Context, info *QueryInfo) bool {
	if ctx.Err() != nil || info == nil || !info.HasMerge {
		return false
	}
	if info.HasCreate || info.HasDelete || info.HasDetachDelete || info.HasRemove ||
		info.HasForeach || info.HasLoadCSV || info.HasCall || info.HasSchema ||
		info.HasShow || info.HasUnion {
		return mergeOnlyClauses(ctx, info.rawQuery) && ctx.Err() == nil
	}
	return ctx.Err() == nil
}

// mergeOnlyClauses reports whether query is a single statement of MERGE
// clauses combined only with MATCH, OPTIONAL MATCH, SET, WITH, UNWIND and
// RETURN. A statement the clause splitter can't split, or a UNION, is not.
func mergeOnlyClauses(ctx context.Context, query string) bool {
	if topLevelUnionCut(query) >= 0 {
		return false
	}
	clauses, ok := splitPipelineClauses(ctx, query)
	if !ok {
		return false
	}
	merge := false
	for _, clause := range clauses {
		switch clause.kind {
		case pipelineClauseMerge:
			merge = true
		case pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseSet,
			pipelineClauseWith, pipelineClauseUnwind, pipelineClauseReturn:
		default:
			return false
		}
	}
	return merge
}

// CommitStatement is one statement of a committing transaction with the
// parameters it ran with.
type CommitStatement struct {
	Query  string
	Params map[string]interface{}
}

// MergeUniqueConflictIsRetrySafe reports whether a commit-time UNIQUE
// violation err of MERGE-only work (IsRetrySafeMergeCommitQuery) can succeed
// when retried, so it is reported as a transient race: every value the
// statements' SET items (SET, ON CREATE SET, ON MATCH SET) write to a violated
// property must be the value a MERGE pattern of the statement keys on, which
// the retry then matches. A SET writing any other value clashes on every retry
// and is reported as the constraint violation it is (MERGE (u:U {k: 7})
// SET u.k = 5 against a stored k = 5, #657). SET x = / += $map is decided by
// the parameter map's keys and values. Whatever can't be decided statically (a
// computed value, a map from a variable, a statement the clause splitter can't
// split) is not retry-safe, so a real duplicate is never retried.
//
// Only writes that can reach the violated constraint's label count, and only
// MERGE keys on that label (#961). An ON CREATE SET item on a node its own
// MERGE introduces writes a node whose labels are exactly the pattern's plus
// the statement's static SET x:Label items, so MERGE (o:O {h: $h}) ON CREATE
// SET o.id = 'sha256:' + $h can't clash on V.id. Every other write may reach a
// node with more labels than its pattern names (a matched node), so it counts
// whatever its pattern says.
// A canceled classification returns false, retaining the caller's commit outcome.
func MergeUniqueConflictIsRetrySafe(ctx context.Context, statements []CommitStatement, err error) bool {
	var violation *storage.ConstraintViolationError
	if ctx.Err() != nil {
		return false
	}
	if !stderrors.As(err, &violation) || violation == nil {
		return false
	}
	for _, statement := range statements {
		if ctx.Err() != nil {
			return false
		}
		items, mergeKeys, ok := mergeStatementSetItems(ctx, statement.Query, violation.Label)
		if !ok {
			return false
		}
		for _, item := range items {
			if item.exactLabels && !containsString(item.labels, violation.Label) {
				continue
			}
			for _, property := range violation.Properties {
				if !setItemKeepsMergeKey(item.text, property, mergeKeys, statement.Params) {
					return false
				}
			}
		}
	}
	return ctx.Err() == nil
}

// mergeSetItem is one SET item of a MERGE statement. exactLabels is set when
// the node it writes has exactly labels.
type mergeSetItem struct {
	text        string
	labels      []string
	exactLabels bool
}

// mergeStatementSetItems returns the SET items of statement (its SET clauses
// and its MERGE clauses' ON CREATE SET / ON MATCH SET lists) and the property
// expressions its MERGE patterns key on for label. ok is false when the
// statement can't be split into clauses.
func mergeStatementSetItems(ctx context.Context, statement, label string) (items []mergeSetItem, mergeKeys map[string][]string, ok bool) {
	clauses, ok := splitPipelineClauses(ctx, statement)
	if !ok {
		return nil, nil, false
	}
	addedLabels, dynamicLabels := statementSetLabels(ctx, clauses)
	for index, clause := range clauses {
		switch clause.kind {
		case pipelineClauseSet:
			for _, assignment := range splitSetAssignments(strings.TrimSpace(clause.text[len("SET"):])) {
				items = append(items, mergeSetItem{text: assignment})
			}
		case pipelineClauseMerge:
			parts := splitMergeClauseActions(ctx, pipelineClauseBody(clause.text, "MERGE"), nil)
			mergeKeys = appendPatternPropertyExpressions(mergeKeys, parts.pattern, label)
			introduced := patternNodeLabels(parts.pattern)
			for _, assignment := range mergeActionAssignments(parts.onCreate) {
				item := mergeSetItem{text: assignment}
				target, _, _, _ := splitSetAssignment(assignment)
				if labels, named := introduced[target]; named && !dynamicLabels[target] && !referencedIn(clauses[:index], target) {
					item.labels = append(append([]string(nil), labels...), addedLabels[target]...)
					item.exactLabels = true
				}
				items = append(items, item)
			}
			for _, assignment := range mergeActionAssignments(parts.onMatch) {
				items = append(items, mergeSetItem{text: assignment})
			}
		}
	}
	return items, mergeKeys, true
}

// statementSetLabels returns the labels each variable gets from the
// statement's SET x:Label items (SET clauses and ON CREATE / ON MATCH SET
// lists), and the variables given a label that isn't static (SET x:$(expr)).
func statementSetLabels(ctx context.Context, clauses []pipelineClause) (added map[string][]string, dynamic map[string]bool) {
	added, dynamic = map[string][]string{}, map[string]bool{}
	note := func(assignments []string) {
		for _, assignment := range assignments {
			target, _, operator, right := splitSetAssignment(assignment)
			if operator != ":" {
				continue
			}
			labels, err := parseLabelChain(right)
			if err != nil || strings.Contains(right, "$") {
				dynamic[target] = true
				continue
			}
			added[target] = append(added[target], labels...)
		}
	}
	for _, clause := range clauses {
		switch clause.kind {
		case pipelineClauseSet:
			note(splitSetAssignments(strings.TrimSpace(clause.text[len("SET"):])))
		case pipelineClauseMerge:
			parts := splitMergeClauseActions(ctx, pipelineClauseBody(clause.text, "MERGE"), nil)
			note(mergeActionAssignments(parts.onCreate))
			note(mergeActionAssignments(parts.onMatch))
		}
	}
	return added, dynamic
}

// referencedIn reports whether variable appears in any of clauses.
func referencedIn(clauses []pipelineClause, variable string) bool {
	for _, clause := range clauses {
		if isIdentifierReferenced(clause.text, variable) {
			return true
		}
	}
	return false
}

// patternNodeLabels returns the labels of each named node of pattern
// ((n:L1:L2 {…}) gives n: [L1 L2]).
func patternNodeLabels(pattern string) map[string][]string {
	nodes := map[string][]string{}
	eachPatternElement(pattern, func(opener byte, element string) {
		if opener != '(' {
			return
		}
		head, _ := splitNodePatternProperties(element)
		if variable, labels, err := parseNodeHead(head); err == nil && variable != "" {
			nodes[variable] = append(nodes[variable], labels...)
		}
	})
	return nodes
}

// eachPatternElement calls visit with each node "(…)" and relationship
// "[…]" of pattern, delimiters included, skipping quoted text.
func eachPatternElement(pattern string, visit func(opener byte, element string)) {
	for index := 0; index < len(pattern); index++ {
		switch cypherLexicalByte(pattern[index]) {
		case cypherQuoteClass:
			index = skipQuotedSemanticText(pattern, index) - 1
		case '(', '[':
			closer := ')'
			if pattern[index] == '[' {
				closer = ']'
			}
			closing := cyphertext.FindMatchingDelimiter(pattern, index, rune(pattern[index]), closer, cyphertext.OpeningDelimiter)
			if closing < 0 {
				return
			}
			visit(pattern[index], pattern[index:closing+1])
			index = closing
		}
	}
}

// appendPatternPropertyExpressions adds to keys the key: expression pairs of
// the property maps of pattern's nodes labelled label and relationships of
// type label.
func appendPatternPropertyExpressions(keys map[string][]string, pattern, label string) map[string][]string {
	eachPatternElement(pattern, func(opener byte, element string) {
		inner := element[1 : len(element)-1]
		brace := indexByteOutsideBackticks(inner, '{')
		if brace < 0 {
			return
		}
		_, chain, hasLabels := splitNodeHead(inner[:brace])
		if !hasLabels {
			return
		}
		if labels, err := parseLabelChain(chain); err != nil || !containsString(labels, label) {
			return
		}
		closing := cyphertext.FindMatchingDelimiter(inner, brace, '{', '}', cyphertext.OpeningDelimiter)
		if closing < 0 {
			return
		}
		for _, pair := range splitTopLevelComma(inner[brace+1 : closing]) {
			if separator := findTopLevelMapKeyValueSeparator(pair); separator > 0 {
				if keys == nil {
					keys = make(map[string][]string)
				}
				key := normalizePropertyKey(pair[:separator])
				keys[key] = append(keys[key], strings.TrimSpace(pair[separator+1:]))
			}
		}
	})
	return keys
}

// setItemKeepsMergeKey reports whether the SET item can't cause a UNIQUE
// clash on property of its own: it doesn't write property, or it writes a
// value a MERGE pattern keys property on.
func setItemKeepsMergeKey(item, property string, mergeKeys map[string][]string, params map[string]interface{}) bool {
	_, setProperty, operator, right := splitSetAssignment(item)
	switch {
	case operator == ":":
		return true
	case operator == "", operator == "[]=":
		// A dynamic key (x[key] = v) may name any property.
		return false
	case setProperty != "":
		if normalizePropertyKey(setProperty) != property {
			return true
		}
		value, ok := staticCommitValue(right, params)
		return ok && isMergeKeyValue(value, mergeKeys[property], params)
	}
	var written map[string]interface{}
	switch {
	case strings.HasPrefix(right, "$") && cyphertext.IsIdentifier(right[1:]):
		parameter, ok := params[right[1:]].(map[string]interface{})
		if !ok {
			return false
		}
		written = parameter
	case strings.HasPrefix(right, "{") && cyphertext.FindMatchingDelimiter(right, 0, '{', '}', cyphertext.OpeningDelimiter) == len(right)-1:
		for _, pair := range splitTopLevelComma(right[1 : len(right)-1]) {
			separator := findTopLevelMapKeyValueSeparator(pair)
			if separator <= 0 || normalizePropertyKey(pair[:separator]) != property {
				continue
			}
			value, ok := staticCommitValue(pair[separator+1:], params)
			return ok && isMergeKeyValue(value, mergeKeys[property], params)
		}
		return true
	default:
		return false
	}
	value, writes := written[property]
	return !writes || isMergeKeyValue(value, mergeKeys[property], params)
}

// isMergeKeyValue reports whether value is one of the MERGE key expressions.
func isMergeKeyValue(value interface{}, expressions []string, params map[string]interface{}) bool {
	for _, expression := range expressions {
		if key, ok := staticCommitValue(expression, params); ok && samePropertyValue(key, value) {
			return true
		}
	}
	return false
}

// staticCommitValue is the value of a parameter or a scalar literal
// expression; ok is false for anything else.
func staticCommitValue(expression string, params map[string]interface{}) (interface{}, bool) {
	expression = strings.TrimSpace(expression)
	if strings.HasPrefix(expression, "$") && cyphertext.IsIdentifier(expression[1:]) {
		value, ok := params[expression[1:]]
		return value, ok
	}
	if value, quoted := cyphertext.DecodeString(expression, cyphertext.AcceptedSource); quoted {
		return value, true
	}
	if integer, err := strconv.ParseInt(expression, 10, 64); err == nil {
		return integer, true
	}
	if float, err := strconv.ParseFloat(expression, 64); err == nil {
		return float, true
	}
	switch lowerASCII(expression) {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return nil, false
}

// containsKeyword checks if the query contains a keyword as a whole word.
// It searches all occurrences, not just the first (e.g., "ToDelete" won't
// block finding "DELETE" later in the query).
func containsKeyword(upper, keyword string) bool {
	searchFrom := 0
	for {
		idx := strings.Index(upper[searchFrom:], keyword)
		if idx < 0 {
			return false
		}
		idx += searchFrom // Adjust to absolute position

		// Check it's not part of a larger word
		isWordStart := idx == 0 || (!cyphertext.NamePartAt(upper, idx-1) && upper[idx-1] != '_')
		end := idx + len(keyword)
		isWordEnd := end >= len(upper) || (!cyphertext.NamePartAt(upper, end) && upper[end] != '_')

		if isWordStart && isWordEnd {
			return true
		}

		// Continue searching after this occurrence
		searchFrom = idx + 1
		if searchFrom >= len(upper) {
			return false
		}
	}
}

// detectFirstClause determines the first clause type.
func detectFirstClause(upper string) ClauseType {
	upper = strings.TrimSpace(upper)

	_, upper = parseExecutionMode(upper)

	switch {
	case strings.HasPrefix(upper, "MATCH"):
		return ClauseMatch
	case strings.HasPrefix(upper, "OPTIONAL MATCH"):
		return ClauseOptionalMatch
	case strings.HasPrefix(upper, "CREATE"):
		return ClauseCreate
	case strings.HasPrefix(upper, "MERGE"):
		return ClauseMerge
	case strings.HasPrefix(upper, "DELETE"), strings.HasPrefix(upper, "DETACH DELETE"):
		return ClauseDelete
	case strings.HasPrefix(upper, "RETURN"):
		return ClauseReturn
	case strings.HasPrefix(upper, "WITH"):
		return ClauseWith
	case strings.HasPrefix(upper, "UNWIND"):
		return ClauseUnwind
	case strings.HasPrefix(upper, "CALL"):
		return ClauseCall
	case strings.HasPrefix(upper, "LOAD CSV"):
		return ClauseLoadCSV
	case strings.HasPrefix(upper, "SHOW"):
		return ClauseShow
	default:
		return ClauseUnknown
	}
}
