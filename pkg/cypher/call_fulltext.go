// Author: Codex implementation lane, 2026-10-26 (NOR-148).
package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: result headers come from procedure_result_columns.go.

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// ========================================
// Neo4j Fulltext Index Procedures
// ========================================

// callDbIndexFulltextQueryNodes implements db.index.fulltext.queryNodes
// Syntax: CALL db.index.fulltext.queryNodes('indexName', query) YIELD node, score
//
// This is the primary text search procedure for:
//   - Keyword-based memory search
//   - Content discovery
//   - Text matching across node properties
//
// Parameters:
//   - indexName: Name of the fulltext index (from CREATE FULLTEXT INDEX)
//   - query: Search query string (supports AND, OR, NOT, wildcards)
//
// Returns:
//   - node: The matched node with all properties
//   - score: BM25-like relevance score
//
// Scoring Algorithm:
//
//	Uses a simplified BM25-like scoring that considers:
//	- Term frequency (TF): How often query terms appear
//	- Inverse document frequency (IDF): How rare terms are
//	- Field length normalization: Shorter fields score higher
//
// builtInFulltextIndexes are the fulltext index names that need no CREATE
// FULLTEXT INDEX: they search the default searchable properties.
var builtInFulltextIndexes = map[string]bool{
	"default":     true,
	"node_search": true,
}

// fulltextResultLimitKey is a physical read bound admitted by the pipeline
// only when its trailing page preserves the procedure's score order.
type fulltextResultLimitKey struct{}

func fulltextOptionsForResultPage(ctx context.Context, opts fulltextQueryOptions) fulltextQueryOptions {
	if limit, ok := ctx.Value(fulltextResultLimitKey{}).(int); ok && limit >= 0 && (opts.limit < 0 || limit < opts.limit) {
		opts.limit = limit
	}
	return opts
}

// fulltextPresenceOutsideIndex reports a `<prop>:*` query against a field the
// index did not declare; Neo4j-Lucene has no postings list for it, so it is empty.
func fulltextPresenceOutsideIndex(isPresence bool, property string, indexed []string) bool {
	return isPresence && len(indexed) > 0 && !containsString(indexed, property)
}

// fulltextIndexNeedsNoDeclaration reports a name that exists without CREATE: the
// empty name and the built-in indexes.
func fulltextIndexNeedsNoDeclaration(indexName string) bool {
	return indexName == "" || builtInFulltextIndexes[indexName]
}

// requireFulltextIndex is Neo4j's check shared by the fulltext query
// procedures (nodes and relationships): querying a fulltext index that
// doesn't exist (declared is false) fails, unless the name is a built-in one
// or empty.
func requireFulltextIndex(indexName string, declared bool) error {
	if declared || fulltextIndexNeedsNoDeclaration(indexName) {
		return nil
	}
	return localizedError(localization.CypherSpecializedCallsFulltextIndexNotFound(indexName), nil)
}

// readFulltextIndex is the shared schema acquisition for fulltext queries and
// their synchronous retention checks. Every actual lookup reports its returned
// definition (or absence) and one logical request, without a second lookup.
func readFulltextIndexDefinition(ctx context.Context, schema *storage.SchemaManager, name string) (*storage.FulltextIndex, bool) {
	if schema == nil {
		return nil, false
	}
	index, exists := schema.GetFulltextIndex(name)
	var rows int64
	if exists {
		rows = 1
	}
	queryprofile.Access(ctx, "FulltextIndexByNameSeek", name).Add(rows, 1)
	return index, exists
}

func (e *StorageExecutor) callDbIndexFulltextQueryNodes(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	result := &ExecuteResult{
		Columns: columnNames(nodeScoreColumns),
		Rows:    [][]interface{}{},
	}
	indexName, query, opts, err := fulltextQueryArguments("db.index.fulltext.queryNodes", args)
	if err != nil {
		return nil, err
	}
	opts = fulltextOptionsForResultPage(ctx, opts)
	ctx, demand := takeProcedureNodeDemand(ctx)
	opts.demand = demand
	if query == "" {
		return result, nil
	}

	// Get index configuration if it exists
	var targetLabels []string
	var targetProperties []string

	if ftIdx, exists := readFulltextIndexDefinition(ctx, e.storage.GetSchema(), indexName); exists {
		targetLabels = ftIdx.Labels
		targetProperties = ftIdx.Properties
	}

	if err := requireFulltextIndex(indexName, len(targetProperties) > 0); err != nil {
		return nil, err
	}

	// Default searchable properties if no index config or using built-in index
	// Includes additional searchable properties: path, workerRole, requirements
	if len(targetProperties) == 0 {
		targetProperties = []string{"content", "text", "title", "name", "description", "body", "summary", "path", "workerRole", "requirements"}
	}

	wildcard := isFulltextWildcard(query)
	presence, isPresence := fulltextFieldPresenceQuery(query)
	if wildcard || isPresence {
		if fulltextPresenceOutsideIndex(isPresence, presence, targetProperties) {
			return result, nil
		}
		if err := e.fulltextUnrankedRows(ctx, indexName, targetLabels, targetProperties, false, wildcard, presence, opts, result); err != nil {
			return nil, err
		}
		return result, nil
	}
	hits, err := e.fulltextHits(ctx, indexName, query, targetLabels, targetProperties, false, opts)
	if err != nil {
		return nil, err
	}
	for index, hit := range hits {
		if index%pipelineMaterializedCancelCheck == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		node := hit.node
		if demand.read == search.HitNodeWhole {
			node = storage.CopyNode(node)
		}
		result.Rows = append(result.Rows, []interface{}{node, hit.score})
	}

	return result, nil
}

// buildFulltextDoc adapts exactly one node or relationship to the shared
// field kernel. Scope membership is checked before this dialect adapter.
func buildFulltextDoc(node *storage.Node, edge *storage.Edge, properties []string) *ftDoc {
	var values map[string]interface{}
	var content string
	switch {
	case node != nil:
		values, content = node.Properties, extractTextContent(node, properties)
	case edge != nil:
		values, content = edge.Properties, extractEdgeTextContent(edge, properties)
	default:
		return nil
	}
	return buildFulltextDocFromProperties(values, properties, content)
}

// buildFulltextDocFromProperties builds the shared ftDoc: every non-empty
// indexed property keeps its exact name and normalized value. Entity-specific content
// string supplies the searchable body. The node and edge builders differ only
// in how they extract that content.
func buildFulltextDocFromProperties(properties map[string]interface{}, indexed []string, content string) *ftDoc {
	contentLower := lowerASCII(content)
	// Forecast one field map; actual pressure still comes from the common
	// runtime/application memory owner.
	retainedSize := int64(256 + len(contentLower) + len(properties)*64)
	props := make(map[string]string, len(properties))
	for k, v := range properties {
		if len(indexed) > 0 && !containsString(indexed, k) {
			continue
		}
		if v == nil {
			continue
		}
		// A string formats as itself; sharing it keeps one copy of the value alive
		// in a retained document.
		raw, isString := v.(string)
		if !isString {
			raw = fmt.Sprintf("%v", v)
		}
		if raw == "" {
			continue
		}
		key := k
		lower := lowerASCII(raw)
		if offset := strings.Index(contentLower, lower); offset >= 0 {
			lower = contentLower[offset : offset+len(lower)]
		} else {
			retainedSize += int64(len(lower))
		}
		retainedSize += int64(len(key))
		props[key] = lower
	}
	if content == "" {
		return nil
	}
	tokens := 0
	for range strings.FieldsSeq(content) {
		tokens++
	}
	return &ftDoc{
		properties:    props,
		contentLower:  contentLower,
		contentTokenN: tokens,
		retainedSize:  retainedSize,
	}
}

// decodeCypherStringLiteral strips surrounding single or double quotes from a
// Cypher string literal and undoes the standard backslash-escape encoding
// (`\\` -> `\`, `\'` -> `'`, `\"` -> `"`, `\n`, `\t`, `\r`). This is what
// parameter substitution produces in valueToLiteral for values that end up
// as the fulltext query string; without this decode step a user query of
// `Cloud\Trail` reaches the Lucene parser as `Cloud\\Trail`, defeating the
// escape rule.
func decodeCypherStringLiteral(s string) string {
	if decoded, quoted := cyphertext.DecodeString(s, cyphertext.AcceptedSource); quoted {
		return decoded
	}
	return s
}

type fulltextQueryOptions struct {
	skip  int
	limit int
	// demand is what the statement reads of the yielded nodes.
	demand procedureNodeDemand
}

// fulltextQueryArguments reads db.index.fulltext.queryNodes /
// queryRelationships(indexName, queryString, options = {}): the index name
// and query are STRINGs the procedure needs, and options' skip and limit are
// non-negative whole numbers.
func fulltextQueryArguments(procedure string, args []interface{}) (string, string, fulltextQueryOptions, error) {
	opts := fulltextQueryOptions{skip: 0, limit: -1}
	indexName, err := requiredProcedureString(procedure, args, 0, "indexName")
	if err != nil {
		return "", "", opts, err
	}
	query, err := requiredProcedureString(procedure, args, 1, "queryString")
	if err != nil {
		return "", "", opts, err
	}
	options, err := optionalProcedureMap(procedure, args, 2, "options")
	if err != nil {
		return "", "", opts, err
	}
	if v, ok := options["skip"]; ok {
		i, convOK := fulltextOptionToInt(v)
		if !convOK || i < 0 {
			return "", "", opts, localizedError(localization.CypherSpecializedCallsFulltextOptionInvalid("skip", v), nil)
		}
		opts.skip = i
	}
	if v, ok := options["limit"]; ok {
		i, convOK := fulltextOptionToInt(v)
		if !convOK || i < 0 {
			return "", "", opts, localizedError(localization.CypherSpecializedCallsFulltextOptionInvalid("limit", v), nil)
		}
		opts.limit = i
	}
	return indexName, query, opts, nil
}

func fulltextOptionToInt(v interface{}) (int, bool) {
	return valueconvert.ToInt(v, valueconvert.IntegerFloat|valueconvert.IntegerWholeFloat|valueconvert.IntegerStrings|valueconvert.IntegerTrimStrings)
}

// fulltextRowPage owns the accepted row window for either entity kind.
// Keep its mutable position with its output so stream callbacks capture one
// page rather than separate options, result and position pointers.
type fulltextRowPage struct {
	result *ExecuteResult
	opts   fulltextQueryOptions
	seen   int
}

func (page *fulltextRowPage) append(row []interface{}) bool {
	if page.result == nil {
		return false
	}
	current := page.seen
	page.seen++
	if current < page.opts.skip {
		return false
	}
	if page.opts.limit >= 0 && len(page.result.Rows) >= page.opts.limit {
		return true
	}
	page.result.Rows = append(page.result.Rows, row)
	return page.opts.limit >= 0 && len(page.result.Rows) >= page.opts.limit
}

// isFulltextWildcard reports whether the query should be treated as
// the Lucene "match every document" pattern — bare "*" or "*:*". An
// empty query is handled separately by the caller (early-return with
// no rows). Trimming + lowercasing keeps `" * "`, `*:*`, and `*` all
// canonical.
func isFulltextWildcard(query string) bool {
	q := lowerASCII(strings.TrimSpace(query))
	return q == "*" || q == "*:*"
}

// fulltextFieldPresenceQuery recognizes the Lucene field-presence
// shorthand `<prop>:*` (every document that has a non-empty value for
// the named property). Returns the property name and true on a match.
// The property name is preserved case-as-written so the caller can
// look it up in node.Properties without lowercasing.
//
// The full wildcard form ("*", "*:*") is recognized by isFulltextWildcard
// and short-circuited before this function is reached.
func fulltextFieldPresenceQuery(query string) (string, bool) {
	q := strings.TrimSpace(query)
	colon := strings.Index(q, ":")
	if colon <= 0 || colon == len(q)-1 {
		return "", false
	}
	name := strings.TrimSpace(q[:colon])
	value := strings.TrimSpace(q[colon+1:])
	if name == "" || value != "*" {
		return "", false
	}
	// Reject names that contain whitespace or operator characters; that
	// would mean the query is something like `name OR foo:*` (a more
	// complex Lucene expression that needs the BM25 path).
	for _, r := range name {
		if !cyphertext.NamePart(r) {
			return "", false
		}
	}
	return name, true
}

// nodeHasNonEmptyProperty reports whether node carries a property
// named propName whose stringified value is non-empty. The "non-empty"
// check matches Neo4j-Lucene behavior: a field with an empty string
// value is treated as having no posting and is excluded from
// `<field>:*` queries.
func nodeHasNonEmptyProperty(node *storage.Node, propName string) bool {
	if node == nil {
		return false
	}
	val, ok := node.Properties[propName]
	if !ok || val == nil {
		return false
	}
	if s, ok := val.(string); ok && s == "" {
		return false
	}
	return true
}

// matchesLabels checks if a node has any of the target labels (empty = all match)
func matchesLabels(node *storage.Node, targetLabels []string) bool {
	if len(targetLabels) == 0 {
		return true
	}
	for _, nl := range node.Labels {
		for _, tl := range targetLabels {
			if nl == tl {
				return true
			}
		}
	}
	return false
}

// extractTextContent extracts searchable text content from a node
func extractTextContent(node *storage.Node, properties []string) string {
	var content strings.Builder

	for _, propName := range properties {
		if val, ok := node.Properties[propName]; ok {
			content.WriteString(fmt.Sprintf("%v ", val))
		}
	}

	return strings.TrimSpace(content.String())
}

// isBackslashEscaped reads decoded Lucene phrase text, not Cypher tokens.
func isBackslashEscaped(s string, idx int) bool {
	if idx <= 0 {
		return false
	}
	backslashes := 0
	for i := idx - 1; i >= 0 && s[i] == '\\'; i-- {
		backslashes++
	}
	return backslashes%2 == 1
}
