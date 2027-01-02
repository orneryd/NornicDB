package cypher

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// projectedNameAskers are the owners of what a name stands for behind a projection, which
// names a CALL keeps, what an expression reads of a node and which term of an ORDER BY
// repeats an item, each with everyone who asks it.
var projectedNameAskers = map[string][]string{
	"scopeAfterProjection": {"StorageExecutor.pipelineApplyReturnPlan", "StorageExecutor.pipelineApplyOpenedWith", "StorageExecutor.pipelineWithRowSource",
		"StorageExecutor.semanticScopeWalk", "StorageExecutor.validateClauseSubqueries", "projectionAliasScope", "validatePropertyAccessClauses", "nodeNames.behindProjection", "directNodeOrderForReturnAlias", "StorageExecutor.cosineSearchOf"},
	"carrySubqueryImports":                 {"StorageExecutor.semanticScopeWalk", "carryPipelineRowImports", "nodeNames.behindProjection"},
	"behindProjection":                     {"pipelineTailDemand"},
	"projectedVariable":                    {"pipelineTailDemand", "StorageExecutor.cosineSearchOf"},
	"parsePipelineNodePredicateProperties": {"nodePropertyDemand"},
	"nodePropertyDemand":                   {"StorageExecutor.traversalUnusedPropertyVariablesForExpressions", "pipelineNodePredicateProperties", "pipelineTailDemand", "procedureNodeDemandOf", "readPipelineNodeDemand"},
	// Which terms of an ORDER BY repeat an item, and so are its column.
	"orderedProjectionExpressions":   {"StorageExecutor.pipelineApplyOpenedWith", "StorageExecutor.pipelineApplyReturnPlan", "forEachProjectedTailExpression"},
	"alignOrderTerms":                {"StorageExecutor.pipelineApplyOpenedWith", "StorageExecutor.pipelineApplyReturnPlan", "forEachProjectedTailExpression"},
	"forEachProjectedTailExpression": {"StorageExecutor.forEachClauseOperatorExpression", "StorageExecutor.semanticScopeWalk", "StorageExecutor.validateStaticClauseTypes", "validatePropertyAccessClauses", "aggregatingProjectionScopeError", "validateReturnOrderBySemanticScopeIn"},
}

// nameOverlays are the functions that fill one set of values by name from two others of
// its type. Only the first does it for a projection. In the others no clause gives a name
// to something else, so there is nothing to ask; a new function belongs here only if that
// holds for it too.
var nameOverlays = []string{
	"scopeAfterProjection",
	// Parameters, and what the caller of a statement has bound, beside a row.
	"StorageExecutor.evaluateWithWhere", "StorageExecutor.evaluateWhere", "StorageExecutor.compileNodeWherePredicate", "StorageExecutor.relationshipWherePredicate",
	"StorageExecutor.executeReturn", "StorageExecutor.executePipelineRun", "StorageExecutor.tryExecutePipelineCreatePlan", "StorageExecutor.executeUnwindRowsPipeline",
	"StorageExecutor.correlatedSubqueryExecutor", "StorageExecutor.mergeShellParams", "mergeInheritedQueryParams", "compiledRowScope.materialize",
	// What a pattern or a CALL has found, beside the row it began with.
	"StorageExecutor.buildCombinationsUsingWhereJoin", "StorageExecutor.pipelineApplyChainedMatch", "StorageExecutor.mergeBindingRow", "mergeNodeBindingsChecked",
	"mergeRelBindingsChecked", "mergeRelationshipBindingsChecked", "bindingWithRelView", "extendTraversalRowMulti", "mergeCallPipelineRows",
	// The names that a pattern comprehension has of its own.
	"withPatternComprehensionBindings", "StorageExecutor.evaluatePatternComprehensionFromRow", "staticOperatorChecker.checkPatternComprehension",
	// The function apoc.map.merge.
	"mergeMaps",
	// Properties over properties: what decay hides of the entity that is written stays.
	"StorageExecutor.setSourceMap",
}

// foldedNames are the functions that compare without regard to case what is no variable and
// no parameter of a statement.
var foldedNames = []string{
	// Words of the language, and what begins or ends with one.
	"findCaseKeywordAtLevel", "casePreviousWordIn", "findTopLevelKeyword", "indexCaseInsensitive", "precededByWord", "matchKeywordAt",
	"hasPrefixFold", "hasSuffixFold", "containsFold", "clauseKeywordNamedByContext", "expressionFollowsKeyword", "isNameableClauseKeyword",
	"indexASCIIFold", "followedByTimeZone", "simplifyLogicalChain", "tryRewriteNullNormalizedPredicate", "isExpressionContinuationWord", "numericLiteralHasUnaryMinus",
	"hasPrefixFoldASCII", "hasSuffixFoldASCII", "hasKeywordPrefixFoldASCII", "scanPathPatternPrefix", "findAllTopLevelPipelineKeywordPositions", "keywordsBefore",
	"projectionExpressions", "queryBodyContainerKeyword", "findListComprehensionToken", "endsWithKeywordFold", "bindFineGrainedPredicate",
	// Functions and procedures, which have any case.
	"visitStatementProcedureSyntax", "dynamicLabelStartsAt", "bindingFunctionBeforeParen", "hasFuncStart", "forEachFunctionInvocation", "callPluginFunction",
	"labelExpressionParser.parseUnary", "aggregateCallName", "aggregateCallEnd", "sameProjectionSyntax", "containsFunctionCallNamed", "labelExpressionRewriter.vectorCall",
	// Names of types, options, metrics and index kinds.
	"StorageExecutor.callApocCustomList", "StorageExecutor.executeShowIndexes", "findCosineVectorIndexName", "StorageExecutor.evaluateExpressionWithContextFullFunctions", "newGDSConfig", "gdsConfig.entry", "pointCRSByName",
	"coerceProcedureArgument", "StorageExecutor.evaluateRowExtensionFunction",
	// Databases, which have any case.
	"StorageExecutor.scopedExecutorForUse", "sameTransactionDatabase", "runningTransactionRegistry.terminate",
	// Whether a variable is spelled like the word COUNT, EXISTS or COLLECT.
	"mapProjectionSplit",
	// Not names of a statement, but of what is stored: a label and a property. They should be
	// exact too.
	"nodeHasAnyLabel",
}

// packageSources is the package without its tests, with the types it declares itself.
type packageSources struct {
	files []*ast.File
	info  *types.Info
}

func readPackageSources(t *testing.T, directory, added string) packageSources {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(directory, "*.go"))
	require.NoError(t, err)
	set, read := token.NewFileSet(), packageSources{info: &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Uses: map[*ast.Ident]types.Object{}, Defs: map[*ast.Ident]types.Object{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		source, err := os.ReadFile(path)
		require.NoError(t, err)
		file, err := parser.ParseFile(set, path, source, 0)
		require.NoError(t, err)
		read.files = append(read.files, file)
	}
	if added != "" {
		file, err := parser.ParseFile(set, "added.go", "package cypher\n"+added, 0)
		require.NoError(t, err)
		read.files = append(read.files, file)
	}
	// The types of this package are enough: what is imported stays unknown.
	config := types.Config{Importer: noImports{}, Error: func(error) {}}
	_, _ = config.Check("cypher", set, read.files, read.info)
	return read
}

type noImports struct{}

func (noImports) Import(string) (*types.Package, error) { return nil, errors.New("not read") }

// functions calls visit with each function and its name, Receiver.Name for a method.
func (read packageSources) functions(visit func(name string, function *ast.FuncDecl)) {
	for _, file := range read.files {
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			name := function.Name.Name
			if function.Recv != nil {
				receiver := function.Recv.List[0].Type
				if star, pointer := receiver.(*ast.StarExpr); pointer {
					receiver = star.X
				}
				if plain, ok := receiver.(*ast.Ident); ok {
					name = plain.Name + "." + name
				}
			}
			visit(name, function)
		}
	}
}

// askers returns who calls each of the owners.
func (read packageSources) askers(owners map[string][]string) map[string][]string {
	asked := map[string][]string{}
	read.functions(func(name string, function *ast.FuncDecl) {
		ast.Inspect(function.Body, func(node ast.Node) bool {
			used, called := node.(*ast.Ident)
			if !called {
				return true
			}
			if _, listed := owners[used.Name]; !listed || slices.Contains(asked[used.Name], name) {
				return true
			}
			if _, function := read.info.Uses[used].(*types.Func); function {
				asked[used.Name] = append(asked[used.Name], name)
			}
			return true
		})
	})
	return asked
}

// foldedComparisons returns who compares two texts without regard to case, neither of them
// a constant, and who makes a name of a statement lower or upper case. Names of variables
// and parameters are exact.
func (read packageSources) foldedComparisons() []string {
	comparing, folding := regexp.MustCompile(`^(EqualFold|equalFoldASCII|NameEqualFold)$`), regexp.MustCompile(`^(lowerASCII|upperASCII|ToLower|ToUpper)$`)
	variable := regexp.MustCompile(`(?i)(var|variable|alias|param|parameter|binding|column)(name)?$`)
	var folds []string
	read.functions(func(name string, function *ast.FuncDecl) {
		ast.Inspect(function.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			called := ""
			switch function := call.Fun.(type) {
			case *ast.Ident:
				called = function.Name
			case *ast.SelectorExpr:
				called = function.Sel.Name
			}
			found := comparing.MatchString(called) && !slices.ContainsFunc(call.Args, func(argument ast.Expr) bool { return read.info.Types[argument].Value != nil })
			if folding.MatchString(called) {
				ast.Inspect(call.Args[0], func(node ast.Node) bool {
					text, ok := node.(*ast.Ident)
					found = found || ok && variable.MatchString(text.Name)
					return true
				})
			}
			if found && !slices.Contains(folds, name) {
				folds = append(folds, name)
			}
			return true
		})
	})
	return folds
}

// guessers returns who searches the tail of a projection for the text of an item, which
// says nothing: $i is in $i2, in a text and in a LIMIT.
func (read packageSources) guessers() []string {
	searches, tails, items := regexp.MustCompile(`^(Contains|Index|HasPrefix|HasSuffix|EqualFold|Count)$`), regexp.MustCompile(`(?i)^(tail|rest|modifiers|order\w*)$`), regexp.MustCompile(`^(expression|expr|alias|item)$`)
	is := func(expression ast.Expr, names *regexp.Regexp) bool {
		plain, ok := expression.(*ast.Ident)
		return ok && names.MatchString(plain.Name)
	}
	var guessed []string
	read.functions(func(name string, function *ast.FuncDecl) {
		ast.Inspect(function.Body, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok && len(call.Args) == 2 {
				if search, ok := call.Fun.(*ast.SelectorExpr); ok && searches.MatchString(search.Sel.Name) && is(call.Args[0], tails) && is(call.Args[1], items) {
					guessed = append(guessed, name)
				}
			}
			return true
		})
	})
	return guessed
}

// overlays returns who fills one map by name from two others of its type with loops, with
// maps.Copy, or into a clone that a statement assigns. It does not see a clone made in a
// declaration, nor entries laid over others without a loop over a map.
func (read packageSources) overlays() []string {
	cloned := map[string]types.Type{}                // what maps.Clone makes has no type here
	values := func(expression ast.Expr) types.Type { // of a map by name
		if held := cloned[types.ExprString(expression)]; held != nil {
			return held
		}
		if typed := read.info.Types[expression].Type; typed != nil {
			if held, ok := typed.Underlying().(*types.Map); ok && types.Identical(held.Key().Underlying(), types.Typ[types.String]) {
				return held.Elem()
			}
			if parameter, ok := typed.(*types.TypeParam); ok {
				if held, ok := parameter.Constraint().Underlying().(*types.Interface); ok && held.NumEmbeddeds() == 1 {
					if union, ok := held.EmbeddedType(0).(*types.Union); ok && union.Len() == 1 {
						if held, ok := union.Term(0).Type().Underlying().(*types.Map); ok {
							return held.Elem()
						}
					}
				}
			}
		}
		return nil
	}
	same := func(left, right ast.Expr) bool {
		one, other := values(left), values(right)
		return one != nil && other != nil && types.Identical(one, other)
	}
	imported := func(call *ast.CallExpr, names ...string) bool {
		function, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || !slices.Contains(names, function.Sel.Name) {
			return false
		}
		from, ok := function.X.(*ast.Ident)
		return ok && from.Name == "maps"
	}
	var writers []string
	read.functions(func(name string, function *ast.FuncDecl) {
		filled := map[string]map[string]bool{}
		clear(cloned)
		fill := func(into, from ast.Expr) {
			to, source := types.ExprString(into), types.ExprString(from)
			if to == source {
				return
			}
			if filled[to] == nil {
				filled[to] = map[string]bool{}
			}
			filled[to][source] = true
		}
		ast.Inspect(function.Body, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.CallExpr:
				if imported(node, "Copy") && len(node.Args) == 2 && same(node.Args[0], node.Args[1]) {
					fill(node.Args[0], node.Args[1])
				}
			case *ast.AssignStmt:
				for index, value := range node.Rhs {
					if call, ok := value.(*ast.CallExpr); ok && imported(call, "Clone") && len(node.Rhs) == len(node.Lhs) {
						if held := values(call.Args[0]); held != nil {
							cloned[types.ExprString(node.Lhs[index])] = held
							fill(node.Lhs[index], call.Args[0])
						}
					}
				}
			case *ast.RangeStmt:
				key, ok := node.Key.(*ast.Ident)
				if !ok || values(node.X) == nil {
					return true
				}
				ast.Inspect(node.Body, func(inner ast.Node) bool {
					if assign, ok := inner.(*ast.AssignStmt); ok {
						for _, left := range assign.Lhs {
							if entry, ok := left.(*ast.IndexExpr); ok && same(entry.X, node.X) {
								if by, ok := entry.Index.(*ast.Ident); ok && by.Name == key.Name {
									fill(entry.X, node.X)
								}
							}
						}
					}
					return true
				})
			}
			return true
		})
		for _, sources := range filled {
			if len(sources) > 1 {
				writers = append(writers, name)
				break
			}
		}
	})
	return writers
}

// secondPlaces are functions that decide by themselves what an owner decides, in the ways
// that the lists see. They are read with the package, and the test expects each.
var secondPlaces = map[string]string{
	"Guess":          `(tail, expression string) bool { return strings.Contains(tail, expression) }`,
	"FoldedVariable": `(variable, other string) bool { return strings.EqualFold(strings.TrimSpace(variable), other) }`,
	"FoldedByName":   `(one, two string) bool { same := equalFoldASCII; return same(one, two) || equalFoldASCII(one, two) }`,
	"FoldedKey":      `(seen map[string]bool, rowVar string) { seen[lowerASCII(rowVar)] = true }`,
	"TwoLoops":       `(out, old, aliases map[string]any) { for k, v := range old { out[k] = v }; for k, v := range aliases { out[k] = v } }`,
	"LoopsOverRows":  `(old, aliases pipelineRow) pipelineRow { out := make(pipelineRow); for name, value := range old { out[name] = value }; for name := range aliases { out[name] = aliases[name] }; return out }`,
	"LoopsOverTypes": `(old, next typeScope) typeScope { out := typeScope{}; for k, v := range old { out[k] = v }; for k, v := range next { if k != "" { out[k] = v } }; return out }`,
	"TwoCopies":      `(out, old, aliases map[string]string) { maps.Copy(out, old); maps.Copy(out, aliases) }`,
	"LoopIntoClone":  `(old, aliases matchSemanticScope) { out := maps.Clone(old); for k, v := range aliases { out[k] = v } }`,
	"CopyIntoClone":  `(old, aliases nodeNames) { out := maps.Clone(old); maps.Copy(out, aliases) }`,
	"CopyAndLoop":    `(old, aliases nodeNames) { out := nodeNames{}; maps.Copy(out, old); for k, v := range aliases { out[k] = v } }`,
}

// Another function of this package that uses an owner of projectedNameAskers fails here: it
// is a new question and belongs into the list. So does one that lays names over others in a
// way that overlays sees: it is to ask the owner. A place that decides the same in another
// way is not seen, so this is no proof that there is none.
func TestProjectedNamesHaveOneOwner(t *testing.T) {
	const second = "secondPlace"
	added := "import (\"maps\"; \"strings\")\n"
	for name, source := range secondPlaces {
		added += "func " + second + name + source + "\n"
	}
	for owner := range projectedNameAskers {
		if owner == "behindProjection" {
			added += "func " + second + owner + "(names nodeNames) any { return names." + owner + " }\n"
			continue
		}
		added += "func " + second + owner + "() any { return " + owner + " }\n"
	}
	read := readPackageSources(t, ".", added)
	// The package's own ones, and the second places among them.
	split := func(names []string) (own, seconds []string) {
		for _, name := range names {
			if place, is := strings.CutPrefix(name, second); is {
				seconds = append(seconds, place)
			} else {
				own = append(own, name)
			}
		}
		return own, seconds
	}
	asked := read.askers(projectedNameAskers)
	for owner, want := range projectedNameAskers {
		own, seconds := split(asked[owner])
		require.ElementsMatch(t, want, own, "who asks %s", owner)
		require.Equal(t, []string{owner}, seconds, "a second asker is not seen")
	}
	own, seconds := split(read.guessers())
	require.Empty(t, own, "who looks for an item's text in the tail of a projection")
	require.Equal(t, []string{"Guess"}, seconds)
	own, seconds = split(read.foldedComparisons())
	require.ElementsMatch(t, foldedNames, own, "who compares names without regard to case")
	require.ElementsMatch(t, []string{"FoldedVariable", "FoldedByName", "FoldedKey"}, seconds)
	own, seconds = split(read.overlays())
	require.ElementsMatch(t, nameOverlays, own, "who lays names over others")
	for name := range secondPlaces {
		require.Equal(t, name != "Guess" && !strings.HasPrefix(name, "Folded"), slices.Contains(seconds, name), name)
	}
}
