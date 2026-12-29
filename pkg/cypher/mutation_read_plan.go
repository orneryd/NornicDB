package cypher

import (
	"context"
	"hash/maphash"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A mutationReadPlan is what the text of one statement reads of nodes and
// relationships: the property keys and labels it names. The commit compares
// these on every entity a mutation depends on (N152-1039 / N152-1076).
//
// n.x names x for the entities a pattern bound to n, in the whole statement
// and wherever n is bound again. Under a name that was given to a value, such
// as WITH n AS m or the variable of a list, x counts for the names that the value
// can come from, for every entity when that is not known, and for none when the
// value can hold none. Nothing follows which value a name holds. What a
// statement only writes, SET n.x = … or CREATE (:A {x: …}), is no read, and an
// entity handed on as a whole is compared as a whole.
type mutationReadPlan struct {
	identity cypherantlr.SyntaxIdentity
	reads    []mutationRead
	// entities are the names that can hold a node, a relationship, a path or a
	// list of them. aliases are the names given to a value that can, or that a
	// function made, and values the names given to any other value, such as a
	// parameter's row. A name in none of them is bound outside the text.
	entities, aliases, values map[string]struct{}
	// origins are the names that the value of a name can be taken from, with the
	// empty name when it can be from elsewhere.
	origins map[string]map[string]struct{}
	// depths are how many maps can lie around an entity in what a name holds, for
	// the names where that is not 0 (mutationReadReader.depth).
	depths map[string]int
	// procedures is the generation of the procedures that yields were read with,
	// 0 without any.
	procedures uint64
	// functions is the generation of the functions that the calls were read with.
	functions uint64
	// elements begins the names the anonymous elements of its patterns get
	// (patternRowPlan.hidden): no name of the statement begins with it.
	elements string
	// bound is where each name is given, and lastWrite where the last clause that
	// can write ends.
	bound     map[string][]int
	lastWrite int
	// matches are the MATCH clauses, and whether each names all it reads
	// (matchesByName). answers are the subqueries that answer an expression.
	matches map[[2]int]bool
	answers [][2]int
	// scopes memoizes scope.
	scopes sync.Map
}

type mutationReadKind uint8

const (
	mutationReadProperty mutationReadKind = iota
	mutationReadLabel
	mutationReadLabels
	mutationReadWhole
)

// mutationRead is one read at an offset of the statement's text.
type mutationRead struct {
	kind mutationReadKind
	name string
	at   int
	// variable is the name read through, or empty when that is an alias or no
	// name. alias is that alias, and of are the names that what it holds can have
	// been bound to, nil for any: the read then counts for every entity.
	variable, alias string
	of              []string
}

// isOf reports whether the read can be of an entity that a pattern or a row bound
// to one of the names that bound lets pass.
func (read mutationRead) isOf(bound func(name string) bool) bool {
	if read.variable != "" {
		return bound(read.variable)
	}
	return read.of == nil || slices.ContainsFunc(read.of, bound)
}

// through is the name that the text reads through, or empty.
func (read mutationRead) through() string {
	if read.variable == "" {
		return read.alias
	}
	return read.variable
}

const mutationStatementEnd = math.MaxInt

var mutationPresence = &storage.MutationReadNames{}

var mutationReadPlans = newBoundedCache[cypherantlr.SyntaxIdentity, *mutationReadPlan](4096, func(identity cypherantlr.SyntaxIdentity) int {
	return int(maphash.Comparable(cacheKeyHashSeed, identity) % boundedCacheShardCount)
})

// mutationReadPlanFor is the plan of the statement clause belongs to, or nil
// for a clause without retained syntax.
func mutationReadPlanFor(clause cypherantlr.SyntaxNode) *mutationReadPlan {
	if !clause.Valid() {
		return nil
	}
	identity := clause.Identity()
	if plan, cached := mutationReadPlans.get(identity); cached && plan.functions == cypherfn.InputImageGeneration() && (plan.procedures == 0 || plan.procedures == globalProcedureRegistry.generation.Load()) {
		return plan
	}
	plan := &mutationReadPlan{identity: identity, functions: cypherfn.InputImageGeneration(), elements: patternElementPrefix,
		bound: make(map[string][]int), matches: make(map[[2]int]bool), entities: make(map[string]struct{}), aliases: make(map[string]struct{}), values: make(map[string]struct{}),
		origins: make(map[string]map[string]struct{}), depths: make(map[string]int)}
	for strings.Contains(clause.Source(), plan.elements) {
		plan.elements += "_"
	}
	reader := mutationReadReader{plan: plan}
	reader.walk(clause.Statement().Root())
	reads := plan.reads[:0]
	for _, read := range plan.reads {
		_, entity := plan.entities[read.variable]
		_, alias := plan.aliases[read.variable]
		_, value := plan.values[read.variable]
		if alias {
			read.variable, read.alias, read.of = "", read.variable, plan.originsOf(read.variable)
		} else if value && !entity {
			continue
		}
		reads = append(reads, read)
	}
	plan.reads = withoutUnusedValues(clause.Statement().Root(), reads)
	mutationReadPlans.put(identity, plan)
	return plan
}

// originsOf are the names that what a name holds can have been bound to, itself
// among them, and nil when that is not known.
func (plan *mutationReadPlan) originsOf(name string) []string {
	names := []string{name}
	for index := 0; index < len(names); index++ {
		for origin := range plan.origins[names[index]] {
			if origin == "" {
				return nil
			}
			if !slices.Contains(names, origin) {
				names = append(names, origin)
			}
		}
	}
	return names
}

// withoutUnusedValues leaves out what is read for a value that a WITH gives a name
// and nothing uses after that. Where the WITH counts or compares its rows, the
// value has a use there.
func withoutUnusedValues(statement cypherantlr.SyntaxNode, reads []mutationRead) []mutationRead {
	last, everything := make(map[string]int), 0
	var values [][2]int
	var names []string
	statement.Walk(func(node cypherantlr.SyntaxNode) func() {
		at, end := node.Span()
		switch node.Rule() {
		case cypherantlr.CypherParserRULE_symbol:
			last[syntaxSymbolName(node)] = max(last[syntaxSymbolName(node)], at)
		case cypherantlr.CypherParserRULE_projectionItems:
			if _, all := node.DirectToken(cypherantlr.CypherLexerMULT); all {
				everything = max(everything, end)
			}
		case cypherantlr.CypherParserRULE_callSubquery:
			if scope := node.Text(); strings.Contains(scope[:strings.IndexByte(scope+"{", '{')], "*") {
				everything = max(everything, end)
			}
		case cypherantlr.CypherParserRULE_withSt:
			items := node.ChildRule(cypherantlr.CypherParserRULE_projectionBody).ChildRule(cypherantlr.CypherParserRULE_projectionItems)
			if _, distinct := node.ChildRule(cypherantlr.CypherParserRULE_projectionBody).DirectToken(cypherantlr.CypherLexerDISTINCT); distinct || !items.Valid() || syntaxAggregates(items) {
				return nil
			}
			for _, item := range syntaxChildren(items, cypherantlr.CypherParserRULE_projectionItem) {
				if name := item.ChildRule(cypherantlr.CypherParserRULE_symbol); name.Valid() {
					from, _ := item.Span()
					given, _ := name.Span()
					values, names = append(values, [2]int{from, given}), append(names, syntaxSymbolName(name))
				}
			}
		}
		return nil
	})
	return slices.DeleteFunc(reads, func(read mutationRead) bool {
		for index, value := range values {
			if read.at >= value[0] && read.at < value[1] && last[names[index]] <= value[1] && everything <= value[1] {
				return true
			}
		}
		return false
	})
}

// syntaxAggregates reports whether a projection has a function that takes several
// rows together. One that is not built in can be such a function.
func syntaxAggregates(items cypherantlr.SyntaxNode) (aggregates bool) {
	items.Walk(func(node cypherantlr.SyntaxNode) func() {
		switch node.Rule() {
		case cypherantlr.CypherParserRULE_countAll:
			aggregates = true
		case cypherantlr.CypherParserRULE_functionInvocation:
			aggregates = aggregates || aggregateCallName(syntaxCallName(node))
		}
		return nil
	})
	return aggregates
}

// weighs reports whether what stands at an offset is in a subquery that answers an
// expression: EXISTS, COUNT or COLLECT.
func (plan *mutationReadPlan) weighs(at int) bool {
	return slices.ContainsFunc(plan.answers, func(answer [2]int) bool { return at >= answer[0] && at < answer[1] })
}

// matchesByName reports whether a MATCH reads nothing beside the nodes and
// relationships of its pattern, one for each element: no path with a length of its
// own, no subquery and no function that finds a node.
func matchesByName(clause cypherantlr.SyntaxNode) bool {
	named := true
	clause.Walk(func(node cypherantlr.SyntaxNode) func() {
		switch node.Rule() {
		case cypherantlr.CypherParserRULE_subqueryExist, cypherantlr.CypherParserRULE_countSubquery, cypherantlr.CypherParserRULE_collectSubquery,
			cypherantlr.CypherParserRULE_patternComprehension, cypherantlr.CypherParserRULE_relationshipsChainPattern,
			cypherantlr.CypherParserRULE_pathFunction, cypherantlr.CypherParserRULE_pathSelector, cypherantlr.CypherParserRULE_quantifiedPath,
			cypherantlr.CypherParserRULE_relationshipQuantifier, cypherantlr.CypherParserRULE_rangeLit:
			named = false
		case cypherantlr.CypherParserRULE_functionInvocation:
			switch name := syntaxCallName(node); {
			case strings.Contains(name, "."), name == "startnode", name == "endnode", name == "shortestpath", name == "allshortestpaths", name == "":
				named = false
			}
		}
		return nil
	})
	return named
}

// collect are the names of the reads that counts lets pass, nil when one of them
// is of the whole entity, and whether there is any.
func (plan *mutationReadPlan) collect(counts func(read mutationRead) bool) (names *storage.MutationReadNames, any bool) {
	return plan.collectSites(nil, counts)
}

// collectSites filters compiler ordinals before names are unioned. A nil selector
// is the unchanged legacy collection path.
func (plan *mutationReadPlan) collectSites(selected func(int) bool, counts func(mutationRead) bool) (names *storage.MutationReadNames, any bool) {
	names = &storage.MutationReadNames{}
	for ordinal, read := range plan.reads {
		if selected != nil && !selected(ordinal) || !counts(read) {
			continue
		}
		any = true
		switch read.kind {
		case mutationReadProperty:
			names.Properties = append(names.Properties, read.name)
		case mutationReadLabel:
			names.Labels = append(names.Labels, read.name)
		case mutationReadLabels:
			names.AllLabels = true
		case mutationReadWhole:
			return nil, true
		}
	}
	compactMutationReadNames(names)
	return names, any
}

func compactMutationReadNames(names *storage.MutationReadNames) {
	for _, list := range [...]*[]string{&names.Properties, &names.Labels} {
		slices.Sort(*list)
		*list = slices.Compact(*list)
	}
}

// mutationReadReader walks a statement once, in token order.
type mutationReadReader struct {
	plan *mutationReadPlan
	// writes marks names the statement writes: a CREATE pattern's labels and
	// keys, a SET item's labels.
	writes bool
	// procedure is the one whose call is read.
	procedure string
	// tracing makes holders visit where a value comes from (origin).
	tracing bool
}

// changes reports whether a clause can write by itself.
func (r *mutationReadReader) changes(clause cypherantlr.SyntaxNode) bool {
	switch clause.Rule() {
	case cypherantlr.CypherParserRULE_mergeSt, cypherantlr.CypherParserRULE_createSt, cypherantlr.CypherParserRULE_setSt,
		cypherantlr.CypherParserRULE_removeSt, cypherantlr.CypherParserRULE_deleteSt, cypherantlr.CypherParserRULE_foreachSt:
		return true
	case cypherantlr.CypherParserRULE_queryCallSt, cypherantlr.CypherParserRULE_standaloneCall:
		procedure, found := globalProcedureRegistry.Get(r.procedure)
		return !found || procedure.User || procedure.Spec.writes() || procedure.Spec.Mode == "" || procedure.Spec.ExecutesStatements
	}
	return false
}

func (r *mutationReadReader) read(node cypherantlr.SyntaxNode, kind mutationReadKind, name, variable string) {
	at, _ := node.Span()
	r.plan.reads = append(r.plan.reads, mutationRead{kind: kind, name: strings.Clone(name), at: at, variable: strings.Clone(variable)})
}

func (r *mutationReadReader) walk(node cypherantlr.SyntaxNode) {
	if !node.Valid() || node.Rule() < 0 {
		return
	}
	outer := *r
	defer func() { *r = outer }()
	switch node.Rule() {
	case cypherantlr.CypherParserRULE_matchSt, cypherantlr.CypherParserRULE_mergeSt, cypherantlr.CypherParserRULE_createSt,
		cypherantlr.CypherParserRULE_setSt, cypherantlr.CypherParserRULE_removeSt, cypherantlr.CypherParserRULE_deleteSt,
		cypherantlr.CypherParserRULE_foreachSt, cypherantlr.CypherParserRULE_withSt, cypherantlr.CypherParserRULE_returnSt,
		cypherantlr.CypherParserRULE_unwindSt, cypherantlr.CypherParserRULE_letSt, cypherantlr.CypherParserRULE_forSt,
		cypherantlr.CypherParserRULE_callSubquery, cypherantlr.CypherParserRULE_queryCallSt, cypherantlr.CypherParserRULE_standaloneCall:
		r.writes = node.Rule() == cypherantlr.CypherParserRULE_createSt
		if name := node.ChildRule(cypherantlr.CypherParserRULE_invocationName); name.Valid() {
			r.procedure = name.QualifiedName()
		}
		if node.Rule() == cypherantlr.CypherParserRULE_matchSt {
			from, to := node.Span()
			r.plan.matches[[2]int{from, to}] = matchesByName(node)
		}
		if r.changes(node) {
			_, end := node.Span()
			r.plan.lastWrite = max(r.plan.lastWrite, end)
		}
	case cypherantlr.CypherParserRULE_subqueryExist, cypherantlr.CypherParserRULE_countSubquery, cypherantlr.CypherParserRULE_collectSubquery,
		cypherantlr.CypherParserRULE_patternComprehension, cypherantlr.CypherParserRULE_relationshipsChainPattern:
		r.writes = false
		from, to := node.Span()
		r.plan.answers = append(r.plan.answers, [2]int{from, to})
	}
	gives := false
	switch node.Rule() {
	case cypherantlr.CypherParserRULE_patternPart, cypherantlr.CypherParserRULE_lhs:
		// A path holds the elements of its pattern, which have names of their own.
		r.bind(node.ChildRule(cypherantlr.CypherParserRULE_symbol))
		r.from(node.ChildRule(cypherantlr.CypherParserRULE_symbol), "")
	case cypherantlr.CypherParserRULE_nodePattern, cypherantlr.CypherParserRULE_relationDetail, cypherantlr.CypherParserRULE_relationshipEndpoint:
		r.element(node)
		return
	case cypherantlr.CypherParserRULE_setItem, cypherantlr.CypherParserRULE_removeItem:
		r.assignment(node)
		return
	case cypherantlr.CypherParserRULE_unwindSt, cypherantlr.CypherParserRULE_forSt, cypherantlr.CypherParserRULE_letItem,
		cypherantlr.CypherParserRULE_projectionItem, cypherantlr.CypherParserRULE_foreachSt, cypherantlr.CypherParserRULE_filterExpression,
		cypherantlr.CypherParserRULE_loadCSVSt:
		gives = true
	case cypherantlr.CypherParserRULE_reduceExpression, cypherantlr.CypherParserRULE_allReduceExpression:
		for _, symbol := range syntaxChildren(node, cypherantlr.CypherParserRULE_symbol) {
			r.bind(symbol)
			r.plan.aliases[strings.Clone(syntaxSymbolName(symbol))] = struct{}{}
			r.plan.depths[strings.Clone(syntaxSymbolName(symbol))] = mutationAnyDepth
		}
	case cypherantlr.CypherParserRULE_yieldItem:
		// What a procedure returned the row that has it depends on as a whole
		// (pipelineAttachYieldedSources).
		symbols := syntaxChildren(node, cypherantlr.CypherParserRULE_symbol)
		r.plan.procedures = globalProcedureRegistry.generation.Load()
		if name := symbols[len(symbols)-1]; procedureColumnHoldsEntity(r.procedure, syntaxSymbolName(symbols[0])) {
			r.bind(name)
			r.from(name, "")
			r.plan.depths[strings.Clone(syntaxSymbolName(name))] = mutationAnyDepth
		} else {
			r.plan.values[strings.Clone(syntaxSymbolName(name))] = struct{}{}
		}
	case cypherantlr.CypherParserRULE_propertyExpression, cypherantlr.CypherParserRULE_listExpression:
		r.access(node)
	case cypherantlr.CypherParserRULE_mapProjectionItem:
		projected := ""
		if parent, ok := node.Parent(); ok {
			projected = syntaxSymbolName(parent.ChildRule(cypherantlr.CypherParserRULE_symbol))
		}
		if _, dot := node.DirectToken(cypherantlr.CypherLexerDOT); dot {
			if name := node.ChildRule(cypherantlr.CypherParserRULE_name); name.Valid() {
				r.read(node, mutationReadProperty, normalizePropertyKey(name.Text()), projected)
			} else {
				r.read(node, mutationReadWhole, "", projected)
			}
		}
	case cypherantlr.CypherParserRULE_labelExpression:
		tested := ""
		if value, ok := node.Parent(); ok && value.Rule() == cypherantlr.CypherParserRULE_propertyOrLabelExpression {
			tested = syntaxBareName(value.Child(0))
		}
		r.labels(node, tested)
		return
	}
	for index := 0; index < node.ChildCount(); index++ {
		child := node.Child(index)
		r.walk(child)
		if gives && child.Rule() == cypherantlr.CypherParserRULE_expression {
			// The names in the value are known now, and what follows can use this one.
			r.give(node.ChildRule(cypherantlr.CypherParserRULE_symbol), child)
			gives = false
		}
	}
	switch node.Rule() {
	case cypherantlr.CypherParserRULE_reduceExpression, cypherantlr.CypherParserRULE_allReduceExpression:
		for _, symbol := range syntaxChildren(node, cypherantlr.CypherParserRULE_symbol) {
			for _, value := range syntaxChildren(node, cypherantlr.CypherParserRULE_expression) {
				r.origin(symbol, value)
			}
		}
	case cypherantlr.CypherParserRULE_functionInvocation:
		r.function(node)
	case cypherantlr.CypherParserRULE_queryCallSt, cypherantlr.CypherParserRULE_standaloneCall:
		if _, writes := vectorPropertyProcedures[syntaxCallName(node)]; !writes {
			r.whole(node.ChildRule(cypherantlr.CypherParserRULE_parenExpressionChain))
		}
	}
}

// bind notes that a pattern or a YIELD gives an entity a name.
func (r *mutationReadReader) bind(symbol cypherantlr.SyntaxNode) {
	if name := strings.Clone(syntaxSymbolName(symbol)); name != "" {
		r.plan.entities[name] = struct{}{}
		at, _ := symbol.Span()
		r.plan.bound[name] = append(r.plan.bound[name], at)
	}
}

// from notes that what a name holds can be from another name, or from elsewhere.
func (r *mutationReadReader) from(symbol cypherantlr.SyntaxNode, origin string) {
	name := syntaxSymbolName(symbol)
	if r.plan.origins[name] == nil {
		r.plan.origins[strings.Clone(name)] = make(map[string]struct{})
	}
	r.plan.origins[name][strings.Clone(origin)] = struct{}{}
}

// origin notes where a value that a name holds can come from. A function that is not
// known to hand on what it is given can find other entities than that.
func (r *mutationReadReader) origin(symbol, value cypherantlr.SyntaxNode) {
	r.tracing = true
	r.holders(value, func(origin string) { r.from(symbol, origin) })
	r.tracing = false
}

// callHandsOn reports whether what a function returns is, or is made of, what it is
// given.
func callHandsOn(name string) bool {
	if name == "min" || name == "max" || callHandsOnArgument(name) {
		return true
	}
	for _, library := range [...]string{"apoc.coll.", "apoc.map.", "apoc.convert.", "apoc.text."} {
		if strings.HasPrefix(name, library) {
			return true
		}
	}
	return false
}

// give notes that a value gets a name.
func (r *mutationReadReader) give(symbol, value cypherantlr.SyntaxNode) {
	name := strings.Clone(syntaxSymbolName(symbol))
	r.origin(symbol, value)
	if name != "" {
		at, _ := symbol.Span()
		r.plan.bound[name] = append(r.plan.bound[name], at)
	}
	if depth := r.depth(value); depth > r.plan.depths[name] {
		r.plan.depths[name] = depth
	}
	switch {
	case name == "":
	case r.entity(value):
		r.plan.entities[name], r.plan.aliases[name] = struct{}{}, struct{}{}
	case r.made(value):
		r.plan.aliases[name] = struct{}{}
	default:
		r.plan.values[name] = struct{}{}
	}
}

// procedureColumnHoldsEntity reports whether a column that a procedure yields can
// be a node, a relationship or a path, or hold one. Its declaration says so for a
// built-in one; one that was registered later can yield anything.
func procedureColumnHoldsEntity(procedure, column string) bool {
	registered, found := globalProcedureRegistry.Get(procedure)
	if !found || registered.User {
		return true
	}
	for _, declared := range procedureDeclaredReturns(registered.Spec) {
		if declared.Name != column {
			continue
		}
		kind := strings.TrimSpace(declared.Type)
		for strings.HasPrefix(kind, "LIST<") && strings.HasSuffix(kind, ">") {
			kind = kind[len("LIST<") : len(kind)-1]
		}
		switch kind {
		case "STRING", "INTEGER", "FLOAT", "BOOLEAN", "ZONED DATETIME":
			return false
		}
	}
	return true
}

// made reports whether a function that is not built in had a part in a value:
// what it returned can be anything.
func (r *mutationReadReader) made(value cypherantlr.SyntaxNode) bool {
	if !value.Valid() || value.Rule() < 0 {
		return false
	}
	switch value.Rule() {
	case cypherantlr.CypherParserRULE_name:
		return false
	case cypherantlr.CypherParserRULE_symbol:
		_, alias := r.plan.aliases[syntaxSymbolName(value)]
		return alias
	case cypherantlr.CypherParserRULE_functionInvocation:
		if strings.Contains(syntaxCallName(value), ".") {
			return true
		}
	}
	for index := 0; index < value.ChildCount(); index++ {
		if r.made(value.Child(index)) {
			return true
		}
	}
	return false
}

// whole reads the entities a value can be or hold as a whole.
func (r *mutationReadReader) whole(value cypherantlr.SyntaxNode) {
	r.holders(value, func(name string) { r.read(value, mutationReadWhole, "", name) })
}

func syntaxChildren(node cypherantlr.SyntaxNode, rule int) []cypherantlr.SyntaxNode {
	var children []cypherantlr.SyntaxNode
	for index := 0; node.Valid() && index < node.ChildCount(); index++ {
		if child := node.Child(index); child.Rule() == rule {
			children = append(children, child)
		}
	}
	return children
}

// element reads one node pattern or relationship detail. An anonymous one gets
// a name that no other has.
func (r *mutationReadReader) element(node cypherantlr.SyntaxNode) {
	symbol := node.ChildRule(cypherantlr.CypherParserRULE_symbol)
	r.bind(symbol)
	variable := syntaxSymbolName(symbol)
	labels, properties := node.ChildRule(cypherantlr.CypherParserRULE_nodeLabels), node.ChildRule(cypherantlr.CypherParserRULE_properties)
	where := node.ChildRule(cypherantlr.CypherParserRULE_where)
	if variable == "" {
		variable = generatedVariablePrefix + "read" + strconv.Itoa(node.ID())
	}
	r.labels(labels, variable)
	// No update changes a relationship's type: the commit compares it always.
	writes := r.writes
	r.writes = true
	r.labels(node.ChildRule(cypherantlr.CypherParserRULE_relationshipTypes), variable)
	r.writes = writes
	if entries := properties.Valid() && properties.ChildRule(cypherantlr.CypherParserRULE_mapLit).Valid(); entries {
		for _, pair := range syntaxChildren(properties.ChildRule(cypherantlr.CypherParserRULE_mapLit), cypherantlr.CypherParserRULE_mapPair) {
			if !r.writes {
				r.read(pair, mutationReadProperty, normalizePropertyKey(pair.ChildRule(cypherantlr.CypherParserRULE_name).Text()), variable)
			}
			r.walk(pair.ChildRule(cypherantlr.CypherParserRULE_expression))
		}
	} else if properties.Valid() && !r.writes {
		r.read(properties, mutationReadWhole, "", variable)
	}
	r.walk(where)
}

// labels reads a label test.
func (r *mutationReadReader) labels(test cypherantlr.SyntaxNode, variable string) {
	if !test.Valid() {
		return
	}
	read := func(kind mutationReadKind, name string) {
		if !r.writes {
			r.read(test, kind, name, variable)
		}
	}
	var visit func(cypherantlr.SyntaxNode)
	visit = func(part cypherantlr.SyntaxNode) {
		switch {
		case part.Rule() == cypherantlr.CypherParserRULE_name:
			read(mutationReadLabel, normalizePropertyKey(part.Text()))
			return
		case part.Rule() == cypherantlr.CypherParserRULE_dynamicLabel:
			read(mutationReadLabels, "")
			r.walk(part.ChildRule(cypherantlr.CypherParserRULE_expression))
			return
		case part.IsToken(cypherantlr.CypherLexerMOD):
			read(mutationReadLabels, "")
		}
		for index := 0; index < part.ChildCount(); index++ {
			visit(part.Child(index))
		}
	}
	visit(test)
}

// assignment reads a SET or REMOVE item: its target's own property or label is
// written, everything else in it is read.
func (r *mutationReadReader) assignment(item cypherantlr.SyntaxNode) {
	value := item.ChildRule(cypherantlr.CypherParserRULE_expression)
	r.walk(value)
	target := item.ChildRule(cypherantlr.CypherParserRULE_propertyExpression)
	dynamic := item.ChildRule(cypherantlr.CypherParserRULE_dynamicPropertyExpression)
	if dynamic.Valid() {
		r.walk(dynamic.ChildRule(cypherantlr.CypherParserRULE_expression))
		target = dynamic.ChildRule(cypherantlr.CypherParserRULE_propertyExpression)
	}
	if target.Valid() {
		r.walk(target.ChildRule(cypherantlr.CypherParserRULE_atom))
	}
	r.writes = true
	r.labels(item.ChildRule(cypherantlr.CypherParserRULE_nodeLabels), "")
	r.writes = false
	// SET n = … and SET n += …; the grammar reads n as a value without a key. The
	// entries of a map that is written out are values, and no entity is one.
	replaces := !dynamic.Valid() && (!target.Valid() || len(syntaxChildren(target, cypherantlr.CypherParserRULE_name)) == 0)
	if replaces && !syntaxOnly(value, cypherantlr.CypherParserRULE_mapLit).Valid() {
		r.whole(value)
	}
}

// access reads the keys written after a value: value.name, value['name']. A
// computed key can be any.
func (r *mutationReadReader) access(node cypherantlr.SyntaxNode) {
	base := node.ChildRule(cypherantlr.CypherParserRULE_atom)
	if parent, ok := node.Parent(); ok && !base.Valid() {
		base = parent.Child(0)
	}
	if holds := false; syntaxBareName(base) == "" {
		r.tracing = true
		r.holders(base, func(string) { holds = true })
		r.tracing = false
		if !holds {
			return // Of a map of values: properties(n).name, $row.name.
		}
	}
	variable := syntaxBareName(node.ChildRule(cypherantlr.CypherParserRULE_atom))
	for _, name := range syntaxChildren(node, cypherantlr.CypherParserRULE_name) {
		r.read(node, mutationReadProperty, normalizePropertyKey(name.Text()), variable)
	}
	_, subscript := node.DirectToken(cypherantlr.CypherLexerLBRACK)
	_, slice := node.DirectToken(cypherantlr.CypherLexerRANGE)
	parent, ok := node.Parent()
	if !subscript || slice || !ok {
		return
	}
	value := parent.Child(0)
	if callReturnsList(syntaxCallName(syntaxOnly(value, cypherantlr.CypherParserRULE_functionInvocation))) {
		return // What stands in the brackets counts its elements.
	}
	key := node.ChildRule(cypherantlr.CypherParserRULE_expression).Text()
	if name, known := subscriptPropertyName(key); known {
		r.read(node, mutationReadProperty, name, syntaxBareName(value))
	} else if _, err := strconv.ParseInt(strings.TrimSpace(key), 10, 64); err != nil {
		r.whole(value)
	}
}

// What a call reads of an entity that it is given, pipelineCallInputOf and what belongs
// to it say, for the scan that loads the entity as for this plan. These tables have only
// what they cannot say, since no function is registered under these names.

// handingOnCalls hand on an entity, or those of a path, without reading it. Those that
// are true return a list.
var handingOnCalls = map[string]bool{
	"nodes": true, "relationships": true, "rels": true, "startnode": false, "endnode": false,
	"shortestpath": false, "allshortestpaths": false, "min": false, "max": false,
}

// numberCalls take numbers: what they are given is no entity.
var numberCalls = map[string]struct{}{
	"sum": {}, "avg": {}, "stdev": {}, "stdevp": {}, "percentilecont": {}, "percentiledisc": {},
	"abs": {}, "ceil": {}, "floor": {}, "round": {}, "sign": {}, "sqrt": {},
}

// vectorPropertyProcedures write the property they are given, and read none.
var vectorPropertyProcedures = map[string]struct{}{
	"db.create.setnodevectorproperty": {}, "db.create.setrelationshipvectorproperty": {}, "db.create.setvectorproperty": {},
}

// structuralReadOf is the structural contract of a call, or none.
func structuralReadOf(name string) pipelineStructuralRead {
	if pipelineCallInputOf(name) != pipelineCallStructural {
		return pipelineStructuralUnknown
	}
	return pipelineStructuralReads[name]
}

// callHandsOnArgument reports whether a call returns what it is given, or elements of it.
func callHandsOnArgument(name string) bool {
	switch structuralReadOf(name) {
	case pipelineStructuralElement, pipelineStructuralElements, pipelineStructuralCoalesce:
		return true
	}
	return false
}

// callReturnsList reports whether a call is known to return a list.
func callReturnsList(name string) bool {
	return handingOnCalls[name] || structuralReadOf(name) == pipelineStructuralElements
}

// callReturnsNoEntity reports whether what a call returns is known to hold none.
func callReturnsNoEntity(name string) bool {
	switch structuralReadOf(name) {
	case pipelineStructuralCardinality, pipelineStructuralKeySet, pipelineStructuralProperties:
		return true
	}
	return name == "exists" || pipelineCallInputOf(name) == pipelineCallHeader
}

// callReadOf is what a call reads of an entity that it is given.
func callReadOf(name string) pipelineNodeObservation {
	if _, handsOn := handingOnCalls[name]; handsOn || name == "exists" || callHandsOnArgument(name) {
		return pipelineNodeUnobserved
	}
	if structuralReadOf(name) == pipelineStructuralCardinality {
		return pipelineNodeCardinality
	}
	if pipelineCallInputOf(name) == pipelineCallHeader {
		return pipelineHeaderRead(name, false)
	}
	return pipelineNodeBody
}

// function reads a call: an entity handed to one that is not known to read
// less is read as a whole.
func (r *mutationReadReader) function(node cypherantlr.SyntaxNode) {
	name := syntaxCallName(node)
	arguments := node.ChildRule(cypherantlr.CypherParserRULE_expressionChain)
	if pipelineCallInputOf(name) == pipelineCallFullVisible {
		r.read(node, mutationReadWhole, "", "")
		return
	}
	if _, number := numberCalls[name]; number {
		return
	}
	switch callReadOf(name) {
	case pipelineNodeHeader:
		r.holders(arguments, func(name string) { r.read(node, mutationReadLabels, "", name) })
	case pipelineNodeBody:
		r.whole(arguments)
	}
}

// entity reports whether a value can be or hold an entity.
func (r *mutationReadReader) entity(value cypherantlr.SyntaxNode) (holds bool) {
	r.holders(value, func(string) { holds = true })
	return holds
}

// holders visits the names whose entities a value can be or hold: it mentions
// the name other than to read a stored property or label of it, to count it or
// to compare it. A value that finds entities by itself has the empty name.
func (r *mutationReadReader) holders(node cypherantlr.SyntaxNode, visit func(name string)) {
	if !node.Valid() || node.Rule() < 0 {
		return
	}
	switch node.Rule() {
	case cypherantlr.CypherParserRULE_symbol:
		name := syntaxSymbolName(node)
		_, entity := r.plan.entities[name]
		_, alias := r.plan.aliases[name]
		_, value := r.plan.values[name]
		if entity || !alias && !value || r.tracing && alias {
			visit(name)
		}
		return
	case cypherantlr.CypherParserRULE_filterWith:
		return // any(x IN list WHERE …) is true or false.
	case cypherantlr.CypherParserRULE_filterExpression:
		r.holders(node.ChildRule(cypherantlr.CypherParserRULE_expression), visit)
		return
	case cypherantlr.CypherParserRULE_listComprehension:
		if element := node.ChildRule(cypherantlr.CypherParserRULE_expression); element.Valid() {
			r.holders(element, visit)
			return
		}
	case cypherantlr.CypherParserRULE_caseExpression:
		for index := 1; index < node.ChildCount(); index++ {
			if before := node.Child(index - 1); before.IsToken(cypherantlr.CypherLexerTHEN) || before.IsToken(cypherantlr.CypherLexerELSE) {
				r.holders(node.Child(index), visit)
			}
		}
		return
	case cypherantlr.CypherParserRULE_mapProjection:
		// n {.x} holds values of n, and n {m, k: v} what m and v do.
		for _, item := range syntaxChildren(node, cypherantlr.CypherParserRULE_mapProjectionItem) {
			if _, dot := item.DirectToken(cypherantlr.CypherLexerDOT); !dot {
				r.holders(item, visit)
			}
		}
		return
	case cypherantlr.CypherParserRULE_pathFunction:
		if r.tracing {
			visit("")
			return
		}
	case cypherantlr.CypherParserRULE_propertyExpression:
		// A stored property holds no entity; the entry of a map can.
		atom := node.ChildRule(cypherantlr.CypherParserRULE_atom)
		if keys := len(syntaxChildren(node, cypherantlr.CypherParserRULE_name)); keys == 0 || keys <= r.depth(atom) {
			r.holders(atom, visit)
		}
		return
	case cypherantlr.CypherParserRULE_propertyOrLabelExpression:
		if len(syntaxChildren(node, cypherantlr.CypherParserRULE_labelExpression)) != 0 {
			return
		}
	case cypherantlr.CypherParserRULE_atomicExpression:
		if node.ChildRule(cypherantlr.CypherParserRULE_nullExpression).Valid() || node.ChildRule(cypherantlr.CypherParserRULE_stringExpression).Valid() {
			return
		}
		// list[0].name reads a property, and so does nodes(path)[0].name.
		keys, base := 0, node.ChildRule(cypherantlr.CypherParserRULE_propertyOrLabelExpression)
		for _, access := range syntaxChildren(node, cypherantlr.CypherParserRULE_listExpression) {
			if _, in := access.DirectToken(cypherantlr.CypherLexerIN); in {
				return
			}
			keys += len(syntaxChildren(access, cypherantlr.CypherParserRULE_name))
		}
		if keys == 0 || keys <= r.depth(base) {
			r.holders(base, visit)
		}
		return
	case cypherantlr.CypherParserRULE_expression, cypherantlr.CypherParserRULE_xorExpression, cypherantlr.CypherParserRULE_andExpression,
		cypherantlr.CypherParserRULE_notExpression, cypherantlr.CypherParserRULE_comparisonExpression, cypherantlr.CypherParserRULE_multDivExpression:
		if node.ChildCount() > 1 {
			return
		}
	case cypherantlr.CypherParserRULE_name, cypherantlr.CypherParserRULE_parameter, cypherantlr.CypherParserRULE_subqueryExist, cypherantlr.CypherParserRULE_countSubquery:
		return
	case cypherantlr.CypherParserRULE_functionInvocation:
		name := syntaxCallName(node)
		if callReturnsNoEntity(name) {
			return
		}
		held := false
		r.holders(node.ChildRule(cypherantlr.CypherParserRULE_expressionChain), func(name string) { held = true; visit(name) })
		if r.tracing && (pipelineCallInputOf(name) == pipelineCallFullVisible || held && !callHandsOn(name)) {
			visit("")
		}
		return
	case cypherantlr.CypherParserRULE_collectSubquery:
		r.returned(node, visit)
		return
	case cypherantlr.CypherParserRULE_patternComprehension:
		r.holders(node.ChildRule(cypherantlr.CypherParserRULE_expression), visit)
		return
	}
	for index := 0; index < node.ChildCount(); index++ {
		r.holders(node.Child(index), visit)
	}
}

// mutationAnyDepth is that of a value nothing is known of.
const mutationAnyDepth = math.MaxInt32

// depth is how many maps can lie around an entity in a value: none in n and [n],
// one in {n: n}. After more keys than that, a value is a stored property.
func (r *mutationReadReader) depth(value cypherantlr.SyntaxNode) int {
	if !value.Valid() || value.Rule() < 0 {
		return 0
	}
	switch value.Rule() {
	case cypherantlr.CypherParserRULE_symbol:
		return r.plan.depths[syntaxSymbolName(value)]
	case cypherantlr.CypherParserRULE_name:
		return 0
	case cypherantlr.CypherParserRULE_functionInvocation:
		if strings.Contains(syntaxCallName(value), ".") {
			return mutationAnyDepth
		}
	}
	depth := 0
	for index := 0; index < value.ChildCount(); index++ {
		depth = max(depth, r.depth(value.Child(index)))
	}
	if rule := value.Rule(); depth < mutationAnyDepth && (rule == cypherantlr.CypherParserRULE_mapLit || rule == cypherantlr.CypherParserRULE_mapProjection) {
		depth++
	}
	return depth
}

// returned visits the names whose entities a subquery can return.
func (r *mutationReadReader) returned(node cypherantlr.SyntaxNode, visit func(name string)) {
	if !node.Valid() || node.Rule() < 0 {
		return
	}
	if node.Rule() == cypherantlr.CypherParserRULE_projectionItems {
		if parent, ok := node.Parent(); ok {
			if clause, ok := parent.Parent(); ok && clause.Rule() != cypherantlr.CypherParserRULE_returnSt {
				return
			}
		}
		if _, all := node.DirectToken(cypherantlr.CypherLexerMULT); all {
			visit("")
		}
		for _, item := range syntaxChildren(node, cypherantlr.CypherParserRULE_projectionItem) {
			r.holders(item.ChildRule(cypherantlr.CypherParserRULE_expression), visit)
		}
		return
	}
	for index := 0; index < node.ChildCount(); index++ {
		switch child := node.Child(index); child.Rule() {
		case cypherantlr.CypherParserRULE_subqueryExist, cypherantlr.CypherParserRULE_countSubquery, cypherantlr.CypherParserRULE_collectSubquery, cypherantlr.CypherParserRULE_callSubquery:
			// What this returns is not the subquery's own.
		default:
			r.returned(child, visit)
		}
	}
}

// syntaxCallName is the lower-case name of a function or procedure call. A
// call with a syntax of its own, trim(BOTH ' ' FROM x), has none.
func syntaxCallName(call cypherantlr.SyntaxNode) string {
	if name := call.ChildRule(cypherantlr.CypherParserRULE_invocationName); name.Valid() {
		return strings.ToLower(name.QualifiedName())
	}
	return ""
}

// syntaxBareName is the name node consists of, or empty.
func syntaxBareName(node cypherantlr.SyntaxNode) string {
	return syntaxSymbolName(syntaxOnly(node, cypherantlr.CypherParserRULE_symbol))
}

// syntaxOnly is the node of rule that node consists of, or none.
func syntaxOnly(node cypherantlr.SyntaxNode, rule int) cypherantlr.SyntaxNode {
	for node.Valid() && node.Rule() >= 0 {
		if node.Rule() == rule {
			return node
		}
		if node.ChildCount() != 1 {
			break
		}
		node = node.Child(0)
	}
	return cypherantlr.SyntaxNode{}
}

// mutationReads is where a writing statement stands. The clause that now writes is
// the text from start to end; what is read before decided chose that it runs for a
// row: all that stands before the clause, and the pattern of a MERGE. While no clause
// writes, decided and end are the statement's end.
type mutationReads struct {
	plan                *mutationReadPlan
	start, decided, end int
	// run is how far the statement has come, before how far it had come when this
	// clause began, and rows how many rows the clause has begun.
	run          *mutationRun
	before, rows int
	// outer is the statement that runs this one as a text of its own, or nil.
	outer *mutationReads
}

// A mutationRun is how far a statement has come in its text: up to reached, and up to
// before when the clause that now runs began. A CALL { … } or a FOREACH goes back for
// each row.
type mutationRun struct{ before, reached int }

func (run *mutationRun) enter(to int) {
	run.before, run.reached = run.reached, max(run.reached, to)
}

// beginRow notes that the clause begins another row: it locks what it writes of it,
// and then reads.
func (reads *mutationReads) beginRow() {
	if reads != nil {
		reads.rows++
	}
}

// readsAfterLock reports whether what the text reads at an offset is read after the
// row that the clause has now begun was locked, by this row and by all before it. own
// is that it is read through a name whose entity the clause locks for each row, and
// held that whatever holds the entity has got the state that the lock found.
func (reads *mutationReads) readsAfterLock(at int, own, held bool) bool {
	if at < reads.end {
		return at >= reads.decided && (own || held && reads.rows <= 1 && at >= reads.before)
	}
	return at >= reads.before && (own || held)
}

type mutationReadsKey struct{}

func mutationReadsOf(ctx context.Context) *mutationReads {
	reads, _ := ctx.Value(mutationReadsKey{}).(*mutationReads)
	return reads
}

// patternElementPrefixIn begins the names that the statement ctx runs in gives to
// the anonymous elements of its patterns.
func patternElementPrefixIn(ctx context.Context) string {
	prefix := patternElementPrefix
	for reads := mutationReadsOf(ctx); reads != nil; reads = reads.outer {
		if reads.plan != nil && len(reads.plan.elements) > len(prefix) {
			prefix = reads.plan.elements
		}
	}
	return prefix
}

// mutationReadPlanOf is the plan of the statement that clause belongs to: the one that
// the statement in ctx began with, for as long as it runs. Another client can have put
// another one in the cache since, and what was read with one plan has no place in it.
func mutationReadPlanOf(ctx context.Context, clause cypherantlr.SyntaxNode) *mutationReadPlan {
	if clause.Valid() {
		for reads := mutationReadsOf(ctx); reads != nil; reads = reads.outer {
			if reads.plan != nil && reads.plan.identity == clause.Identity() {
				return reads.plan
			}
		}
	}
	return mutationReadPlanFor(clause)
}

// withMutationStatement is ctx for the clauses of a statement, or of a text of
// its own that a statement runs.
func withMutationStatement(ctx context.Context, clauses []pipelineClause) context.Context {
	if !pipelineMutationSourcesEnabled(ctx) {
		return ctx
	}
	outer := mutationReadsOf(ctx)
	reads := &mutationReads{decided: mutationStatementEnd, end: mutationStatementEnd, outer: outer, run: &mutationRun{}}
	for _, clause := range clauses {
		// A batch can lead with a MATCH put together from several.
		if reads.plan = mutationReadPlanOf(ctx, clause.syntax); reads.plan != nil {
			break
		}
	}
	if outer != nil && outer.plan == reads.plan {
		return ctx
	}
	return context.WithValue(withStatementReadScope(ctx, reads.plan), mutationReadsKey{}, reads)
}

// withMutationClause is ctx for the clauses, adjacent ones that run as one,
// while they run.
func withMutationClause(ctx context.Context, clauses ...pipelineClause) context.Context {
	if !pipelineMutationSourcesEnabled(ctx) || len(clauses) == 0 {
		return ctx
	}
	outer := mutationReadsOf(ctx)
	first, last := clauses[0], clauses[len(clauses)-1]
	reads := &mutationReads{plan: mutationReadPlanOf(ctx, first.syntax), decided: mutationStatementEnd, end: mutationStatementEnd, outer: outer}
	if outer != nil && outer.plan == reads.plan {
		reads.run = outer.run
	} else {
		reads.run = &mutationRun{before: mutationStatementEnd, reached: mutationStatementEnd}
	}
	reads.before = reads.run.before
	for reads.outer != nil && reads.outer.plan == reads.plan {
		reads.outer = reads.outer.outer
	}
	if reads.plan != nil && last.syntax.Valid() {
		reads.start, _ = first.syntax.Span()
		reads.decided = reads.start
		_, reads.end = last.syntax.Span()
		reads.run.reached = max(reads.run.reached, reads.end)
		if pattern := first.syntax.ChildRule(cypherantlr.CypherParserRULE_patternPart); first.kind == pipelineClauseMerge && pattern.Valid() {
			_, reads.decided = pattern.Span()
		}
		if first.kind == pipelineClauseDelete || first.kind == pipelineClauseCall {
			reads.decided = reads.end // They evaluate their arguments before they lock.
		}
	}
	return context.WithValue(ctx, mutationReadsKey{}, reads)
}
