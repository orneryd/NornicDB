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
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A mutationReadPlan is what the text of one statement reads of nodes and
// relationships: the property keys and labels it names. The commit compares
// these on every entity a mutation depends on (N152-1039 / N152-1076).
//
// n.x names x for the entities a pattern bound to n, in the whole statement
// and wherever n is bound again. Under a name that was given to a value, such
// as WITH n AS m or the variable of a list, x counts for every entity, unless
// that value can hold none. Nothing follows which value a name holds. What a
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
	// yielded are the names a procedure's YIELD gave to what can hold an entity.
	// Any property can have been the reason why it returned that one.
	yielded map[string]struct{}
	// depths are how many maps can lie around an entity in what a name holds, for
	// the names where that is not 0 (mutationReadReader.depth).
	depths map[string]int
	// procedures is the generation of the procedures that yields were read with,
	// 0 without any.
	procedures uint64
	// known memoizes named.
	known sync.Map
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
	// name: the read then counts for every entity.
	variable string
}

const mutationStatementEnd = math.MaxInt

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
	if plan, cached := mutationReadPlans.get(identity); cached && (plan.procedures == 0 || plan.procedures == globalProcedureRegistry.generation.Load()) {
		return plan
	}
	plan := &mutationReadPlan{identity: identity, yielded: make(map[string]struct{}),
		entities: make(map[string]struct{}), aliases: make(map[string]struct{}), values: make(map[string]struct{}), depths: make(map[string]int)}
	reader := mutationReadReader{plan: plan}
	reader.walk(clause.Statement().Root())
	reads := plan.reads[:0]
	for _, read := range plan.reads {
		_, entity := plan.entities[read.variable]
		_, alias := plan.aliases[read.variable]
		_, value := plan.values[read.variable]
		if alias {
			read.variable = ""
		} else if value && !entity {
			continue
		}
		reads = append(reads, read)
	}
	plan.reads = reads
	mutationReadPlans.put(identity, plan)
	return plan
}

// named are what the statement reads before the offset until of an entity its
// row held under variable. Under a name that is no pattern variable, or none,
// every read of the statement can be of it. A statement without a plan reads
// whole entities.
func (plan *mutationReadPlan) named(until int, variable string) *storage.MutationReadNames {
	if plan == nil {
		return nil
	}
	type key struct {
		until    int
		variable string
	}
	if known, found := plan.known.Load(key{until, variable}); found {
		return known.(*storage.MutationReadNames)
	}
	names := plan.names(until, variable)
	plan.known.Store(key{until, strings.Clone(variable)}, names)
	return names
}

func (plan *mutationReadPlan) names(until int, variable string) *storage.MutationReadNames {
	names := &storage.MutationReadNames{}
	_, entity := plan.entities[variable]
	if _, alias := plan.aliases[variable]; alias || !entity {
		variable = ""
	}
	_, chosen := plan.yielded[variable]
	chosen = chosen || variable == "" && len(plan.yielded) != 0
	for _, read := range plan.reads {
		if read.at >= until || variable != "" && read.variable != "" && read.variable != variable {
			continue
		}
		if chosen {
			return nil
		}
		switch read.kind {
		case mutationReadProperty:
			names.Properties = append(names.Properties, read.name)
		case mutationReadLabel:
			names.Labels = append(names.Labels, read.name)
		case mutationReadLabels:
			names.AllLabels = true
		case mutationReadWhole:
			return nil
		}
	}
	for _, list := range [...]*[]string{&names.Properties, &names.Labels} {
		slices.Sort(*list)
		*list = slices.Compact(*list)
	}
	return names
}

// mutationReadReader walks a statement once, in token order.
type mutationReadReader struct {
	plan *mutationReadPlan
	// writes marks names the statement writes: a CREATE pattern's labels and
	// keys, a SET item's labels.
	writes bool
	// procedure is the one whose call is read.
	procedure string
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
	case cypherantlr.CypherParserRULE_subqueryExist, cypherantlr.CypherParserRULE_countSubquery, cypherantlr.CypherParserRULE_collectSubquery,
		cypherantlr.CypherParserRULE_patternComprehension, cypherantlr.CypherParserRULE_relationshipsChainPattern:
		r.writes = false
	}
	gives := false
	switch node.Rule() {
	case cypherantlr.CypherParserRULE_patternPart, cypherantlr.CypherParserRULE_lhs:
		r.bind(node.ChildRule(cypherantlr.CypherParserRULE_symbol))
	case cypherantlr.CypherParserRULE_nodePattern, cypherantlr.CypherParserRULE_relationDetail:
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
		symbols := syntaxChildren(node, cypherantlr.CypherParserRULE_symbol)
		r.plan.procedures = globalProcedureRegistry.generation.Load()
		if name := symbols[len(symbols)-1]; procedureColumnHoldsEntity(r.procedure, syntaxSymbolName(symbols[0])) {
			r.bind(name)
			r.plan.yielded[strings.Clone(syntaxSymbolName(name))] = struct{}{}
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
		r.labels(node, "")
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
	case cypherantlr.CypherParserRULE_functionInvocation:
		r.function(node)
	case cypherantlr.CypherParserRULE_queryCallSt, cypherantlr.CypherParserRULE_standaloneCall:
		if _, header := mutationHeaderCalls[syntaxCallName(node)]; !header {
			r.whole(node.ChildRule(cypherantlr.CypherParserRULE_parenExpressionChain))
		}
	}
}

// bind notes that a pattern or a YIELD gives an entity a name.
func (r *mutationReadReader) bind(symbol cypherantlr.SyntaxNode) {
	if name := strings.Clone(syntaxSymbolName(symbol)); name != "" {
		r.plan.entities[name] = struct{}{}
	}
}

// give notes that a value gets a name.
func (r *mutationReadReader) give(symbol, value cypherantlr.SyntaxNode) {
	name := strings.Clone(syntaxSymbolName(symbol))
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
	key := strings.TrimSpace(node.ChildRule(cypherantlr.CypherParserRULE_expression).Text())
	if name := decodeCypherStringLiteral(key); name != key {
		r.read(node, mutationReadProperty, name, syntaxBareName(value))
	} else if _, err := strconv.ParseInt(key, 10, 64); err != nil {
		r.whole(value)
	}
}

// mutationHeaderCalls take an entity without reading its properties or labels.
var mutationHeaderCalls = map[string]struct{}{
	"nodes": {}, "relationships": {}, "rels": {}, "startnode": {}, "endnode": {}, "shortestpath": {}, "allshortestpaths": {},
	"collect": {}, "count": {}, "exists": {}, "min": {}, "max": {}, "id": {}, "elementid": {}, "type": {},
	"size": {}, "length": {}, "head": {}, "last": {}, "tail": {}, "reverse": {}, "coalesce": {},
	// These write the property they are given.
	"db.create.setnodevectorproperty": {}, "db.create.setrelationshipvectorproperty": {}, "db.create.setvectorproperty": {},
}

// mutationNumberCalls take numbers: what they are given is no entity.
var mutationNumberCalls = map[string]struct{}{
	"sum": {}, "avg": {}, "stdev": {}, "stdevp": {}, "percentilecont": {}, "percentiledisc": {},
	"abs": {}, "ceil": {}, "floor": {}, "round": {}, "sign": {}, "sqrt": {},
}

// function reads a call: an entity handed to one that is not known to read
// less is read as a whole.
func (r *mutationReadReader) function(node cypherantlr.SyntaxNode) {
	name := syntaxCallName(node)
	arguments := node.ChildRule(cypherantlr.CypherParserRULE_expressionChain)
	if _, header := mutationHeaderCalls[name]; header {
		return
	}
	_, number := mutationNumberCalls[name]
	switch {
	case pipelineCallInputOf(name) == pipelineCallFullVisible:
		r.read(node, mutationReadWhole, "", "")
	case number:
	case name == "labels":
		r.holders(arguments, func(name string) { r.read(node, mutationReadLabels, "", name) })
	default:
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
		if entity || !alias && !value {
			visit(name)
		}
		return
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
		switch syntaxCallName(node) {
		case "count", "size", "length", "id", "elementid", "type", "labels", "keys", "exists":
			return
		}
		r.holders(node.ChildRule(cypherantlr.CypherParserRULE_expressionChain), visit)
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

// mutationReads is where a writing statement stands: what its text reads up to
// the clause that now runs. The clause's own text ends at end; what is read
// before decided chose that it runs for a row: all that stands before the
// clause, and the pattern of a MERGE. While no clause writes, both are the
// statement's end.
type mutationReads struct {
	plan         *mutationReadPlan
	decided, end int
	// outer is the statement that runs this one as a text of its own, or nil.
	outer *mutationReads
	// known memoizes names.
	known sync.Map
}

type mutationReadsKey struct{}

func mutationReadsOf(ctx context.Context) *mutationReads {
	reads, _ := ctx.Value(mutationReadsKey{}).(*mutationReads)
	return reads
}

// withMutationStatement is ctx for the clauses of a statement, or of a text of
// its own that a statement runs.
func withMutationStatement(ctx context.Context, clauses []pipelineClause) context.Context {
	if !pipelineMutationSourcesEnabled(ctx) {
		return ctx
	}
	outer := mutationReadsOf(ctx)
	reads := &mutationReads{decided: mutationStatementEnd, end: mutationStatementEnd, outer: outer}
	for _, clause := range clauses {
		// A batch can lead with a MATCH put together from several.
		if reads.plan = mutationReadPlanFor(clause.syntax); reads.plan != nil {
			break
		}
	}
	if outer != nil && outer.plan == reads.plan {
		return ctx
	}
	return context.WithValue(ctx, mutationReadsKey{}, reads)
}

// withMutationClause is ctx for the clauses, adjacent ones that run as one,
// while they run.
func withMutationClause(ctx context.Context, clauses ...pipelineClause) context.Context {
	if !pipelineMutationSourcesEnabled(ctx) || len(clauses) == 0 {
		return ctx
	}
	outer := mutationReadsOf(ctx)
	first, last := clauses[0], clauses[len(clauses)-1]
	reads := &mutationReads{plan: mutationReadPlanFor(first.syntax), decided: mutationStatementEnd, end: mutationStatementEnd, outer: outer}
	for reads.outer != nil && reads.outer.plan == reads.plan {
		reads.outer = reads.outer.outer
	}
	if reads.plan != nil && last.syntax.Valid() {
		reads.decided, _ = first.syntax.Span()
		_, reads.end = last.syntax.Span()
		if pattern := first.syntax.ChildRule(cypherantlr.CypherParserRULE_patternPart); first.kind == pipelineClauseMerge && pattern.Valid() {
			_, reads.decided = pattern.Span()
		}
	}
	return context.WithValue(ctx, mutationReadsKey{}, reads)
}

// names are what the commit compares of an entity the row held under variable:
// what chose the row (admission), or what the statement reads up to the end of
// the clause. nil stands for the whole entity.
func (reads *mutationReads) names(variable string, admission bool) *storage.MutationReadNames {
	if reads == nil {
		return nil
	}
	type key struct {
		variable  string
		admission bool
	}
	if known, found := reads.known.Load(key{variable, admission}); found {
		return known.(*storage.MutationReadNames)
	}
	until := reads.end
	if admission {
		until = reads.decided
	}
	names := reads.plan.named(until, variable)
	if reads.outer != nil {
		names = names.Union(reads.outer.names(variable, false))
	}
	reads.known.Store(key{variable, admission}, names)
	return names
}
