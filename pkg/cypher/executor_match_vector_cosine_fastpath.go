package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// cosineFunction is the call whose best values a vector index knows.
const cosineFunction = "vector.similarity.cosine"

// cosineSearch is a statement that orders what one MATCH finds by its likeness to a vector
// and takes the best:
//
//	MATCH (n:Label) [WHERE ...] RETURN ..., vector.similarity.cosine(n.p, $q) AS s ORDER BY s DESC LIMIT k
//	MATCH ()-[e:TYPE]->() WITH e, vector.similarity.cosine(e.p, $q) AS s [WHERE ...] RETURN ... ORDER BY s DESC LIMIT k
type cosineSearch struct {
	variable, property, query string
	label                     string // of the node, or the relationship's type
	relationship              bool
	// before runs over the hits ahead of the clause that orders and cuts, which is the
	// first of after. Both are the clauses of the statement as they are written.
	before, after []pipelineClause
	score         string   // the name of the score in the rows that reach after, or empty
	least         *float64 // the score that before asks for, or nil
	filtered      bool     // not every hit has to become a row
	scored        bool     // the statement leaves out what has no score
	plain         bool     // nothing that is worked out for a row up to there can fail
	// spare: a row behind those that the window takes changes nothing, so it can stay unread.
	// Only the score orders, no condition takes a row away, and nothing that is worked out
	// for a row, in the clause that orders either, can fail.
	spare bool
}

// bestByCosine is a source of rows for a statement: when a vector index knows the best of
// what its MATCH finds, they come from there, and the clauses in left run over them as they
// are written. Those work out everything that is returned, the scores too, order the rows
// and cut them as they do with the rows of any MATCH. What the index says of a score only
// decides whether its hits are enough. ok is false when they need not be, or when the
// index scores a hit otherwise than the function does now; the statement then runs as any
// other. run is the context that left runs in.
func (e *StorageExecutor) bestByCosine(ctx context.Context, clauses []pipelineClause) (run context.Context, rows []pipelineRow, scope map[string]struct{}, left []pipelineClause, ok bool, err error) {
	plan, admitted := e.cosineSearchOf(ctx, clauses)
	if !admitted {
		return ctx, nil, nil, nil, false, nil
	}
	// A transaction that has written is never answered by the index, which learns of its
	// changes when it is committed, nor is the view of another time.
	if transaction, inside := nativeTransactionView(e.getStorage(ctx)); inside && transaction.hasPendingCommitEffects() {
		return ctx, nil, nil, nil, false, nil
	}
	if viewport, _ := TemporalViewportFromContext(ctx); viewport.Enabled() {
		return ctx, nil, nil, nil, false, nil
	}
	window, known := e.clauseWindow(ctx, plan.after[0].text, nil)
	needed := window.prefix()
	if !known || !needed.known || needed.none() {
		return ctx, nil, nil, nil, false, nil
	}
	// A few more than needed, so that scores which are nearly equal do not stand at the edge.
	asked := chooseVectorCandidateLimit(util.SaturatingAdd(needed.rows, 10), plan.filtered)
	entity := storage.ConstraintEntityNode
	if plan.relationship {
		entity = storage.ConstraintEntityRelationship
	}
	indexName, indexed := findCosineVectorIndexName(ctx, e.storage.GetSchema(), plan.label, plan.property, entity, e.vectorIndexCanPlanRead)
	question, singles, valid := e.resolveCosineQueryVector(ctx, plan.query)
	if !indexed || !valid {
		return ctx, nil, nil, nil, false, nil
	}
	// What has no vector has no score, and null comes ahead of all scores. The index does
	// not know it, so it is read beside the hits, unless the statement leaves it out.
	var unscored []storage.NodeID
	all := true
	if !plan.scored {
		if unscored, all, ok, err = e.cosineLacks(ctx, plan, needed.rows); err != nil || !ok {
			return ctx, nil, nil, nil, false, err
		}
	}
	// More without a score than are needed leave no place for a hit, so none is asked for.
	// If one of them falls out, the next one is not known, and the label is read.
	if !all {
		asked = 0
	}
	// What runs ahead of the window and what is left are one statement, over this name.
	scope = map[string]struct{}{plan.variable: {}}
	if run, err = e.bindPipelineProgram(ctx, append(slices.Clone(plan.before), plan.after...), scope); err != nil {
		return ctx, nil, nil, nil, false, err
	}
	indexScores, found, lowest := map[storage.EntityIdentity]float64{}, 0, 0.0
	// The service and the index say what to read, and both can name the same, which is one
	// row. named are those that the service has without a vector. What the two said, the store
	// confirms below.
	named := map[storage.EntityIdentity]bool{}
	candidate := func(entity interface{}) {
		row := pipelineRow{plan.variable: entity}
		bindParameterRow(run, row)
		rows = append(rows, row)
	}
	hit := func(entity interface{}, identity storage.EntityIdentity, score float64) {
		if !named[identity] {
			candidate(entity)
		}
		indexScores[identity], lowest = score, score
	}
	if !plan.relationship {
		properties := e.cosineNodeProperties(ctx, plan)
		hits, total, served, err := e.fetchCosineNodeScores(ctx, indexName, asked, singles, properties)
		if err != nil || !served {
			return ctx, nil, nil, nil, false, err
		}
		if len(unscored) > 0 {
			nodes, err := e.readScoredHitNodes(ctx, unscored, properties, true)
			if err != nil {
				return ctx, nil, nil, nil, false, err
			}
			for _, node := range nodes {
				if node != nil { // not gone since
					named[node.Identity()] = true
					candidate(node)
				}
			}
		}
		found = total
		for _, node := range hits {
			hit(node.node, node.node.Identity(), node.score)
		}
	} else {
		hits, served, err := e.fetchCosineRelationshipScores(ctx, indexName, asked, singles)
		if err != nil || !served {
			return ctx, nil, nil, nil, false, err
		}
		found = len(hits)
		for _, scored := range hits { // the MATCH reads it
			edge := &storage.Edge{ID: scored.edgeID, Database: storage.DatabaseOf(e.storage)}
			hit(edge, edge.Identity(), scored.score)
		}
	}
	over := func(clauses []pipelineClause) (bool, error) {
		if len(clauses) == 0 || len(rows) == 0 {
			return true, nil
		}
		state := &pipelineRowOutput{}
		_, handled, err := e.runPipelineClauseRows(run, rows, scope, clauses, clauses, state, nil)
		rows, scope = state.rows, state.scope
		return handled && err == nil, err
	}
	// The MATCH tests what it is given as it tests what it finds.
	if done, err := over(plan.before[:1]); !done {
		return ctx, nil, nil, nil, false, err
	}
	// What the service and the index said, the store confirms, or the label is read. A value
	// has to have the score of the index, which can be off by slack in single precision. None
	// has to be one that the service named: that can be a hit, too, by a vector beside the
	// properties, as NornicDB's own embeddings are. A hit that has lost its value shows that the
	// index is behind, and others can have lost theirs, unless the statement leaves those out.
	slack := search.ScoreSlack(len(singles))
	scores := make([]float64, 0, len(rows))
	for _, row := range rows {
		var identity storage.EntityIdentity
		var properties map[string]interface{}
		switch entity := row[plan.variable].(type) {
		case *storage.Node:
			identity, properties = entity.Identity(), entity.Properties
		case *storage.Edge:
			identity, properties = entity.Identity(), entity.Properties
		}
		if properties[plan.property] == nil {
			if named[identity] || plan.scored {
				continue
			}
			return ctx, nil, nil, nil, false, nil
		}
		held, err := similarityVectorArgument(ctx, "cosine", "a", "", properties[plan.property])
		if err != nil {
			return ctx, nil, nil, nil, false, nil
		}
		score, is := held.similarity("cosine", question)
		indexed, hit := indexScores[identity]
		if !hit || !is || math.Abs(score-indexed) > slack {
			return ctx, nil, nil, nil, false, nil
		}
		scores = append(scores, score)
	}
	if done, err := over(plan.before[1:]); !done {
		return ctx, nil, nil, nil, false, err
	}
	if len(plan.before) > 1 {
		scores = scores[:0]
		for _, row := range rows {
			if score, is := row[plan.score].(float64); is {
				scores = append(scores, score)
			}
		}
	}
	// The rows still missing behind those without a score. Where no hit was asked for, the
	// MATCH has refused one of these, as a node of the server's own, and nothing is enough.
	missing := needed.rows - (len(rows) - len(scores))
	if missing > 0 && found >= asked && !plan.enough(scores, missing, lowest+slack) || len(rows) == 0 {
		return ctx, nil, nil, nil, false, nil
	}
	e.markCosineVectorIndexFastPathUsed()
	return run, rows, scope, plan.after, true, nil
}

// enough reports whether the needed best rows are among those with these scores, although
// the index has more hits than it gave. None of those scores above rest.
func (plan cosineSearch) enough(scores []float64, needed int, rest float64) bool {
	if len(scores) < needed {
		return plan.least != nil && rest < *plan.least
	}
	slices.Sort(scores)
	return scores[len(scores)-needed] > rest
}

// cosineNeeds is the property without which a node makes no row: the statement leaves out
// what has no score, and nothing that is worked out for the row could fail. It is empty
// when clauses are no such statement.
func (e *StorageExecutor) cosineNeeds(ctx context.Context, clauses []pipelineClause) string {
	plan, is := e.cosineSearchOf(ctx, clauses)
	if !is || plan.relationship || !plan.scored || !plan.plain {
		return ""
	}
	if _, _, valid := e.resolveCosineQueryVector(ctx, plan.query); !valid {
		return ""
	}
	return plan.property
}

// leavesOut reports whether node makes no row, as it has no value in a property that the
// statement needs (cosineNeeds).
func (hint pipelineMatchPhysicalHint) leavesOut(node *storage.Node) bool {
	return hint.scored != "" && node.Properties[hint.scored] == nil
}

// cosineNodeProperties are what the statement reads of its node, as for a MATCH that scans
// the label, or nil for all of it.
func (e *StorageExecutor) cosineNodeProperties(ctx context.Context, plan cosineSearch) []string {
	shape := matchClauseShapeFor(ctx, plan.before[0].text)
	pattern, err := readNodePattern(ctx, shape.pattern, patternPropertyKeys)
	if err != nil {
		return nil
	}
	properties, complete, _ := pipelineLabelScanProjection(ctx, pattern, shape.where, pipelineReadOnlyTail(append(slices.Clone(plan.before[1:]), plan.after...)))
	if !complete {
		return nil
	}
	return properties
}

// cosineSearchOf reads the clauses as a cosineSearch, by their text: it evaluates nothing of
// them. ok is false when they are none, or when something between the MATCH and the window
// adds rows up.
func (e *StorageExecutor) cosineSearchOf(ctx context.Context, clauses []pipelineClause) (plan cosineSearch, ok bool) {
	if len(clauses) < 2 || clauses[0].kind != pipelineClauseMatch || !containsFold(clauses[1].text, cosineFunction) {
		return plan, false
	}
	// The call: an item of the first clause behind the MATCH, over a property and a vector
	// that no row changes.
	first := pipelineClauseProjection(ctx, clauses[1])
	if first == nil || !first.valid || first.star || first.hasAggregate {
		return plan, false
	}
	call := -1
	for index, item := range first.projections {
		expression := strings.TrimSpace(item.expr)
		var facts functionCallFacts
		if !inspectFunctionCall(expression, qualifiedFunctionCall, "", &facts) || !equalFoldASCII(facts.name, cosineFunction) {
			continue
		}
		arguments := splitTopLevelComma(facts.inner)
		if call >= 0 || len(arguments) != 2 || item.alias == expression {
			return plan, false
		}
		for side, argument := range arguments {
			other := strings.TrimSpace(arguments[1-side])
			variable, property, read := splitPostfixPropertyAccess(strings.TrimSpace(argument))
			if read && cyphertext.IsIdentifier(variable) {
				plan.variable, plan.property, plan.query, call = variable, property, other, index
			}
		}
	}
	if call < 0 {
		return plan, false
	}
	canFail := func(item returnProjection, node string) bool {
		operand, plain := parseRowOperand(item.expr, rowOperandSimple)
		return !plain || !operand.cannotFail(node)
	}
	plan.plain = !slices.ContainsFunc(first.projections, func(item returnProjection) bool {
		return item.alias != first.projections[call].alias && canFail(item, plan.variable)
	})
	cannotFail := func(condition, node string) bool {
		planned := planRowPredicate(condition)
		return planned != nil && planned.root.cannotFail(node)
	}
	// The MATCH: one node with one label, or one relationship of one type.
	shape := matchClauseShapeFor(ctx, clauses[0].text)
	if shape.repeatable || shape.shortest || shape.quantified || shape.edgeEndpoints || extractPathAssignmentVariable(shape.pattern) != "" {
		return plan, false
	}
	// That the property is there holds for every hit, so it takes none away.
	for _, conjunct := range splitTopLevelAndConjuncts(ctx, shape.condition) {
		if property, there := parseSimpleSingleIndexedIsNotNull(plan.variable, unwrapOuterParens(conjunct)); there && property == plan.property {
			plan.scored = true
		} else if conjunct != "" {
			plan.filtered, plan.plain = true, plan.plain && cannotFail(conjunct, plan.variable)
		}
	}
	if e.isSingleNodePattern(shape.pattern) {
		pattern, err := readNodePattern(ctx, shape.pattern, patternPropertyKeys)
		if err != nil || strings.TrimSpace(pattern.variable) != plan.variable || len(pattern.labels) != 1 {
			return plan, false
		}
		plan.label, plan.filtered = pattern.labels[0], plan.filtered || len(pattern.properties) > 0
	} else {
		pattern := shape.traversalStructure(ctx, e)
		if pattern == nil || pattern.IsChained || pattern.Relationship.VariableLength || pattern.Relationship.Direction == "both" || len(pattern.Relationship.Types) != 1 || pattern.Relationship.Variable != plan.variable {
			return plan, false
		}
		// A hit need not have such ends.
		start, end := pattern.StartNode, pattern.EndNode
		plan.label, plan.relationship = pattern.Relationship.Types[0], true
		plan.filtered = plan.filtered || len(start.labels)+len(end.labels) > 0 || start.variable != "" && start.variable == end.variable || len(start.properties)+len(end.properties)+len(pattern.Relationship.Properties) > 0
	}
	// What was found goes on under its own name from the MATCH.
	handsOn := func(clause *returnProjectionPlan) bool {
		return slices.ContainsFunc(clause.projections, func(item returnProjection) bool {
			return item.alias == plan.variable && projectedVariable(item.expr) == plan.variable
		})
	}
	node := "" // the name may be that of a value behind the first clause
	if handsOn(first) {
		node = plan.variable
	}
	// The window: it orders by the score first, the best ahead.
	cuts, ordered := 1, first
	before, projected := map[string]bool{}, map[string]bool{}
	if _, tail := splitWithProjection(ctx, clauses[1].text); first.modifiers == "" {
		if len(clauses) < 3 || clauses[1].kind != pipelineClauseWith {
			return plan, false
		}
		cuts = 2
		if ordered = pipelineClauseProjection(ctx, clauses[2]); ordered == nil || !ordered.valid || ordered.hasAggregate {
			return plan, false
		}
		plan.score, before[first.projections[call].alias] = first.projections[call].alias, true
		if tail != "" {
			for _, conjunct := range splitTopLevelAndConjuncts(ctx, normalizePipelineWhitespace(tail[len("WHERE"):])) {
				if at := topLevelKeywordIndex(ctx, conjunct, "IS NOT NULL"); at > 0 && projectedVariable(conjunct[:at]) == plan.score && strings.TrimSpace(conjunct[keywordEndAt(conjunct, at, "IS NOT NULL"):]) == "" {
					plan.scored = true // nor does this
					continue
				}
				if operands, operators, is := splitComparisonChain(conjunct); is && len(operators) == 1 && (operators[0] == ">" || operators[0] == ">=") && projectedVariable(operands[0]) == plan.score {
					given, _ := resolveExecutionInput(ctx, operands[1], 0)
					if number, numeric := valueconvert.ReadNumber(given); numeric {
						least := number.Float64()
						plan.least, plan.scored = &least, true // it takes away the last ones only
						continue
					}
				}
				plan.filtered, plan.plain = true, plan.plain && cannotFail(conjunct, node)
			}
		}
	}
	// DISTINCT leaves every row as long as what was found is among its values.
	if (first.distinct || ordered.distinct) && node == "" || ordered.distinct && !handsOn(ordered) {
		return plan, false
	}
	for index, item := range ordered.projections {
		projected[item.alias] = cuts == 1 && index == call || cuts == 2 && before[projectedVariable(item.expr)]
	}
	terms := orderTermsFor(ctx, ordered.modifiers)
	if len(terms) == 0 || !terms[0].descending || !scopeAfterProjection(make(map[string]bool, len(before)+len(projected)), before, projected)[projectedVariable(terms[0].column)] ||
		pipelinePaginationExpression(ctx, ordered.modifiers, "LIMIT") == "" || !stableWindow(ctx, clauses[cuts].text) {
		return plan, false
	}
	plan.spare = len(terms) == 1 && !plan.filtered && plan.plain && (cuts == 1 || !slices.ContainsFunc(ordered.projections, func(item returnProjection) bool {
		return canFail(item, node)
	}))
	// What follows only reads.
	for index, clause := range clauses[2:] {
		switch clause.kind {
		case pipelineClauseWith, pipelineClauseReturn:
		case pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseUnwind:
			if index+2 < cuts {
				return plan, false
			}
		default:
			return plan, false
		}
	}
	plan.before, plan.after = clauses[:cuts], clauses[cuts:]
	return plan, true
}

// cosineLacks is what the MATCH can find of which the index has no vector, in the order in
// which the label is read. How many there are is counted, the store by its counters
// (countStoreRead). Which they are, the store's list of the label says, which reads no node,
// and the service. Where others can stay unread (cosineSearch.spare), needed of them are
// enough; all reports whether none was left out.
//
// ok is false when that is not known, when the numbers do not add up, or when reading the
// label costs no more than reading them. A wrapper without counters is asked for the store
// under it: what it hides is left out when the nodes are read through it. The view of a user
// with limited rights has neither counters nor a store that it shows. A deletion and a
// creation between which the index has not caught up could cancel each other for a moment.
// Relationships have no such list, so there has to be none without a vector.
func (e *StorageExecutor) cosineLacks(ctx context.Context, plan cosineSearch, needed int) (lacking []storage.NodeID, all, ok bool, err error) {
	service, store := e.search(), e.getStorage(ctx)
	// What is stored is not what can be seen where decay hides properties.
	if _, counts := countStoreVisibilityPrefix(ctx, store); service == nil || !counts {
		return nil, false, false, nil
	}
	target := search.VectorIndexTarget{Label: plan.label, Property: plan.property, Relationship: plan.relationship}
	held, known := service.CountVectors(target)
	if !known || held == 0 {
		return nil, false, false, nil
	}
	lookup, lists := store.(storage.LabelNodeIDLookupEngine)
	for {
		_, counts := store.(storage.CountStoreReadEngine)
		wrapper, wraps := store.(storage.EngineUnwrapper)
		if counts || !wraps || wrapper.GetInnerEngine() == store {
			break
		}
		store = wrapper.GetInnerEngine()
	}
	request := storage.CountStoreReadRequest{Kind: storage.CountStoreNodesByLabel, Name: plan.label}
	if plan.relationship {
		request = storage.CountStoreReadRequest{Kind: storage.CountStoreRelationshipsByType, Types: []string{plan.label}}
	}
	stored, answered, err := countStoreRead(ctx, store, request)
	if err != nil || !answered.available() {
		return nil, false, false, nil
	}
	count := int(stored) - held
	if count == 0 {
		return nil, true, true, nil
	}
	most := count
	if plan.spare {
		most = min(needed, count)
	}
	if count < 0 || plan.relationship || !lists || most > int(stored)/cosineLackingShare {
		return nil, false, false, nil
	}
	// One more than there should be shows that the numbers do not add up: a node that got the
	// label just now can stand ahead of the one that they count, which must not be lost.
	all = most == count
	ids := make([]storage.NodeID, 0, 1024)
	ask := func() (more bool) {
		lacking = append(lacking, service.WithoutVector(target, ids)...)
		ids = ids[:0]
		return len(lacking) < most || all && len(lacking) == most
	}
	if err := lookup.ForEachNodeIDByLabel(ctx, plan.label, func(id storage.NodeID) bool {
		ids = append(ids, id)
		return len(ids) < cap(ids) || ask()
	}); err != nil {
		return nil, false, false, err
	}
	ask()
	if len(lacking) < most || all && len(lacking) > most {
		return nil, false, false, nil
	}
	return lacking[:most], all, true, nil
}

// cosineLackingShare: reading nodes one by one pays up to one in so many of the label. With
// 25,000 of 50,000 read so it took 0.57 s against 3.0 s for the label, with vectors of 1,024
// numbers (i20270102032813-106044-010e), and 0.41 s against 1.0 s with 128
// (i20270102034042-40576-9215). More than half was not measured.
const cosineLackingShare = 2

type vectorNodeScore struct {
	node  *storage.Node
	score float64
}

func vectorNodeScoreBetter(left, right vectorNodeScore, orderDesc bool) bool {
	return vectorScoreBetter(left.score, string(left.node.ID), right.score, string(right.node.ID), orderDesc)
}

// vectorScoreBetter is the order of the hits of every vector search (search.HitBefore), or
// with the lower score first; equal scores come in the order of their IDs in both.
func vectorScoreBetter(score float64, id string, otherScore float64, otherID string, orderDesc bool) bool {
	if !orderDesc {
		score, otherScore = -score, -otherScore
	}
	return search.HitBefore(score, id, otherScore, otherID)
}

type vectorEdgeScore struct {
	edgeID storage.EdgeID
	score  float64
}

// fetchCosineNodeScores is the best nodes of a vector index, at most limit of them, with
// how many the index found: one that is gone since or hidden is not among the nodes. It
// returns false when the index cannot answer, and an error when a node that it found
// cannot be read. Of each node it reads properties, or all when that is nil. With a limit
// of 0 it only says whether the index can answer, as for a vector of its width.
func (e *StorageExecutor) fetchCosineNodeScores(ctx context.Context, indexName string, limit int, queryVector []float32, properties []string) ([]vectorNodeScore, int, bool, error) {
	var targetLabel, targetProperty string
	similarityFunc := "cosine"
	if schema := e.storage.GetSchema(); schema != nil {
		if vectorIdx, exists := schema.GetVectorIndex(indexName); exists {
			targetLabel = vectorIdx.Label
			targetProperty = vectorIdx.Property
			similarityFunc = vectorIdx.SimilarityFunc
		}
	}
	svc := e.search()
	if served, _ := e.vectorIndexServiceAnswers(ctx, svc, indexName, search.VectorIndexTarget{Label: targetLabel, Property: targetProperty}, len(queryVector), vectorReadPassive); !served || !svc.VectorEnabled() {
		return nil, 0, false, nil
	}
	if limit == 0 {
		return nil, 0, true, nil
	}
	hits, err := svc.VectorQueryNodes(ctx, queryVector, search.VectorQuerySpec{
		IndexName:  indexName,
		Label:      targetLabel,
		Property:   targetProperty,
		Similarity: similarityFunc,
		Limit:      limit,
	})
	if search.IsHitReadError(err) {
		return nil, 0, false, err
	}
	if err != nil {
		return nil, 0, false, nil
	}

	nodes, err := e.readScoredHitNodes(ctx, vectorHitIDs(hits), properties, targetProperty != "")
	if err != nil {
		return nil, 0, false, err
	}
	out := make([]vectorNodeScore, 0, len(hits))
	for index, hit := range hits {
		node := nodes[index]
		if node == nil {
			continue
		}
		out = append(out, vectorNodeScore{node: node, score: hit.Score})
	}
	return out, len(hits), true, nil
}

// readScoredHitNodes reads the nodes of the hits ids, in their order: only properties, or
// whole and with their vectors when that is nil. One that is gone or hidden is nil. selectable is whether the vector scored is among what a selection returns.
func (e *StorageExecutor) readScoredHitNodes(ctx context.Context, ids []storage.NodeID, properties []string, selectable bool) ([]*storage.Node, error) {
	reader, projects := e.storage.(storage.ProjectedNodeReader)
	if properties == nil || !projects {
		return e.readHitImages(ctx, ids)
	}
	if selectable {
		if nodes, answered, err := search.ReadHitNodes(ctx, e.storage, ids, search.HitNodeProperties, properties); answered || err != nil {
			return nodes, err
		}
	}
	// The vector may be a managed one that is stored inside the node: only a read of
	// one node by itself keeps it.
	return search.ReadHitsSingly(ctx, ids, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
		return reader.GetNodeProjected(ctx, id, properties)
	})
}

// vectorQueryRead is how a query bound to a schema vector index reads the
// wired search service. Both are deliberate contracts and stay distinct:
//   - vectorReadWarm: the vector query procedures warm a lazy service and
//     read it once it is ready.
//   - vectorReadPassive: a scalar vector.similarity read in MATCH never warms
//     the service. Unbound reads can use vectors it already holds before
//     full readiness; schema-bound reads use storage until startup completes.
type vectorQueryRead uint8

const (
	vectorReadWarm vectorQueryRead = iota
	vectorReadPassive
)

// vectorQueryReads is every read of the service by a query bound to a schema
// vector index. The publication populates the service for each of them
// (populateVectorIndexPublication).
var vectorQueryReads = [...]vectorQueryRead{vectorReadWarm, vectorReadPassive}

// vectorIndexServiceAnswers is the one decision of whether the wired search
// service answers a query bound to the vector index named index, reading
// target with vectors of dims dimensions, or storage does. Every
// schema-bound vector query asks it: the publication, the node and
// relationship query procedures, and the node and relationship MATCH
// paths. Storage answers through the exact fallbacks, which read a node's
// vector by search.VectorSourcePrecedence as the service does.
//   - The index must be ONLINE: its population state, which the search
//     service owns. The publication, which establishes
//     that state, passes no index.
//   - The service must hold vectors of the requested dimensions; relationship
//     reads also require entries of the requested type and property.
//   - For nodes, the service must have the index's dimensions and be ready:
//     a warm read warms it first; a passive read also accepts the
//     property's vectors the service already holds when no schema index is bound.
//   - A schema-bound read requires the service ready, so a pre-existing
//     schema cannot expose a partial startup population; storage answers
//     until startup succeeds.
func (e *StorageExecutor) vectorIndexServiceAnswers(ctx context.Context, svc *search.Service, index string, target search.VectorIndexTarget, dims int, read vectorQueryRead) (bool, error) {
	if svc == nil {
		return false, nil
	}
	if err := vectorQueryBuildGate(svc, read); err != nil {
		return false, err
	}
	if index != "" {
		// Gate the service this caller resolved, not a second resolver result.
		state, _ := readVectorIndexState(ctx, svc, index)
		if state == search.VectorIndexPopulating && read == vectorReadWarm && svc.VectorIndexDimensions() == dims && readVectorIndexPopulation(ctx, svc, index) == nil {
			// An existing index can await this service's lazy startup rather
			// than its own population. Warm that source before rejecting it;
			// never start a global build for an index still being populated.
			if err := svc.EnsureWarm(ctx); err != nil {
				return false, err
			}
			state, _ = readVectorIndexState(ctx, svc, index)
		}
		if state != search.VectorIndexOnline {
			return false, nil
		}
	}
	if svc.VectorIndexDimensions() != dims {
		return false, nil
	}
	// A published schema can outlive a failed startup build. Held entries
	// alone are not a complete population of that existing index. Warm
	// readers may finish startup; otherwise its queries read storage until
	// the service is ready. Publication passes no index and still accounts
	// for every passive reader while establishing the new population.
	ready := svc.IsReady()
	if !ready && read == vectorReadWarm && (!target.Relationship || index != "") {
		if err := svc.EnsureWarm(ctx); err != nil {
			return false, err
		}
		ready = svc.IsReady()
	}
	if index != "" && !ready {
		return false, nil
	}
	if target.Relationship {
		return target.Property != "" && svc.HasRelationshipVectorEntries(target.Label, target.Property), nil
	}
	if read == vectorReadPassive {
		return ready || (target.Property != "" && svc.CountPropertyVectorEntries(target.Property) > 0), nil
	}
	return ready, nil
}

// A warm procedure read must refuse an incomplete service before any fallback
// population scan. Passive scalar MATCH reads keep their snapshot fallback.
func vectorQueryBuildGate(svc *search.Service, read vectorQueryRead) error {
	if svc != nil && read == vectorReadWarm && svc.BuildInProgress() {
		return localizedError(localization.SearchIndexBuilding(), search.ErrSearchIndexBuilding)
	}
	return nil
}

func (e *StorageExecutor) fetchCosineNodeScoresExact(ctx context.Context, label string, property string, similarity string, limit int, queryVector []float32, orderDesc bool, wantDims int) ([]vectorNodeScore, bool) {
	if limit <= 0 {
		return []vectorNodeScore{}, true
	}
	if wantDims > 0 && len(queryVector) != wantDims {
		return []vectorNodeScore{}, true
	}
	var nodes []*storage.Node
	var err error
	if label == "" {
		nodes, err = e.storage.AllNodes(ctx)
	} else {
		nodes, err = e.storage.GetNodesByLabel(ctx, label)
	}
	if err != nil {
		return nil, false
	}
	kind, detail := queryprofile.KindAllNodesScan, ""
	if label != "" {
		kind, detail = queryprofile.KindNodeByLabelScan, label
	}
	queryprofile.EntityPopulation(ctx, kind, detail, nodes)
	out := make([]vectorNodeScore, 0, util.SafePreallocCap(len(nodes)))
	for _, node := range nodes {
		select {
		case <-ctx.Done():
			return nil, false
		default:
		}
		score, ok := scoreNodeVectorForFastPath(node, property, similarity, queryVector)
		if !ok {
			continue
		}
		out = append(out, vectorNodeScore{node: node, score: score})
	}
	sort.Slice(out, func(i, j int) bool { return vectorNodeScoreBetter(out[i], out[j], orderDesc) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, true
}

func scoreNodeVectorForFastPath(node *storage.Node, property string, similarity string, queryVector []float32) (float64, bool) {
	if node == nil {
		return 0, false
	}
	vectorName := property
	if vectorName == "" {
		vectorName = "default"
	}

	// The vector that represents the node is the search service's decision
	// (search.VectorSourcePrecedence), read here from the stored node.
	bestScore := -2.0
	for _, source := range search.VectorSourcePrecedence(property) {
		switch source {
		case search.VectorSourceNamed:
			if embedding, ok := node.NamedEmbeddings[vectorName]; ok {
				if score, ok := scoreVectorForFastPath(queryVector, embedding, similarity); ok {
					bestScore = score
				}
			}
		case search.VectorSourceAnyNamed:
			for _, embedding := range node.NamedEmbeddings {
				if score, ok := scoreVectorForFastPath(queryVector, embedding, similarity); ok && score > bestScore {
					bestScore = score
				}
			}
		case search.VectorSourceProperty:
			if score, ok := scoreVectorForFastPath(queryVector, toFloat32Slice(node.Properties[property]), similarity); ok {
				bestScore = score
			}
		case search.VectorSourceChunks:
			for _, embedding := range node.ChunkEmbeddings {
				if score, ok := scoreVectorForFastPath(queryVector, embedding, similarity); ok && score > bestScore {
					bestScore = score
				}
			}
		}
		if bestScore >= -1.0 {
			break
		}
	}
	if bestScore < -1.0 {
		return 0, false
	}
	return bestScore, true
}

// scoreVectorForFastPath is embedding's score against queryVector, as
// vector.similarity.cosine / .euclidean compute it (Neo4j's scale, #907) or
// the dot product for NornicDB's dot similarity; ok is false for a vector of
// another length or one that isn't valid for the similarity.
func scoreVectorForFastPath(queryVector []float32, embedding []float32, similarity string) (float64, bool) {
	if len(embedding) == 0 || len(embedding) != len(queryVector) {
		return 0, false
	}
	switch lowerASCII(strings.TrimSpace(similarity)) {
	case "euclidean":
		return vector.Neo4jEuclideanSimilarity(queryVector, embedding)
	case "dot":
		return vector.DotProduct(queryVector, embedding), true
	default:
		return vector.Neo4jCosineSimilarity(queryVector, embedding)
	}
}

// fetchCosineRelationshipScores is fetchCosineNodeScores for relationships, which it does
// not read.
func (e *StorageExecutor) fetchCosineRelationshipScores(ctx context.Context, indexName string, limit int, queryVector []float32) ([]vectorEdgeScore, bool, error) {
	var targetRelType, targetProperty string
	similarityFunc := "cosine"
	if schema := e.storage.GetSchema(); schema != nil {
		if vectorIdx, exists := schema.GetVectorIndex(indexName); exists {
			targetRelType = vectorIdx.Label
			targetProperty = vectorIdx.Property
			similarityFunc = vectorIdx.SimilarityFunc
		}
	}
	svc := e.search()
	if served, _ := e.vectorIndexServiceAnswers(ctx, svc, indexName, search.VectorIndexTarget{Label: targetRelType, Property: targetProperty, Relationship: true}, len(queryVector), vectorReadPassive); !served {
		return nil, false, nil
	}
	hits, err := svc.VectorQueryRelationships(ctx, queryVector, search.RelationshipVectorQuerySpec{
		IndexName:  indexName,
		Type:       targetRelType,
		Property:   targetProperty,
		Similarity: similarityFunc,
		Limit:      limit,
	})
	if search.IsHitReadError(err) {
		return nil, false, err
	}
	if err != nil {
		return nil, false, nil
	}
	out := make([]vectorEdgeScore, 0, util.SafePreallocCap(len(hits)))
	for _, hit := range hits {
		out = append(out, vectorEdgeScore{edgeID: storage.EdgeID(hit.ID), score: hit.Score})
	}
	return out, true, nil
}

func parseVarPropertyRef(expr string) (string, string, bool) {
	expr = strings.TrimSpace(expr)
	dot := strings.IndexByte(expr, '.')
	if dot <= 0 || dot == len(expr)-1 {
		return "", "", false
	}
	v := strings.TrimSpace(expr[:dot])
	rawProperty := strings.TrimSpace(expr[dot+1:])
	p := normalizePropertyKey(rawProperty)
	delimited := len(rawProperty) >= 2 && isCypherBacktickByte(rawProperty[0]) && isCypherBacktickByte(rawProperty[len(rawProperty)-1])
	if v == "" || p == "" || strings.Contains(v, " ") || (!delimited && (strings.Contains(p, " ") || strings.Contains(p, "."))) {
		return "", "", false
	}
	return v, p, true
}

// findCosineVectorIndexName is the cosine vector index on property of label
// (of the relationship type) that may answer a MATCH: answers, when set, is
// whether an index may answer now (StorageExecutor.vectorIndexOnline). With
// none, the MATCH reads storage.
func findCosineVectorIndexName(ctx context.Context, schema *storage.SchemaManager, label string, property string, entityType storage.ConstraintEntityType, answers func(context.Context, string) bool) (string, bool) {
	if schema == nil {
		return "", false
	}
	if entityType == "" {
		entityType = storage.ConstraintEntityNode
	}
	indexes := readSchemaIndexCatalog(ctx, schema)
	matches := make([]string, 0, 2)
	for _, raw := range indexes {
		idx, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		typ, _ := idx["type"].(string)
		if !strings.EqualFold(strings.TrimSpace(typ), "VECTOR") {
			continue
		}
		idxLabel, _ := idx["label"].(string)
		if strings.TrimSpace(idxLabel) != strings.TrimSpace(label) {
			continue
		}
		idxProp, _ := idx["property"].(string)
		if strings.TrimSpace(idxProp) != strings.TrimSpace(property) {
			continue
		}
		idxEntityType, _ := idx["entityType"].(string)
		if idxEntityType == "" {
			idxEntityType = string(storage.ConstraintEntityNode)
		}
		if !strings.EqualFold(strings.TrimSpace(idxEntityType), string(entityType)) {
			continue
		}

		similarity := "cosine"
		if simRaw, ok := idx["similarityFunc"].(string); ok && strings.TrimSpace(simRaw) != "" {
			similarity = strings.TrimSpace(simRaw)
		}
		if !strings.EqualFold(similarity, "cosine") {
			continue
		}

		if name, ok := idx["name"].(string); ok && strings.TrimSpace(name) != "" && (answers == nil || answers(ctx, name)) {
			matches = append(matches, name)
		}
	}
	if len(matches) == 0 {
		return "", false
	}
	sort.Strings(matches)
	return matches[0], true
}

// resolveCosineQueryVector is the vector that a search asks for, as the function reads it, and
// in the single precision of the indexes: that of a parameter, or a list of plain numbers.
// Anything else, and what is no vector for the function, is left to the function, which owns
// the errors.
func (e *StorageExecutor) resolveCosineQueryVector(ctx context.Context, text string) (read similarityVector, asked []float32, valid bool) {
	value, given := resolveExecutionInput(ctx, text, 0)
	if !given || value == nil {
		return read, nil, false
	}
	read, err := similarityVectorArgument(ctx, "cosine", "b", text, value)
	if err != nil || !read.valid("cosine") {
		return read, nil, false
	}
	if asked = read.single; asked == nil {
		asked = make([]float32, len(read.double))
		for index, coordinate := range read.double {
			asked[index] = float32(coordinate)
		}
	}
	return read, asked, validSimilarityVector("cosine", asked)
}

func chooseVectorCandidateLimit(limit int, filtered bool) int {
	if limit <= 0 {
		return 0
	}
	if !filtered {
		return limit
	}
	over, ok := util.SafeIntProduct(limit, 20)
	if !ok {
		over = 5000
	}
	if over < 200 {
		over = 200
	}
	if over > 5000 {
		over = 5000
	}
	return over
}
