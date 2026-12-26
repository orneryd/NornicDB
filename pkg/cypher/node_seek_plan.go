package cypher

import (
	"context"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/internal/cyphertext"
)

// A MATCH decides for each lookup which index narrows it. What the text of its
// WHERE says about that is the same for every row: which conjuncts name an id,
// an indexed equality, an IN list or a range, on which property, and which
// expression gives the value. nodeSeekPlan is that reading, made once per
// WHERE and variable in the statement's clause plans; a lookup evaluates the
// values for its row. Whether an index exists, may be read and holds few
// entries is no part of it: every lookup asks the schema and the store, so an
// index created meanwhile serves the next row.

// seekOperand is the value side of a predicate: its text and the variables it
// reads, which must be bound for a seek to use it (indexSeekConstant).
type seekOperand struct {
	text      string
	variables []string
}

func readSeekOperand(ctx context.Context, text string) seekOperand {
	text = strings.TrimSpace(text)
	if text == "" {
		return seekOperand{}
	}
	return seekOperand{text: text, variables: expressionFreeVariables(ctx, text)}
}

// idSeekTerm is <id or elementId>(<variable>) = <operand>, in either order, or
// <id or elementId>(<variable>) IN <operand>.
type idSeekTerm struct {
	kind      string
	variable  string
	operand   seekOperand
	parameter string // the operand's name when it is written $name
}

// readIDCall reads id(<variable>) or elementId(<variable>).
func readIDCall(text string) (kind, variable string, ok bool) {
	lower := lowerASCII(text)
	switch {
	case !strings.HasSuffix(text, ")"):
		return "", "", false
	case strings.HasPrefix(lower, "id("):
		kind, variable = "id", strings.TrimSpace(text[len("id("):len(text)-1])
	case strings.HasPrefix(lower, "elementid("):
		kind, variable = "elementId", strings.TrimSpace(text[len("elementid("):len(text)-1])
	}
	return kind, variable, variable != ""
}

// readIDEquality reads a WHERE that is one id equality.
func readIDEquality(ctx context.Context, whereClause string) *idSeekTerm {
	clause := strings.TrimSpace(whereClause)
	upper := upperASCII(clause)
	if strings.Contains(upper, " AND ") || strings.Contains(upper, " OR ") || strings.Contains(upper, " IN ") {
		return nil
	}
	at := strings.Index(clause, "=")
	// Ignore >=, <=, !=, <> and ==
	if at <= 0 || strings.IndexByte("!<>", clause[at-1]) >= 0 || strings.HasPrefix(clause[at+1:], "=") {
		return nil
	}
	left, right := orientIDEqualityOperands(strings.TrimSpace(clause[:at]), strings.TrimSpace(clause[at+1:]))
	if left == "" || right == "" {
		return nil
	}
	kind, variable, ok := readIDCall(left)
	if !ok {
		return nil
	}
	term := &idSeekTerm{kind: kind, variable: variable, operand: readSeekOperand(ctx, right)}
	if strings.HasPrefix(right, "$") {
		term.parameter = strings.TrimSpace(right[1:])
	}
	return term
}

// readIDIn reads a WHERE that is one id IN list.
func readIDIn(ctx context.Context, whereClause string) *idSeekTerm {
	clause := unwrapOuterParens(strings.TrimSpace(whereClause))
	upper := upperASCII(clause)
	at := strings.Index(upper, " IN ")
	// Keep this strict/simple to avoid semantic drift for complex predicates.
	if at <= 0 || strings.Contains(upper, " AND ") || strings.Contains(upper, " OR ") {
		return nil
	}
	left, right := strings.TrimSpace(clause[:at]), strings.TrimSpace(clause[at+len(" IN "):])
	if left == "" || right == "" {
		return nil
	}
	kind, variable, ok := readIDCall(left)
	if !ok {
		return nil
	}
	term := &idSeekTerm{kind: kind, variable: variable}
	if name := strings.TrimPrefix(right, "$"); name != right && cyphertext.IsIdentifier(name) {
		term.parameter = name
	} else {
		term.operand = readSeekOperand(ctx, right)
	}
	return term
}

// equalitySeekTerm is <variable>.<property> = <operand>, in either order, or
// one or two readings of it with the property inside coalesce.
type equalitySeekTerm struct {
	property  string
	operand   seekOperand
	coalesced []coalescedSeekTerm
}

// coalescedSeekTerm is coalesce(<variable>.<property>, <fallback>) = <target>.
type coalescedSeekTerm struct {
	property         string
	fallback, target seekOperand
}

// readIndexedEquality reads a WHERE that is one equality on a property of
// variable, nil for any other.
func readIndexedEquality(ctx context.Context, variable, whereClause string) *equalitySeekTerm {
	clause := unwrapOuterParens(whereClause)
	// Only simple predicates are index-eligible: a = 1 XOR true is not an
	// equality with (1 XOR true).
	if clause == "" || hasTopLevelLogicalOperator(clause) {
		return nil
	}
	for _, kw := range []string{"NOT", " IN ", " IS ", "<>", "!=", ">=", "<=", ">", "<"} {
		if topLevelKeywordIndex(ctx, clause, kw) >= 0 {
			return nil
		}
	}
	left, right, equal := singleEqualityOperands(clause)
	if !equal {
		return nil
	}
	for _, sides := range [2][2]string{{left, right}, {right, left}} {
		if property, ok := parseVariableProperty(sides[0], variable); ok {
			return &equalitySeekTerm{property: property, operand: readSeekOperand(ctx, sides[1])}
		}
	}
	term := &equalitySeekTerm{}
	for _, sides := range [2][2]string{{left, right}, {right, left}} {
		if coalesced, ok := readCoalescedEquality(ctx, variable, sides[0], sides[1]); ok {
			term.coalesced = append(term.coalesced, coalesced)
		}
	}
	if len(term.coalesced) == 0 {
		return nil
	}
	return term
}

func readCoalescedEquality(ctx context.Context, variable, wrapped, target string) (coalescedSeekTerm, bool) {
	var call functionCallFacts
	if !inspectFunctionCall(unwrapOuterParens(wrapped), namedFunctionCall, "coalesce", &call) {
		return coalescedSeekTerm{}, false
	}
	parts := splitTopLevelComma(call.inner)
	if len(parts) != 2 {
		return coalescedSeekTerm{}, false
	}
	property, ok := parseVariableProperty(parts[0], variable)
	if !ok || !isStableSeekScalar(parts[1]) || !isStableSeekScalar(target) {
		return coalescedSeekTerm{}, false
	}
	return coalescedSeekTerm{property: property, fallback: readSeekOperand(ctx, parts[1]), target: readSeekOperand(ctx, target)}, true
}

// isStableSeekScalar deliberately excludes functions and row bindings:
// evaluating one of those once while planning cannot prove an equality's
// fallback is distinct throughout the read. Parameters are bound per call.
func isStableSeekScalar(text string) bool {
	text = strings.TrimSpace(text)
	if _, literal := parseLiteralValue(text); literal {
		return true
	}
	return strings.HasPrefix(text, "$") && cyphertext.IsIdentifier(text[1:])
}

// inSeekTerm is <variable>.<property> IN $<parameter>, or IN a list literal.
type inSeekTerm struct {
	property  string
	parameter string
	list      seekOperand
}

// readIndexedIn reads a WHERE that is one IN list on a property of variable,
// nil for any other.
func readIndexedIn(ctx context.Context, variable, whereClause string) *inSeekTerm {
	clause := strings.TrimSpace(whereClause)
	for strings.HasPrefix(clause, "(") && strings.HasSuffix(clause, ")") && len(clause) >= 2 {
		clause = strings.TrimSpace(clause[1 : len(clause)-1])
	}
	// Keep this optimization deterministic and safe: only simple standalone IN predicates.
	if clause == "" || containsFold(clause, " AND ") || containsFold(clause, " OR ") {
		return nil
	}
	at := keywordIndexFrom(ctx, clause, "IN", 0, defaultKeywordScanOpts())
	if at <= 0 || at >= len(clause)-2 {
		return nil
	}
	property, ok := parseVariableProperty(strings.TrimSpace(clause[:at]), variable)
	if !ok {
		return nil
	}
	term := &inSeekTerm{property: property}
	switch right := strings.TrimSpace(clause[at+2:]); {
	case strings.HasPrefix(right, "$"):
		if term.parameter = strings.TrimSpace(right[1:]); term.parameter == "" {
			return nil
		}
	case isListLiteral(right):
		term.list = readSeekOperand(ctx, right)
	default:
		return nil
	}
	return term
}

// rangeSeekTerm is <variable>.<property> <operator> <operand>.
type rangeSeekTerm struct {
	property, operator string
	operand            rangeOperand
}

// rangeOperand is the value side of a range comparison: a literal, a
// parameter, or the first of two of them that isn't null (coalesce).
type rangeOperand struct {
	known     bool
	literal   interface{}
	parameter string
	fallback  *rangeOperand
}

func readRangeOperand(text string) rangeOperand {
	var call functionCallFacts
	if inspectFunctionCall(text, namedFunctionCall, "coalesce", &call) {
		parts := splitTopLevelComma(call.inner)
		if len(parts) != 2 {
			return rangeOperand{}
		}
		first, second := readRangeScalar(parts[0]), readRangeScalar(parts[1])
		first.fallback = &second
		return first
	}
	return readRangeScalar(text)
}

func readRangeScalar(text string) rangeOperand {
	if text = strings.TrimSpace(text); strings.HasPrefix(text, "$") {
		return rangeOperand{known: true, parameter: text}
	}
	value, known := parseLiteralValue(text)
	return rangeOperand{known: known, literal: value}
}

func (o rangeOperand) value(params map[string]interface{}) (interface{}, bool) {
	value, known := o.literal, o.known
	if o.parameter != "" {
		value, known = params[o.parameter[1:]]
	}
	if known && value == nil && o.fallback != nil {
		return o.fallback.value(params)
	}
	return value, known
}

// readRangeSeekTerms reads the comparisons of a property of variable with a
// literal or parameter among a WHERE's top-level conjuncts.
func readRangeSeekTerms(ctx context.Context, variable, whereClause string) (terms []rangeSeekTerm) {
	clause := unwrapOuterParens(strings.TrimSpace(whereClause))
	if clause == "" {
		return nil
	}
	for _, raw := range splitTopLevelAndConjuncts(ctx, clause) {
		operands, operators, isChain := splitComparisonChain(unwrapOuterParens(strings.TrimSpace(raw)))
		if !isChain {
			continue
		}
		for index, operator := range operators {
			left, right := strings.TrimSpace(operands[index]), strings.TrimSpace(operands[index+1])
			term := rangeSeekTerm{operator: operator}
			if property, ok := parseVariableProperty(left, variable); ok {
				term.property, term.operand = property, readRangeOperand(right)
			} else if property, ok := parseVariableProperty(right, variable); ok {
				term.property, term.operator, term.operand = property, mirroredComparison(operator), readRangeOperand(left)
			}
			if term.operand.known {
				terms = append(terms, term)
			}
		}
	}
	return terms
}

// nodeSeekPlan is the reading of one WHERE for one variable. Its parts are
// read in the order the index choice asks for them, so a lookup by id reads no
// more of the text than the id forms.
type nodeSeekPlan struct {
	where, variable string
	idParts         lazyReading[*idSeekForms]
	pointParts      lazyReading[*pointSeekForms]
	rangeParts      lazyReading[[]rangeSeekTerm]
	notNullPart     lazyReading[string]
	ordersMu        sync.Mutex
	orders          []*orderedSeekForm
	idPart          lazyReading[*idSeekTerm]
	equalityPart    lazyReading[*equalitySeekTerm]
	inPart          lazyReading[*inSeekTerm]
}

// idSeekForms are the id predicates of a WHERE.
type idSeekForms struct {
	// equalities are the whole WHERE, or its conjuncts, that are an id equality.
	equalities []*idSeekTerm
	// alternatives are the terms of a WHERE that is an OR, up to the first
	// that is no id equality; only complete ones can seek.
	alternatives []*idSeekTerm
	complete     bool
	// in is the whole WHERE as an id IN list; inConjuncts are its conjuncts.
	in          *idSeekTerm
	inConjuncts []*idSeekTerm
}

// pointSeekForms are the property predicates of a WHERE that a point seek can
// answer, each in the order written.
type pointSeekForms struct {
	inOr       [2]*inSeekTerm // both set, or none
	equalityOr [][2]*equalitySeekTerm
	// in and equality are the whole WHERE; the conjuncts are read when the
	// whole WHERE plans no seek.
	in                *inSeekTerm
	inConjuncts       []*inSeekTerm
	equality          *equalitySeekTerm
	equalityConjuncts []*equalitySeekTerm
	labelAlternatives []string // a conjunct (v:A OR v:B)
}

// noSeekForms are the forms of a MATCH without a WHERE.
var noSeekForms struct {
	ids    idSeekForms
	points pointSeekForms
}

// nodeSeekPlans are the plans of one WHERE by variable: a WHERE is read for
// the nodes its MATCH looks up, seldom more than one or two.
type nodeSeekPlans struct {
	mu    sync.Mutex
	first nodeSeekPlan
	more  []*nodeSeekPlan
}

// nodeSeekPlanFor returns the statement's plan of whereClause for variable.
func nodeSeekPlanFor(ctx context.Context, whereClause, variable string) *nodeSeekPlan {
	statement := pipelineClausePlanFor(ctx, whereClause)
	if statement == nil {
		return &nodeSeekPlan{where: whereClause, variable: variable}
	}
	plans := plannedAnalysis(ctx, statement, clauseAnalysisNodeSeek, whereClause, func(where string) *nodeSeekPlans {
		return &nodeSeekPlans{first: nodeSeekPlan{where: where, variable: variable}}
	})
	if plans.first.variable == variable {
		return &plans.first
	}
	plans.mu.Lock()
	defer plans.mu.Unlock()
	for _, plan := range plans.more {
		if plan.variable == variable {
			return plan
		}
	}
	plan := &nodeSeekPlan{where: whereClause, variable: variable}
	plans.more = append(plans.more, plan)
	return plan
}

// ids reads the id predicates.
func (p *nodeSeekPlan) ids(ctx context.Context) *idSeekForms {
	if p.where == "" {
		return &noSeekForms.ids
	}
	return p.idParts.get(ctx, func() *idSeekForms {
		forms := &idSeekForms{}
		clause := unwrapOuterParens(strings.TrimSpace(p.where))
		if clause == "" {
			return forms
		}
		if term := p.wholeIDEquality(ctx); term != nil {
			forms.equalities = append(forms.equalities, term)
		}
		// Any recognized id conjunct is safe to use as a pruning seek.
		if findTopLevelKeyword(clause, " AND ") > 0 {
			for _, conjunct := range splitTopLevelAndConjuncts(ctx, clause) {
				if term := readIDEquality(ctx, unwrapOuterParens(strings.TrimSpace(conjunct))); term != nil {
					forms.equalities = append(forms.equalities, term)
				}
			}
		}
		if terms := splitTopLevelOrTerms(clause); len(terms) > 1 {
			forms.complete = true
			for _, alternative := range terms {
				term := readIDEquality(ctx, unwrapOuterParens(strings.TrimSpace(alternative)))
				if term == nil {
					forms.complete = false
					break
				}
				forms.alternatives = append(forms.alternatives, term)
			}
		}
		forms.in = readIDIn(ctx, p.where)
		if findTopLevelKeyword(p.where, " AND ") > 0 {
			for _, conjunct := range splitTopLevelAndConjuncts(ctx, p.where) {
				if term := readIDIn(ctx, conjunct); term != nil {
					forms.inConjuncts = append(forms.inConjuncts, term)
				}
			}
		}
		return forms
	})
}

// points reads the property predicates a point seek can answer.
func (p *nodeSeekPlan) points(ctx context.Context) *pointSeekForms {
	if p.where == "" {
		return &noSeekForms.points
	}
	return p.pointParts.get(ctx, func() *pointSeekForms {
		forms := &pointSeekForms{}
		clause := unwrapOuterParens(strings.TrimSpace(p.where))
		if clause == "" {
			return forms
		}
		if left, right, ok := orSides(p.where); ok {
			forms.inOr = [2]*inSeekTerm{readIndexedIn(ctx, p.variable, left), readIndexedIn(ctx, p.variable, right)}
			if forms.inOr[0] == nil || forms.inOr[1] == nil {
				forms.inOr = [2]*inSeekTerm{}
			}
		}
		conjuncts := splitTopLevelAndConjuncts(ctx, clause)
		// An indexed OR can prune candidates when the entire OR is mandatory.
		// The shared splitter keeps top-level OR and XOR expressions intact.
		for _, conjunct := range conjuncts {
			if left, right, ok := orSides(unwrapOuterParens(strings.TrimSpace(conjunct))); ok {
				sides := [2]*equalitySeekTerm{readIndexedEquality(ctx, p.variable, left), readIndexedEquality(ctx, p.variable, right)}
				if sides[0] != nil || sides[1] != nil {
					forms.equalityOr = append(forms.equalityOr, sides)
				}
			}
		}
		forms.in, forms.equality = readIndexedIn(ctx, p.variable, clause), p.wholeEquality(ctx)
		if findTopLevelKeyword(clause, " AND ") > 0 {
			forms.labelAlternatives = whereLabelDisjunctionConjunct(p.variable, conjuncts)
			for _, conjunct := range conjuncts {
				term := unwrapOuterParens(strings.TrimSpace(conjunct))
				if in := readIndexedIn(ctx, p.variable, term); in != nil {
					forms.inConjuncts = append(forms.inConjuncts, in)
				}
				if equality := readIndexedEquality(ctx, p.variable, term); equality != nil {
					forms.equalityConjuncts = append(forms.equalityConjuncts, equality)
				}
			}
		}
		return forms
	})
}

// orSides cuts a predicate at its first top-level OR.
func orSides(predicate string) (left, right string, ok bool) {
	predicate = strings.TrimSpace(predicate)
	at := findTopLevelKeyword(predicate, " OR ")
	if at <= 0 {
		return "", "", false
	}
	left, right = strings.TrimSpace(predicate[:at]), strings.TrimSpace(predicate[at+len(" OR "):])
	return left, right, left != "" && right != ""
}

// ranges reads the comparisons of a property among the WHERE's conjuncts.
func (p *nodeSeekPlan) ranges(ctx context.Context) []rangeSeekTerm {
	return p.rangeParts.get(ctx, func() (terms []rangeSeekTerm) {
		return readRangeSeekTerms(ctx, p.variable, p.where)
	})
}

// orderedSeekForm is what an ORDER BY and the WHERE say about reading the rows
// from an index in their order: the sort keys, and for the first of them the
// range of its values and whether every row has one.
type orderedSeekForm struct {
	orderExpr string
	specs     []nodeOrderSpec
	direct    bool // every key is a property of the variable
	bounds    impliedRange
	nonNull   bool
}

// order reads orderExpr for the plan's variable and WHERE.
func (p *nodeSeekPlan) order(ctx context.Context, e *StorageExecutor, orderExpr string) *orderedSeekForm {
	p.ordersMu.Lock()
	defer p.ordersMu.Unlock()
	for _, form := range p.orders {
		if form.orderExpr == orderExpr {
			return form
		}
	}
	form := &orderedSeekForm{orderExpr: orderExpr}
	if form.specs, form.direct = e.parseNodeOrderSpecs(ctx, orderExpr, p.variable); form.direct {
		property := form.specs[0].propName
		form.bounds = readImpliedRange(ctx, p.variable, property, p.where)
		form.nonNull = e.indexedOrderRequiresNonNull(ctx, p.variable, property, p.where)
	}
	if ctx.Err() == nil {
		p.orders = append(p.orders, form)
	}
	return form
}

// notNull is the property a WHERE requires with IS NOT NULL, or "".
func (p *nodeSeekPlan) notNull(ctx context.Context, e *StorageExecutor) string {
	return p.notNullPart.get(ctx, func() string {
		property, _ := e.parseSimpleIndexedIsNotNull(ctx, p.variable, p.where)
		return property
	})
}

// wholeIDEquality is the WHERE when it is one id equality.
func (p *nodeSeekPlan) wholeIDEquality(ctx context.Context) *idSeekTerm {
	return p.idPart.get(ctx, func() *idSeekTerm {
		return readIDEquality(ctx, unwrapOuterParens(strings.TrimSpace(p.where)))
	})
}

// wholeEquality is the WHERE when it is one indexable equality.
func (p *nodeSeekPlan) wholeEquality(ctx context.Context) *equalitySeekTerm {
	return p.equalityPart.get(ctx, func() *equalitySeekTerm {
		return readIndexedEquality(ctx, p.variable, p.where)
	})
}

// wholeIn is the WHERE when it is one IN list and nothing else.
func (p *nodeSeekPlan) wholeIn(ctx context.Context) *inSeekTerm {
	return p.inPart.get(ctx, func() *inSeekTerm {
		return readIndexedIn(ctx, p.variable, p.where)
	})
}
