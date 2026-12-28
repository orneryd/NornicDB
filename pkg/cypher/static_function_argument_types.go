package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"iter"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// Compile-time function argument types.
//
// Neo4j checks the static type of every function argument when it compiles a
// statement, and rejects an argument whose type no signature of the function
// accepts with a SyntaxError "Type mismatch: expected X but was Y", whatever
// the data (toInteger(n) for a node n, toUpper(1), left('a', 'b'), …). A
// static type is known for literals, list and map literals, arithmetic over
// them (staticLiteralType), variables bound to nodes, relationships and
// paths, and variables bound to a literal by WITH … AS or UNWIND
// (staticTypeScope). Everything else is left to the row evaluator.

// staticArgumentType is what one argument position of a function accepts at
// compile time: the types as Neo4j names them in its error ("Float or
// Integer"), and the same list split into names. A position without options
// isn't checked.
type staticArgumentType struct {
	expected string
	options  []string
	// acceptsLists is set where Neo4j accepts a list without naming it in
	// the error (toInteger); the evaluator then rejects it at run time.
	acceptsLists bool
	// unlisted are types accepted although the error doesn't name them
	// (staticUnlistedArgumentTypes).
	unlisted []string
	// nestedLists retains the nested-list contract of a native APOC
	// constructor. Narrow numeric/boolean lists reach runtime coercion;
	// string lists, map-list literals and property-value unions do not.
	nestedLists bool
	// cypher25 is the check a Cypher 25 statement makes at the position
	// instead, where Neo4j 2026.09 checks it otherwise than 5.26
	// (staticCypher25Arguments); nil where both check it alike.
	cypher25 *staticArgumentType
}

// inVersion is the check a statement of the version (cypher25) makes at the
// argument's position.
func (argument staticArgumentType) inVersion(cypher25 bool) staticArgumentType {
	if cypher25 && argument.cypher25 != nil {
		return *argument.cypher25
	}
	return argument
}

// staticCypher25Arguments are the positions Neo4j 2026.09 checks otherwise
// than 5.26 when it compiles a Cypher 25 statement, as the types it accepts
// there; "" leaves the position unchecked. reverse(1) is left to run time
// (TypeError), with the same catalog signature, and toString also takes a
// map, a graph entity and a list whose elements aren't known to share one
// type (List<Any>: [1, 'a'], [null], []), but not a list known to hold one
// type ([1] is a List<Integer>), which it writes as text at run time
// (cypher25ValueText).
var staticCypher25Arguments = map[string][]string{
	"reverse":  {""},
	"tostring": {"Boolean, Float, Integer, Point, String, UUID, Duration, Date, Time, LocalTime, LocalDateTime, DateTime, Vector, List<Any>, Map, Node, Relationship or Path"},
}

// staticListAcceptingFunctions accept a list argument at compile time
// although their "Type mismatch" error doesn't list one.
var staticListAcceptingFunctions = map[string]bool{"tointeger": true}

// staticUnlistedArgumentTypes are the Cypher 25 types (VECTOR, UUID) a
// function accepts that its Neo4j 5.26 "Type mismatch" error, the one this
// check writes, doesn't name: toString takes both; size, toIntegerList and
// toFloatList and vector similarity accept a vector (not toStringList or
// toBooleanList). Keep extension types out of the pinned 5.26 catalog.
var staticUnlistedArgumentTypes = map[string][]string{
	"tostring": {"Vector", "UUID"}, "size": {"Vector"}, "tointegerlist": {"Vector"}, "tofloatlist": {"Vector"},
	"vector.similarity.cosine": {"Vector"}, "vector.similarity.euclidean": {"Vector"},
}

// staticCatalogTypeNames are the catalog's argument types
// (cypherFunctionCatalog) as Neo4j names them in a compile-time "Type
// mismatch": where a MAP is expected a node or relationship is accepted too.
// Neo4j checks no other type at compile time (POINT, the temporal types,
// ANY), so a position of any other type isn't checked.
var staticCatalogTypeNames = map[string][]string{
	"INTEGER":               {"Integer"},
	"FLOAT":                 {"Float"},
	"STRING":                {"String"},
	"BOOLEAN":               {"Boolean"},
	"DURATION":              {"Duration"},
	"MAP":                   {"Map", "Node", "Relationship"},
	"NODE":                  {"Node"},
	"RELATIONSHIP":          {"Relationship"},
	"PATH":                  {"Path"},
	"LIST<ANY>":             {"List<T>"},
	"LIST<STRING>":          {"List<String>"},
	"LIST<INTEGER | FLOAT>": {"List<Float>", "List<Integer>", "List<Number>"},
	"VECTOR":                {"Vector"},
	"UUID":                  {"UUID"},
}

// staticTypeNameOrder is the order Neo4j lists types in a "Type mismatch"
// error: "Boolean, Float, Integer or String", "Map, Node, Relationship,
// String or List<T>", "Float, Integer or Duration".
var staticTypeNameOrder = []string{
	"Boolean", "Float", "Integer", "Number", "Map", "Node", "Relationship", "Path", "Point", "String",
	"Duration", "Date", "Time", "LocalTime", "LocalDateTime", "DateTime", "Vector", "UUID",
	"List<Float>", "List<Integer>", "List<Number>", "List<String>", "List<T>",
}

// staticArgumentOverrides are positions Neo4j 5.26 checks otherwise than its
// signatures say: toString(input :: ANY) accepts only these types, and every
// argument of trim, whose catalog entries list a trim specification first, is
// a STRING.
var staticArgumentOverrides = map[string][]string{
	"tostring": {"Boolean, Float, Integer, Point, String, Duration, Date, Time, LocalTime, LocalDateTime or DateTime"},
	"trim":     {"String", "String", "String"},
}

// staticFunctionArguments are the argument types Neo4j checks at compile
// time, per function (lower-case name) and argument position, from the
// function catalog's signatures: a position accepts what any signature
// accepts there, and isn't checked when some signature takes a type Neo4j
// doesn't check. Checked against Neo4j 5.26 with a literal of a wrong type at
// every position of every function. Positions past the end aren't checked,
// nor is a function with a NornicDB extension form, whose entry doesn't list
// its arguments (format(template, values…)): its evaluator rejects what
// neither form takes.
var staticFunctionArguments, staticFunctionArgumentsByCount, maxStaticFunctionNameLength = buildStaticFunctionArguments()

// buildStaticFunctionArguments builds staticFunctionArguments, and for an
// overloaded function whose signatures take different types at a position
// for different argument counts (uuid(name :: STRING), uuid(mostSigBits ::
// INTEGER, leastSigBits :: INTEGER)), the types for each argument count from
// the signatures that take that many: Neo4j picks the overload by argument
// count first, so uuid(1) is a type mismatch (expected String).
func buildStaticFunctionArguments() (map[string][]staticArgumentType, map[string]map[int][]staticArgumentType, int) {
	signatures := make(map[string][][]ProcedureParam)
	extensions := make(map[string]bool)
	for _, function := range cypherFunctionCatalog {
		name := lowerASCII(function.name)
		if function.arguments == nil {
			extensions[name] = true
		}
		if function.arguments == nil || functionSyntaxForms[name] {
			continue
		}
		signatures[name] = append(signatures[name], function.arguments)
	}
	built := make(map[string][]staticArgumentType, len(signatures))
	byCount := make(map[string]map[int][]staticArgumentType)
	longest := 0
	// Native APOC constructors are registered outside the built-in catalog.
	// Keep their signature checks in the same literal/parameter/scope owner.
	built["apoc.map.frompairs"] = []staticArgumentType{{expected: "List<List<T>>", options: []string{"List<List<T>>"}, nestedLists: true}}
	longest = len("apoc.map.frompairs")
	for name, all := range signatures {
		if extensions[name] {
			continue
		}
		arguments, checked := staticArgumentTypesOf(name, all)
		if !checked {
			continue
		}
		attachCypher25Arguments(name, arguments)
		built[name] = arguments
		longest = max(longest, len(name))
		maximum := 0
		for _, signature := range all {
			maximum = max(maximum, len(signature))
		}
		for count := 0; count <= maximum; count++ {
			var taking [][]ProcedureParam
			for _, signature := range all {
				if signatureRequiredArguments(signature) <= count && count <= len(signature) {
					taking = append(taking, signature)
				}
			}
			if len(taking) == 0 || len(taking) == len(all) {
				continue
			}
			if counted, ok := staticArgumentTypesOf(name, taking); ok {
				attachCypher25Arguments(name, counted)
				if byCount[name] == nil {
					byCount[name] = make(map[int][]staticArgumentType)
				}
				byCount[name][count] = counted
			}
		}
	}
	return built, byCount, longest
}

// attachCypher25Arguments gives each argument position of name the type
// Neo4j 2026.09 checks under Cypher 25, where it differs
// (staticCypher25Arguments; "" is unchecked).
func attachCypher25Arguments(name string, arguments []staticArgumentType) {
	for index, accepted := range staticCypher25Arguments[name] {
		if index >= len(arguments) {
			break
		}
		cypher25 := staticArgumentType{}
		if accepted != "" {
			cypher25 = staticArgumentType{expected: accepted, options: slices.Collect(staticTypeChoices(accepted))}
		}
		arguments[index].cypher25 = &cypher25
	}
}

// signatureRequiredArguments is how many of a signature's arguments have no
// default (functionArities' rule).
func signatureRequiredArguments(signature []ProcedureParam) int {
	required := 0
	for _, argument := range signature {
		if argument.Default == "" && !argument.Optional {
			required++
		}
	}
	return required
}

// staticArgumentTypesOf is the static check of each argument position of
// name over signatures: a position accepts what any of them accepts there,
// and isn't checked when one takes a type Neo4j doesn't check. checked is
// false when no position is.
func staticArgumentTypesOf(name string, signatures [][]ProcedureParam) ([]staticArgumentType, bool) {
	var typed [][]string
	unchecked := make(map[int]bool)
	for _, signature := range signatures {
		for index, argument := range signature {
			for len(typed) <= index {
				typed = append(typed, nil)
			}
			options, known := staticCatalogTypeOptions(argument.Type)
			if !known {
				unchecked[index] = true
				continue
			}
			for _, option := range options {
				if !containsString(typed[index], option) {
					typed[index] = append(typed[index], option)
				}
			}
		}
	}
	arguments := make([]staticArgumentType, len(typed))
	checked := false
	for index, options := range typed {
		if override, ok := staticArgumentOverrides[name]; ok && index < len(override) {
			options = slices.Collect(staticTypeChoices(override[index]))
		} else if unchecked[index] {
			continue
		}
		ordered := make([]string, 0, len(options))
		for _, typeName := range staticTypeNameOrder {
			if containsString(options, typeName) {
				ordered = append(ordered, typeName)
			}
		}
		arguments[index] = staticArgumentType{expected: joinTypeNames(ordered), options: ordered, acceptsLists: staticListAcceptingFunctions[name], unlisted: staticUnlistedArgumentTypes[name]}
		checked = true
	}
	return arguments, checked
}

// staticCatalogTypeOptions names a catalog type ("INTEGER | FLOAT", "LIST<ANY>")
// as the types Neo4j checks it against at compile time
// (staticCatalogTypeNames); known is false when Neo4j doesn't check it.
func staticCatalogTypeOptions(catalogType string) (options []string, known bool) {
	if names, ok := staticCatalogTypeNames[catalogType]; ok {
		return names, true
	}
	// VECTOR | LIST<INTEGER | FLOAT> is two parts: the bar inside <…> is the
	// list element's.
	for _, part := range splitTopLevelTypeUnion(catalogType) {
		names, ok := staticCatalogTypeNames[strings.TrimSpace(part)]
		if !ok {
			return nil, false
		}
		options = append(options, names...)
	}
	return options, true
}

// joinTypeNames writes type names as Neo4j lists them in an error: "Float",
// "Float or Integer", "Map, Node or Relationship".
func joinTypeNames(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " or " + names[len(names)-1]
}

// lookupStaticFunctionArguments finds name in staticFunctionArguments
// case-insensitively without allocating: every identifier followed by "(" in
// a statement (MATCH (, CASE (, …) passes through it.
func lookupStaticFunctionArguments(name string) ([]staticArgumentType, bool) {
	if len(name) > maxStaticFunctionNameLength {
		return nil, false
	}
	return lookupLowerASCII(staticFunctionArguments, name)
}

// lookupLowerASCII looks name up in a map keyed by lower-cased names
// without allocating: the key is lowered into a stack buffer, which the
// compiler doesn't copy for a map index. A name longer than 64 bytes is
// not found.
func lookupLowerASCII[V any](table map[string]V, name string) (V, bool) {
	var buffer [64]byte
	if len(name) > len(buffer) {
		var zero V
		return zero, false
	}
	for i := 0; i < len(name); i++ {
		buffer[i] = asciiLowerByte(name[i])
	}
	value, ok := table[string(buffer[:len(name)])]
	return value, ok
}

// accepts reports whether an argument of static type typeName fits. Neo4j
// coerces an Integer where a Float is expected, so that is accepted too; an
// unknown type ("") always is.
// staticTypeChoices yields each type a static type names, in order: a type
// that names several possible types ("Float, Integer, String or List<T>",
// the type of 1 + x for an unknown x) splits at its top-level separators,
// and a single type is itself. It allocates nothing: a caller that stores,
// indexes or rewrites the alternatives materializes its own slice
// (slices.Collect).
func staticTypeChoices(typeName string) iter.Seq[string] {
	return func(yield func(string) bool) {
		if !strings.Contains(typeName, ", ") && !strings.Contains(typeName, " or ") {
			yield(typeName)
			return
		}
		start, depth := 0, 0
		for index := 0; index < len(typeName); index++ {
			switch typeName[index] {
			case '<':
				depth++
			case '>':
				depth--
			}
			if depth != 0 {
				continue
			}
			width := 0
			if strings.HasPrefix(typeName[index:], ", ") {
				width = 2
			} else if strings.HasPrefix(typeName[index:], " or ") {
				width = 4
			}
			if width > 0 {
				if !yield(typeName[start:index]) {
					return
				}
				start = index + width
				index = start - 1
			}
		}
		yield(typeName[start:])
	}
}

// staticTypeChoiceCount is how many types a static type names
// (staticTypeChoices), without materializing them.
func staticTypeChoiceCount(typeName string) int {
	count := 0
	for range staticTypeChoices(typeName) {
		count++
	}
	return count
}

// staticTypeChoiceNamed reports whether a static type names name among its
// alternatives, without materializing them.
func staticTypeChoiceNamed(typeName, name string) bool {
	for choice := range staticTypeChoices(typeName) {
		if choice == name {
			return true
		}
	}
	return false
}

// staticArgumentMismatch is Neo4j's compile-time error for an argument of the
// wrong static type.
func staticArgumentMismatch(argument staticArgumentType, typeName string) error {
	return typeNameMismatchError(argument.expected, typeName)
}

// forEachStaticFunctionArgument checks every call to a built-in function in
// text, outside string literals, quoted names and comments, including nested
// calls: a
// call with an argument count outside the function's arity (functionArities)
// is Neo4j's compile-time SyntaxError, and check is called for every
// argument of a function in staticFunctionArguments. A DISTINCT before an aggregate's
// argument is not part of it, and trim([LEADING | TRAILING | BOTH]
// [characters] FROM source) checks its characters and source (trimFromArguments).
func forEachStaticFunctionArgument(ctx context.Context, text string, check func(argument staticArgumentType, expression string, at int) error) error {
	// A type after :: or TYPED is no call (x IS :: VECTOR(3)).
	text = maskTypePredicateTypes(text)
	for index := 0; index < len(text); {
		// A comment is trivia: its text is neither a call nor an argument
		// (range('bad') in /* range('bad') */ is a comment).
		if text[index] == '/' {
			if end := queryCommentEnd(text, index); end >= 0 {
				index = end
				continue
			}
		}
		switch cypherStringLexicalByte(text[index]) {
		case cypherStringQuoteClass:
			index = skipQuotedSemanticText(text, index)
			continue
		}
		name, ok := cyphertext.ScanIdentifier(text, index)
		if !ok {
			index++
			continue
		}
		if !functionNameStartsAt(text, index) {
			index = name.End
			continue
		}
		if index > 0 && text[index-1] == ':' {
			// A label or type name (n:Label, [:TYPE]); a map value written
			// without a space ({a:toUpper(x)}) is a call like any other.
			if open := queryGapEnd(text, name.End); open >= len(text) || text[open] != '(' {
				index = name.End
				continue
			}
		}
		if precededByTypeAnnotation(text, index) {
			// `x IS :: DATE` names a type, not a call: in a REQUIRE { ... }
			// block the next entry may start with "(", which must not read
			// as DATE(...).
			index = name.End
			continue
		}
		// A qualified name has one canonical identity in validation and dispatch.
		parts, end := dottedNameParts(text, name.End, true, dottedNameIdentity)
		name.Value, name.End = name.Value+parts, end

		// Comments between a name and its argument list are trivia too, so
		// substring /* … */ (…) is the call its arguments make.
		open := queryGapEnd(text, name.End)
		if open >= len(text) || text[open] != '(' {
			index = name.End
			continue
		}
		if isReduceFormFunction(name.Value) {
			if err := checkReduceForm(name.Value, text, open, check); err != nil {
				return err
			}
			index = open + 1
			continue
		}
		arguments, typed := lookupStaticFunctionArguments(name.Value)
		arity, counted := lookupFunctionArity(name.Value)
		if !typed && !counted {
			index = open + 1
			continue
		}
		closing := cyphertext.FindMatchingDelimiter(text, open, '(', ')', cyphertext.OpeningDelimiter)
		if closing < 0 {
			return nil
		}
		inner := strings.TrimSpace(text[open+1 : closing])
		argumentSource := cyphertext.ReadFunctionArgumentSource(inner, cyphertext.AllArgumentModifier|cyphertext.DistinctArgumentModifier, distinctFollowsAsName)
		inner = inner[argumentSource.Arguments.Start:argumentSource.Arguments.End]
		if strings.EqualFold(name.Value, "trim") {
			if parameters, fromForm := trimFromArguments(ctx, inner); fromForm {
				for _, expression := range parameters {
					if err := check(arguments[0], expression, open+1); err != nil {
						return err
					}
				}
				index = open + 1
				continue
			}
		}
		var buffer [8]string
		expressions := appendTopLevelComma(buffer[:0], inner)
		if counted {
			if err := checkFunctionArity(name.Value, arity, len(expressions)); err != nil {
				return err
			}
		}
		byCount, _ := lookupLowerASCII(staticFunctionArgumentsByCount, name.Value)
		if overload, found := byCount[len(expressions)]; found {
			arguments = overload
		}
		if strings.EqualFold(name.Value, "format") {
			arguments, typed = staticFormatArguments(ctx, expressions), true
		}
		if len(expressions) > 0 {
			if err := checkStaticLiteralArguments(name.Value, expressions); err != nil {
				return err
			}
		}
		if typed {
			for position, expression := range expressions {
				if position >= len(arguments) {
					break
				}
				if len(arguments[position].options) == 0 {
					continue // a position no type is checked at
				}
				if err := check(arguments[position], expression, open+1); err != nil {
					return err
				}
			}
		}
		index = open + 1
	}
	return nil
}

// precededByTypeAnnotation reports whether the identifier at index is written
// as a type: after "::", "TYPED", or the ZONED / LOCAL qualifier of a temporal
// type (IS :: ZONED DATETIME, IS TYPED LOCAL TIME).
func precededByTypeAnnotation(text string, index int) bool {
	end := index
	for end > 0 && cyphertext.IsWhitespaceAt(text, end-1) {
		end--
	}
	if end >= 2 && text[end-2:end] == "::" {
		return true
	}
	start := end
	for start > 0 && cyphertext.NamePartAt(text, start-1) {
		start--
	}
	word := text[start:end]
	switch {
	case strings.EqualFold(word, "TYPED"):
		return true
	case strings.EqualFold(word, "ZONED"), strings.EqualFold(word, "LOCAL"):
		return precededByTypeAnnotation(text, start)
	}
	return false
}

// trimFromArguments reads trim's FROM form, trim([LEADING | TRAILING |
// BOTH] [characters] FROM source), and returns its STRING arguments: the
// characters when given, and the source. fromForm is false for trim(source).
func trimFromArguments(ctx context.Context, inner string) (arguments []string, fromForm bool) {
	from := topLevelKeywordIndex(ctx, inner, "FROM")
	if from < 0 {
		return nil, false
	}
	spec := strings.TrimSpace(inner[:from])
	for _, mode := range []string{"LEADING", "TRAILING", "BOTH"} {
		if startsWithKeywordFold(spec, mode) {
			spec = strings.TrimSpace(spec[len(mode):])
			break
		}
	}
	if spec != "" {
		arguments = append(arguments, spec)
	}
	return append(arguments, strings.TrimSpace(inner[from+len("FROM"):])), true
}

// validateStaticFunctionArguments rejects a function called with a literal
// argument whose static type it doesn't accept (labels('x'), toUpper(1),
// keys([1]), length(1 + 1), …) anywhere in the statement: projections, WHERE,
// CASE, ORDER BY, SET values, pattern properties and subquery bodies.
// Variables are checked clause by clause (validateStaticFunctionVariables).
func validateStaticFunctionArguments(ctx context.Context, cypher string, cypher25 bool) error {
	return forEachStaticFunctionArgument(ctx, cypher, func(argument staticArgumentType, expression string, _ int) error {
		argument = argument.inVersion(cypher25)
		typeName := staticTextType(ctx, expression)
		if !argument.accepts(typeName) {
			// Only the scoped pass knows which path contains relationship endpoints.
			// Preserve the usual List<Node> proof for ordinary paths there.
			if indexASCIIFold(expression, "nodes") >= 0 && len(edgeEndpointVariables(cypher)) > 0 {
				return nil
			}

			// The literal pass has no MATCH bindings. Report a temporal
			// addition involving a variable in the scoped pass, where an
			// indexed property and the whole property have different types.
			if !cypher25 && strings.Contains(expression, "+") &&
				!forEachSemanticExpressionReference(expression, func(string, string, bool, int) bool { return false }) {
				if _, ok := (staticTypeScope{}).temporalAdditionInput(ctx, expression); ok {
					return nil
				}
			}
			return staticArgumentMismatch(argument, typeName)
		}
		return nil
	})
}

// staticFormatTemporalTypes are the types format()'s value takes in Neo4j.
const staticFormatTemporalTypes = "Duration, Date, Time, LocalTime, LocalDateTime or DateTime"

// staticFormatArguments is the static check of format(value [, pattern]):
// the value is a temporal value or duration, or a string (NornicDB's printf
// form, format(template, values…)), and when the value is known to be
// temporal the pattern is a string (format(1, 'yyyy') and
// format(date(…), 1) are Neo4j's compile-time type mismatch). The printf
// form's values aren't checked.
func staticFormatArguments(ctx context.Context, expressions []string) []staticArgumentType {
	value := slices.Collect(staticTypeChoices(staticFormatTemporalTypes + " or String"))
	arguments := []staticArgumentType{{expected: staticFormatTemporalTypes, options: value}}
	if len(expressions) == 2 {
		typeName := staticTextType(ctx, expressions[0])
		if typeName != "" && staticTypeChoiceNamed(staticFormatTemporalTypes, typeName) {
			arguments = append(arguments, staticArgumentType{expected: "String", options: []string{"String"}})
		}
	}
	return arguments
}

// validateStaticFunctionParameters rejects a function called with a
// parameter whose value's type no signature accepts there, as Neo4j does when
// it compiles a statement with its parameters: coll.sort($l) for l = 1 is
// "Type mismatch for parameter 'l': expected List<T> but was Integer", in
// Cypher 5 and 25 alike. As in Neo4j, a Float parameter and a list's
// elements are checked only at run time, where a value of the wrong type is
// the function's TypeError. It scans the statement only when a parameter
// follows an opening parenthesis or a comma, so parameterized statements on
// hot paths cost one byte scan.
func validateStaticFunctionParameters(ctx context.Context, cypher string, params map[string]interface{}, cypher25 bool) error {
	if len(params) == 0 || !parameterMayBeFunctionArgument(cypher) {
		return nil
	}
	var unwound map[string]string
	if strings.IndexByte(cypher, '[') >= 0 {
		unwound = unwindParameterBindings(ctx, cypher)
	}
	return forEachStaticFunctionArgument(ctx, cypher, func(argument staticArgumentType, expression string, _ int) error {
		// A Cypher 25 statement's arguments are checked as Neo4j 2026.09
		// checks them (toString takes any value there).
		argument = argument.inVersion(cypher25)
		expression = strings.TrimSpace(expression)
		if parameter, bound := unwound[expression]; bound {
			// UNWIND [$s] AS x binds x to $s's value, typed as Neo4j
			// types it: radians(x) for s = 'xy' is a type mismatch.
			operand := staticParameterOperand(params[parameter])
			if !operand.known() || operand.fits(argument.accepts) {
				return nil
			}
			return typeNameMismatchError(argument.expected, operand.display)
		}
		if len(expression) < 2 || expression[0] != '$' {
			return nil
		}
		name, ok := cyphertext.ScanIdentifier(expression, 1)
		if !ok || name.End != len(expression) {
			return nil
		}
		// A missing parameter (nil) has no static type.
		operand := staticParameterOperand(params[name.Value])
		if !operand.known() || operand.fits(argument.accepts) {
			return nil
		}
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentType",
			localization.CypherCoreParameterTypeMismatch(name.Value, argument.expected, operand.display))
	})
}

// unwindParameterBindings maps each variable an UNWIND of a one-parameter
// list binds (UNWIND [$s] AS x) to the parameter's name, when the statement
// binds that name nowhere else (no second AS x), so a later binding can't be
// taken for it.
func unwindParameterBindings(ctx context.Context, cypher string) map[string]string {
	var bindings map[string]string
	for start := 0; ; {
		index := findKeywordIndexInContext(ctx, cypher[start:], "UNWIND")
		if index < 0 {
			return bindings
		}
		body := cypher[start+index+len("UNWIND"):]
		start += index + len("UNWIND")
		as := findKeywordIndexInContext(ctx, body, "AS")
		if as < 0 {
			continue
		}
		source := strings.TrimSpace(body[:as])
		alias, ok := cyphertext.ScanIdentifier(strings.TrimSpace(body[as+len("AS"):]), 0)
		if !ok || len(source) < 4 || !isListLiteral(source) {
			continue
		}
		parameter := strings.TrimSpace(source[1 : len(source)-1])
		name, isParameter := cyphertext.ScanIdentifier(parameter, 1)
		if !isParameter || parameter[0] != '$' || name.End != len(parameter) {
			continue
		}
		if strings.Count(cypher, "AS "+alias.Value) != 1 {
			continue
		}
		if bindings == nil {
			bindings = make(map[string]string)
		}
		bindings[alias.Value] = name.Value
	}
}

// parameterMayBeFunctionArgument is validateStaticFunctionParameters' quick
// check: a $ right after "(" or ",", spaces aside.
func parameterMayBeFunctionArgument(cypher string) bool {
	for index := strings.IndexByte(cypher, '$'); index >= 0; {
		before := index
		for before > 0 && cyphertext.IsWhitespaceAt(cypher, before-1) {
			before--
		}
		if before > 0 && (cypher[before-1] == '(' || cypher[before-1] == ',' || cypher[before-1] == '[') {
			return true
		}
		next := strings.IndexByte(cypher[index+1:], '$')
		if next < 0 {
			return false
		}
		index += 1 + next
	}
	return false
}

// staticTypeScope is what a clause knows about its variables' static types:
// the binding kinds of pattern variables (a node, a relationship, a list of
// relationships, a path) and the literal types of variables bound by WITH …
// AS or UNWIND.
type staticTypeScope struct {
	kinds  matchSemanticScope
	values map[string]string
	// derived preserves operator constraints of projected expressions whose exact type is unknown.
	derived map[string]staticOperand
	// members are the member types of the variables a WITH bound to a map
	// literal in a Cypher 25 statement (projectStaticValueMembers).
	members map[string]map[string]staticOperand
	params  map[string]interface{}
	// complete is set when kinds holds every variable the clause can read
	// (validateMatchSemanticScopes' walk), so an expression naming any
	// other variable reads an undefined one (Neo4j: "Variable `x` not
	// defined").
	complete bool
	// cypher25 is set for a Cypher 25 statement, which the checks hold to
	// Neo4j 2026.09's compile-time rules ('a' + true is a string there); a
	// Cypher 5 statement keeps Neo4j 5.26's (#907).
	cypher25 bool
}

// bound reports whether variable is bound in scope.
func (scope staticTypeScope) bound(variable string) bool {
	if _, bound := scope.kinds[variable]; bound {
		return true
	}
	_, bound := scope.values[variable]
	return bound
}

// typeOf is the static type name of variable, or "" when it isn't known.
func (scope staticTypeScope) typeOf(variable string) string {
	kind, bound := scope.kinds[variable]
	if !bound {
		return scope.values[variable]
	}
	switch kind {
	case matchBindingNode:
		return "Node"
	case matchBindingRelationship:
		return "Relationship"
	case matchBindingRelationshipList:
		return "List<Relationship>"
	case matchBindingNodeList:
		return "List<Node>"
	case matchBindingPath:
		return "Path"
	}
	return scope.values[variable]
}

// staticMemberAccessBase is the variable a member read starts from
// (m.a, m['a'], m.a.b), whose member types a Cypher 25 statement knows
// (staticTypeScope.members).
func staticMemberAccessBase(expression string) (string, bool) {
	expression = strings.TrimSpace(expression)
	base, ok := cyphertext.ScanIdentifier(expression, 0)
	if !ok || base.End == len(expression) {
		return "", false
	}
	for index := base.End; index < len(expression); {
		switch expression[index] {
		case '.':
			next, ok := cyphertext.ScanIdentifier(expression, index+1)
			if !ok {
				return "", false
			}
			index = next.End
		case '[':
			closing := cyphertext.FindMatchingDelimiter(expression, index, '[', ']', cyphertext.OpeningDelimiter)
			if closing < 0 {
				return "", false
			}
			if _, literal := cyphertext.DecodeString(strings.TrimSpace(expression[index+1:closing]), cyphertext.AcceptedSource); !literal {
				return "", false
			}
			index = closing + 1
		default:
			return "", false
		}
	}
	return base.Value, true
}

// staticExpressionType is the static type of expression in scope, the
// operator check's (operandOf); a parameter read with the run's values is
// the parameter's (propertyAccessExpressionType).
func (scope staticTypeScope) staticExpressionType(ctx context.Context, expression string) string {
	if len(scope.params) > 0 && strings.HasPrefix(strings.TrimSpace(expression), "$") {
		return propertyAccessExpressionType(ctx, expression, scope.values, scope.params)
	}
	return scope.operandOf(ctx, expression).typeName()
}

// validateStaticFunctionVariablesTyped rejects function arguments whose static
// type does not fit their signature. scopeOf builds the scope lazily; typeOf
// uses either the ordinary expression typer or a local scope's cached checker.
//
// An argument that reads a variable a comprehension, quantifier or reduce of
// text binds around it is not typed here: this scope doesn't hold that
// variable, and the construct's own check (checkScoped) types the argument
// with it. Typing it here as well typed every nested construct once for each
// enclosing scope, which grew exponentially with the nesting depth (NOR-150).
func validateStaticFunctionVariablesTyped(ctx context.Context, text string, scopeOf func() staticTypeScope, typeOf func(staticTypeScope, context.Context, string) string) error {
	var scope *staticTypeScope
	var locals map[string]struct{}
	return forEachStaticFunctionArgument(ctx, text, func(argument staticArgumentType, expression string, at int) error {
		for {
			// abs((d)) reads d (abs(( (d))) after checkedWithoutUnaryPlus
			// blanks a unary plus).
			inner, enclosed := stripEnclosingExpressionParentheses(strings.TrimSpace(expression))
			if !enclosed {
				break
			}
			expression = inner
		}
		variable := simpleSemanticIdentifier(expression)
		base, property := entityPropertyRead(expression)
		// A call is typed by the operator check like any other argument
		// (size(properties(m)) is size of a Map, Neo4j's compile-time type
		// mismatch); the call's own arguments are checked as calls of
		// their own.
		call := inspectFunctionCall(strings.TrimSpace(expression), qualifiedFunctionCall, "", nil)
		switch {
		case property:
			variable = base
		default:
			if memberBase, member := staticMemberAccessBase(expression); member {
				variable = memberBase // its members' types (Cypher 25)
			} else if variable == "" && !mayNeedStaticTypeCheck(expression) && !call {
				return nil
			}
		}
		if scope == nil {
			built := scopeOf()
			scope = &built
		}
		argument = argument.inVersion(scope.cypher25)
		if locals == nil {
			locals = expressionLocalBindings(text)
		}
		if !forEachSemanticExpressionReference(expression, func(variable, _ string, _ bool, _ int) bool {
			_, local := locals[variable]
			return !local || !localVariableShadowsAt(text, at, variable)
		}) {
			return nil // the comprehension owner checks its local types
		}
		// The shared CASE result-type owner combines branches before checking
		// the signature: reject only when no result type fits, otherwise
		// retain runtime validation of the selected branch.
		// A node's or relationship's property is a property value, never an
		// entity or a map (labels(n.x), id(n.x), point(n.x) are Neo4j's
		// compile-time SyntaxError); another base's member has the type the
		// scope knows for it (a Cypher 25 map's), or none.
		typeName := typeOf(*scope, ctx, expression)
		if typeName == "" || argument.accepts(typeName) {
			return nil
		}
		if localVariableShadowsAt(text, at, variable) {
			return nil // the argument reads a local of that name
		}
		if !scope.cypher25 && strings.Contains(expression, "+") {
			if input, ok := scope.temporalAdditionInput(ctx, expression); ok {
				typeName = argument.temporalAdditionMismatch(input, typeName)
			}
		}
		return staticArgumentMismatch(argument, typeName)
	})
}

// temporalAdditionInput identifies the peer of a temporal constructor.
// It is used only for diagnostics after signature admission has failed.
func (scope staticTypeScope) temporalAdditionInput(ctx context.Context, expression string) (staticOperand, bool) {
	left, right, op, ok := splitRowArithmeticTier(strings.TrimSpace(expression), "+-")
	if !ok || op != '+' {
		return staticOperand{}, false
	}
	a, b := scope.operandOf(ctx, left), scope.operandOf(ctx, right)
	if a.temporal() || a.duration() {
		return b, true
	}
	if b.temporal() || b.duration() {
		return a, true
	}
	return staticOperand{}, false
}

// staticPropertyValueType is the static type of a node's or relationship's
// property, as Neo4j names it in a type mismatch: any value a property can
// hold.
const staticPropertyValueType = "Boolean, Float, Integer, Number, Point, String, Duration, Date, Time, LocalTime, LocalDateTime, DateTime, List<Boolean>, List<Float>, List<Integer>, List<Number>, List<Point>, List<String>, List<Duration>, List<Date>, List<Time>, List<LocalTime>, List<LocalDateTime> or List<DateTime>"

// entityPropertyRead reports whether expression reads one property of a
// variable (n.x), and the variable.
func entityPropertyRead(expression string) (string, bool) {
	base, chain, ok := rowPropertyChainShape(strings.TrimSpace(expression))
	if !ok || strings.IndexByte(chain, '.') >= 0 {
		return "", false
	}
	return base, true
}

// checkReduceForm is Neo4j's compile-time check of a reduce or allReduce
// call whose parentheses open at open: the call must have the function's
// form (parseReduceForm), a list of a known type must be a list, and an
// allReduce predicate of a known type a boolean.
func checkReduceForm(function, text string, open int, check func(staticArgumentType, string, int) error) error {
	closing := cyphertext.FindMatchingDelimiter(text, open, '(', ')', cyphertext.OpeningDelimiter)
	if closing < 0 {
		return nil
	}
	form, ok := parseReduceForm(function, text[open+1:closing])
	if !ok {
		entry := reduceFormEntries[lowerASCII(function)]
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidSyntax", localization.CypherCoreReduceFormInvalidSyntax(entry.name, entry.signature))
	}
	if err := check(staticArgumentType{expected: "List<T>", options: []string{"List<T>"}}, form.list, open+1); err != nil || !form.all {
		return err
	}
	return check(staticArgumentType{expected: "Boolean", options: []string{"Boolean"}}, form.predicate, closing) // inside the scope of acc and the element
}

// reduceFormEntries are the catalog entries of reduce and allReduce, by
// lower-case name, whose signatures their form errors quote.
var reduceFormEntries = func() map[string]cypherFunctionSpec {
	entries := make(map[string]cypherFunctionSpec, 2)
	for _, entry := range cypherFunctionCatalog {
		if isReduceFormFunction(entry.name) {
			entries[lowerASCII(entry.name)] = entry
		}
	}
	return entries
}()
