package cypher

import (
	"context"
	"strconv"
	"strings"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Cypher 25 functions (Neo4j 2025.11 to 2026.05): the string.* namespace and
// cardinality() (coll.* are in coll_functions.go). They follow Neo4j 2026.09: null in, null out;
// an argument of a type the signature excludes is the "Type mismatch"
// SyntaxError (cypherfn.TypeMismatchError); an index outside the list is
// "Function argument to 'f()' is out of range" (ArgumentError). Lists compare
// with Cypher's equality (1 is 1.0) and order with its orderability (null
// last), as ORDER BY does. They are NornicDB extensions under Cypher 5.
func init() {
	cypherfn.Register("string.indexof", fnStringIndexOf, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("string.join", fnStringJoin, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("string.regexreplace", fnStringRegexReplace, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("cardinality", fnCardinality, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("property_exists", fnPropertyExists, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
}

// stringArguments evaluates a string function's arguments: null is true when
// any is null; each must otherwise be a string.
func stringArguments(ctx cypherfn.Context, function string, args []string, count int) ([]string, bool, error) {
	if len(args) != count {
		return nil, false, argumentCountError(function, strconv.Itoa(count), len(args))
	}
	values, err := evalArgs(ctx, args)
	if err != nil {
		return nil, false, err
	}
	texts := make([]string, count)
	for index, value := range values {
		if value == nil {
			return nil, true, nil
		}
		text, ok := value.(string)
		if !ok {
			return nil, false, &cypherfn.TypeMismatchError{Function: function, Expected: "String", Value: value}
		}
		texts[index] = text
	}
	return texts, false, nil
}

// fnStringIndexOf is string.indexOf(text, search): the character offset of
// search's first occurrence in text, or -1.
func fnStringIndexOf(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	texts, null, err := stringArguments(ctx, "string.indexOf", args, 2)
	if err != nil || null {
		return nil, err
	}
	at := strings.Index(texts[0], texts[1])
	if at < 0 {
		return int64(-1), nil
	}
	return int64(len([]rune(texts[0][:at]))), nil
}

func fnStringJoin(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	if len(args) != 2 {
		return nil, argumentCountError("string.join", "2", len(args))
	}
	values, err := evalArgs(ctx, args)
	if err != nil || values[0] == nil || values[1] == nil {
		return nil, err
	}
	list, isList := cypherListValue(values[0])
	if !isList {
		return nil, &cypherfn.TypeMismatchError{Function: "string.join", Expected: "List<String>", Value: values[0]}
	}
	separator, ok := values[1].(string)
	if !ok {
		return nil, &cypherfn.TypeMismatchError{Function: "string.join", Expected: "String", Value: values[1]}
	}
	parts := make([]string, 0, len(list))
	for _, item := range list {
		if item == nil {
			continue
		}
		text, ok := item.(string)
		if !ok {
			return nil, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
				localization.CypherCoreStringJoinElementType(neo4jValueRepr(item)))
		}
		parts = append(parts, text)
	}
	return strings.Join(parts, separator), nil
}

// fnStringRegexReplace is string.regexReplace(text, regex, replacement):
// every match of regex replaced, with Java's replacement syntax ($1, ${name},
// \ escapes) as Neo4j uses. A replacement Java rejects is an error only when
// regex matches, as in Neo4j.
func fnStringRegexReplace(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	texts, null, err := stringArguments(ctx, "string.regexReplace", args, 3)
	if err != nil || null {
		return nil, err
	}
	re, err := GetCachedRegex(texts[1])
	if err != nil {
		return nil, newSemanticError("Neo.ClientError.Statement.SemanticError", "InvalidRegex", "Invalid Regex: "+err.Error())
	}
	value, err := cypherfn.RegexReplace(re, texts[0], texts[2])
	if err != nil {
		return nil, &classifiedCypherError{cause: err, code: "Neo.DatabaseError.Statement.ExecutionFailed", detail: "InvalidArgument"}
	}
	return value, nil
}

// fnCardinality is cardinality(value): a list's or map's number of items, a
// path's number of nodes and relationships.
func fnCardinality(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	if len(args) != 1 {
		return nil, argumentCountError("cardinality", "1", len(args))
	}
	value, err := ctx.Eval(args[0])
	if err != nil || value == nil {
		return nil, err
	}
	if elements, isPath := cypherPathElements(value); isPath {
		return int64(len(elements)), nil
	}
	if list, isList := cypherListValue(value); isList {
		return int64(len(list)), nil
	}
	if object, isMap := value.(map[string]interface{}); isMap {
		return int64(len(object)), nil
	}
	return nil, &cypherfn.TypeMismatchError{Function: "cardinality", Expected: "Map, Path or List<T>", Value: value}
}

// fnPropertyExists is property_exists(element, key), Cypher 25's
// PROPERTY_EXISTS(n, key), whose bare key canonicalizeFunctionAliases writes
// as a string: whether a node or relationship has a (non-null) property of
// that key. A null element gives null; anything else is a type mismatch.
func fnPropertyExists(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	if len(args) != 2 {
		return nil, argumentCountError("property_exists", "2", len(args))
	}
	values, err := evalArgs(ctx, args)
	if err != nil || values[0] == nil || values[1] == nil {
		return nil, err
	}
	key, isString := values[1].(string)
	if !isString {
		return nil, &cypherfn.TypeMismatchError{Function: "property_exists", Expected: "String", Value: values[1]}
	}
	var properties map[string]interface{}
	switch element := values[0].(type) {
	case *storage.Node:
		properties = element.Properties
	case *storage.Edge:
		properties = element.Properties
	default:
		return nil, &cypherfn.TypeMismatchError{Function: "property_exists", Expected: "Node or Relationship", Value: values[0]}
	}
	return properties[key] != nil, nil
}
