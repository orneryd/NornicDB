package cypher

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

// gdsDoubleText is a Double as GDS's values and messages print it, Java's
// Double.toString: 2.0, 1.0E7, Infinity.
func gdsDoubleText(value float64) string { return valueconvert.FormatFloat(value, 64) }

// gdsRoundedDoubleText is a Double as GDS's messages about Long values print
// it, with two decimals.
func gdsRoundedDoubleText(value float64) string {
	if math.IsInf(value, 0) {
		return gdsDoubleText(value)
	}
	return strconv.FormatFloat(value, 'f', 2, 64)
}

// gdsArgumentText is a procedure argument as GDS's messages print it: Java's
// text of the value.
func gdsArgumentText(ctx context.Context, value interface{}) string {
	switch typed := value.(type) {
	case nil:
		return "null"
	case string:
		return typed
	case map[string]interface{}:
		keys := mapKeyOrder(ctx, typed)
		if keys == nil {
			keys = appendSortedMapKeys(nil, typed)
		}
		parts := make([]string, len(keys))
		for i, key := range gdsNativeProjectionMapOrder(keys) {
			parts[i] = key + "=" + gdsArgumentText(ctx, typed[key])
		}
		return "{" + strings.Join(parts, ", ") + "}"
	}
	if isIntegerProcedureValue(value) {
		return strconv.FormatInt(toInt64(value), 10)
	}
	if number, isNumber := valueconvert.NumericFloat64(value); isNumber {
		return gdsDoubleText(number)
	}
	if items, isList := cypherListValue(value); isList {
		parts := make([]string, len(items))
		for i, item := range items {
			parts[i] = gdsArgumentText(ctx, item)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	return fmt.Sprint(value)
}

// gdsArgumentClass is the Java class of a procedure argument, which some of
// GDS's messages name where others name its type.
func gdsArgumentClass(value interface{}) string {
	if _, isMap := value.(map[string]interface{}); isMap {
		return "HashMap"
	}
	if _, isList := cypherListValue(value); isList {
		return "ArrayList"
	}
	return gdsJavaType(value)
}
