package cypher

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/localization"
)

func (e *StorageExecutor) evaluateRowExtensionFunction(ctx context.Context, function, argument string, values map[string]interface{}) (value interface{}, matched bool, resolved bool, err error) {
	name := lowerASCII(function)
	// An argument's error is the function's: eval keeps the first one, and it
	// replaces whatever the function would return.
	var argumentErr error
	defer func() {
		if argumentErr != nil {
			value, resolved, err = nil, false, argumentErr
		}
	}()
	eval := func(expression string) (interface{}, bool) {
		value, ok, err := e.evaluateRowValue(ctx, strings.TrimSpace(expression), values)
		if err != nil {
			if argumentErr == nil {
				argumentErr = err
			}
			return nil, false
		}
		return value, ok
	}
	one := func() (interface{}, bool) {
		value, ok := eval(argument)
		if ok {
			argumentErr = e.checkAPOCCollectionLimit(name, []interface{}{value})
			ok = argumentErr == nil
		}
		return value, ok
	}
	var cachedArgs []interface{}
	var argsEvaluated bool
	args := func() ([]interface{}, bool) {
		if argsEvaluated {
			return cachedArgs, true
		}
		parts := splitTopLevelComma(argument)
		out := make([]interface{}, len(parts))
		for index, part := range parts {
			value, ok := eval(part)
			if !ok {
				return nil, false
			}
			out[index] = value
		}
		if err := e.checkAPOCCollectionLimit(name, out); err != nil {
			argumentErr = err
			return nil, false
		}
		cachedArgs, argsEvaluated = out, true
		return out, true
	}
	if handler, found := pluginFunctionHandler(function); found {
		arguments, ok := args()
		if !ok {
			return nil, true, false, nil
		}
		result, handled, err := callPluginFunction(ctx, function, handler, arguments)
		if err != nil {
			return nil, true, false, err
		}
		if handled {
			return result, true, true, nil
		}
	}
	if isNativeAPOCFunction(function) {
		arguments, ok := args()
		if !ok {
			return nil, true, false, nil
		}
		value, matched, err := e.evaluateNativeAPOCFunction(ctx, function, arguments)
		return value, matched, err == nil, err
	}
	if value, matched, resolved, err := e.evaluateRowTemporalComponent(ctx, name, argument, values); matched {
		return value, true, resolved, err
	}
	switch name {
	case "rand":
		if strings.TrimSpace(argument) != "" {
			return nil, true, false, nil
		}
		return randomCypherFloat(), true, true, nil
	case "randomuuid":
		if strings.TrimSpace(argument) != "" {
			return nil, true, false, nil
		}
		return e.generateUUID(), true, true, nil
	case "toupper", "tolower", "tostring", "tostringornull", "tointeger", "toint", "tointegerornull", "tofloat", "tofloatornull", "toboolean", "tobooleanornull":
		value, _, resolved, err := e.evaluateRowGraphFunction(ctx, function, argument, values)
		return value, true, resolved, err
	case "substring", "left", "right", "replace", "split", "tail":
		value, _, resolved, err := e.evaluateRowGraphFunction(ctx, function, argument, values)
		return value, true, resolved, err
	case "lpad", "rpad":
		arguments, ok := args()
		if !ok {
			return nil, true, false, nil
		}
		value, resolved, err := padFunction(ctx, name, arguments)
		return value, true, resolved, err
	case "format":
		value, _, resolved, err := e.evaluateRowGraphFunction(ctx, function, argument, values)
		return value, true, resolved, err
	case "apoc.create.uuid":
		return e.generateUUID(), true, true, nil
	case "apoc.text.join":
		values, ok := args()
		if !ok {
			return nil, true, false, nil
		}
		if len(values) != 2 {
			return nil, true, false, argumentCountError(name, "2", len(values))
		}
		if values[1] == nil {
			return nil, true, true, nil
		}
		separator, separatorOK := values[1].(string)
		if !separatorOK {
			return nil, true, false, invalidFunctionArgument(name, values[1])
		}
		items, _ := cypherListValue(values[0])
		parts := make([]string, len(items))
		for index, item := range items {
			parts[index] = fmt.Sprint(item)
		}
		return strings.Join(parts, separator), true, true, nil
	case "apoc.coll.flatten":
		values, ok := args()
		if !ok {
			return nil, true, false, nil
		}
		if len(values) == 0 || len(values) > 2 {
			return nil, true, false, argumentCountError(name, "1..2", len(values))
		}
		if len(values) == 2 && values[1] != nil {
			if _, flagOK := values[1].(bool); !flagOK {
				return nil, true, false, invalidFunctionArgument(name, values[1])
			}
		}
		return flattenList(values[0], len(values) == 2 && values[1] == true), true, true, nil
	case "apoc.coll.toset", "apoc.coll.sum", "apoc.coll.avg", "apoc.coll.min", "apoc.coll.max", "apoc.coll.reverse":
		value, ok := one()
		if !ok {
			return nil, true, false, nil
		}
		switch name {
		case "apoc.coll.toset":
			return apocCollToSet(value), true, true, nil
		case "apoc.coll.sum":
			return apocCollSum(value), true, true, nil
		case "apoc.coll.avg":
			return apocCollAvg(value), true, true, nil
		case "apoc.coll.min":
			return apocCollMin(value), true, true, nil
		case "apoc.coll.reverse":
			return apocCollReverse(value), true, true, nil
		default:
			return apocCollMax(value), true, true, nil
		}
	case "apoc.convert.tojson":
		value, ok := one()
		if !ok {
			return nil, true, false, nil
		}
		text, encoded := apocConvertToJSON(value)
		return text, true, encoded, nil
	case "apoc.convert.fromjsonmap", "apoc.convert.fromjsonlist":
		value, ok := one()
		if !ok {
			return nil, true, false, nil
		}
		result, err := apocConvertFromJSON(name == "apoc.convert.fromjsonmap", value)
		return result, true, err == nil, err
	case "apoc.meta.type":
		value, ok := one()
		return apocValueTypeName(value), true, ok, nil
	case "apoc.meta.istype":
		values, ok := args()
		if !ok {
			return nil, true, false, nil
		}
		if len(values) != 2 {
			return nil, true, false, argumentCountError(name, "2", len(values))
		}
		if values[0] == nil || values[1] == nil {
			return nil, true, true, nil
		}
		typeName, typeOK := values[1].(string)
		if !typeOK {
			return nil, true, false, invalidFunctionArgument(name, values[1])
		}
		return strings.EqualFold(apocValueTypeName(values[0]), typeName), true, true, nil
	case "kalman.init", "kalman.adaptive.init":
		var config map[string]interface{}
		if strings.TrimSpace(argument) != "" {
			value, ok := one()
			if !ok {
				return nil, true, false, nil
			}
			config, _ = value.(map[string]interface{})
		}
		if name == "kalman.init" {
			return kalmanInit(config), true, true, nil
		}
		return kalmanAdaptiveInit(config), true, true, nil
	case "kalman.process", "kalman.predict", "kalman.state", "kalman.reset", "kalman.velocity.init", "kalman.velocity.process", "kalman.velocity.predict", "kalman.adaptive.process":
		values, ok := args()
		if !ok {
			return nil, true, false, nil
		}
		return evaluateRowKalman(name, values), true, true, nil
	}
	return nil, false, false, nil
}

// padFunction is lpad(text, length[, padding]) and rpad with their arguments
// worked out. resolved is false for a length or a padding they cannot take.
func padFunction(ctx context.Context, name string, arguments []interface{}) (value interface{}, resolved bool, err error) {
	if len(arguments) < 2 || len(arguments) > 3 {
		return nil, false, argumentCountError(name, "2..3", len(arguments))
	}
	text, textOK := arguments[0].(string)
	if arguments[0] != nil && !textOK {
		return nil, false, typeNameMismatchError("String", cypherTypeName(arguments[0]))
	}
	var length int
	if arguments[1] != nil {
		var lengthOK bool
		length, lengthOK = toInt(arguments[1])
		if !lengthOK {
			return nil, false, typeNameMismatchError("Integer", cypherTypeName(arguments[1]))
		}
		if length < 0 {
			return nil, false, nil
		}
	}
	padding := " "
	if len(arguments) == 3 {
		value, paddingOK := arguments[2].(string)
		if arguments[2] != nil && !paddingOK {
			return nil, false, typeNameMismatchError("String", cypherTypeName(arguments[2]))
		}
		padding = value
		if arguments[2] != nil && padding == "" {
			return nil, false, nil
		}
	}
	if arguments[0] == nil || arguments[1] == nil || (len(arguments) == 3 && arguments[2] == nil) {
		return nil, true, nil
	}
	padded, err := padText(ctx, text, length, padding, name == "lpad")
	return padded, err == nil, err
}

// maxPaddedTextLength is the size of the longest string that Bolt can carry.
const maxPaddedTextLength = math.MaxInt32

// padText is lpad and rpad: value cut or filled with padding to length
// characters. The length is a number of the statement and nothing the size of it
// is there yet, so it is held against the longest text and the memory limits of
// the transaction before any of it is built. The limit holds for each call; like
// every value of an expression, the result counts again once a row keeps it.
func padText(ctx context.Context, value string, length int, padding string, left bool) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	needed := length - utf8.RuneCountInString(value)
	if needed <= 0 {
		return validCharacters(firstCharacters(value, length)), nil
	}
	if length > maxPaddedTextLength {
		return "", localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgumentValue", localization.CypherCorePaddedTextTooLong(length, maxPaddedTextLength))
	}
	value, padding = validCharacters(value), validCharacters(firstCharacters(padding, needed))
	unit := utf8.RuneCountInString(padding)
	units, rest := needed/unit, firstCharacters(padding, needed%unit)
	size := len(value) + units*len(padding) + len(rest)
	memory := memoryScopeFromContext(ctx)
	mark := memory.mark()
	defer memory.releaseSince(mark)
	if err := memory.grow(stringHeaderBytes + int64(size)); err != nil {
		return "", err
	}
	var text strings.Builder
	text.Grow(size)
	if !left {
		text.WriteString(value)
	}
	const blockBytes = 32 << 10
	blockUnits := max(1, min(units, blockBytes/len(padding)))
	block := strings.Repeat(padding, blockUnits) // one unit is the padding itself
	for ; units > 0; units -= blockUnits {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		text.WriteString(block[:min(units, blockUnits)*len(padding)])
	}
	text.WriteString(rest)
	if left {
		text.WriteString(value)
	}
	return text.String(), nil
}

// validCharacters is text with U+FFFD for each byte that is no character.
func validCharacters(text string) string {
	if utf8.ValidString(text) {
		return text
	}
	return string([]rune(text))
}

// firstCharacters is the first count characters of text, or all of it.
func firstCharacters(text string, count int) string {
	for position := range text {
		if count == 0 {
			return text[:position]
		}
		count--
	}
	return text
}

func (e *StorageExecutor) evaluateRowTemporalComponent(ctx context.Context, name, argument string, values map[string]interface{}) (interface{}, bool, bool, error) {
	if name == "timestamp" {
		if strings.TrimSpace(argument) != "" {
			return nil, true, false, argumentCountError("timestamp", "0", len(splitTopLevelComma(argument)))
		}
		return time.Now().UnixMilli(), true, true, nil
	}
	if name == "localtime" || name == "localdatetime" || name == "datetime" || name == "date" || name == "time" || name == "duration" || strings.HasSuffix(name, ".truncate") {
		return nil, false, false, nil // constructors are handled by evaluateTemporalConstructor
	}
	dot := strings.IndexByte(name, '.')
	if dot < 0 {
		return nil, false, false, nil
	}
	kind, component := name[:dot], name[dot+1:]
	if kind != "date" && kind != "datetime" {
		return nil, false, false, nil
	}
	value, ok, err := e.evaluateRowValue(ctx, strings.TrimSpace(argument), values)
	if err != nil {
		return nil, true, false, err
	}
	if !ok {
		return nil, true, false, nil
	}
	result, known := temporalComponent(component, value)
	return result, known, known, nil
}

// temporalComponent is the date.<component> / datetime.<component> accessor
// both evaluators read (#1105): the component of a temporal value or a
// temporal string, null for a value that isn't one, and known false for a
// component that isn't an accessor.
func temporalComponent(component string, value interface{}) (interface{}, bool) {
	if !isTemporalComponent(component) {
		return nil, false
	}
	temporal, valid := rowTemporalTime(value)
	if !valid {
		return nil, true
	}
	switch component {
	case "year":
		return int64(temporal.Year()), true
	case "month":
		return int64(temporal.Month()), true
	case "day":
		return int64(temporal.Day()), true
	case "hour":
		return int64(temporal.Hour()), true
	case "minute":
		return int64(temporal.Minute()), true
	case "second":
		return int64(temporal.Second()), true
	case "week":
		_, week := temporal.ISOWeek()
		return int64(week), true
	case "quarter":
		return int64((int(temporal.Month())-1)/3 + 1), true
	case "dayofweek":
		day := int64(temporal.Weekday())
		if day == 0 {
			day = 7
		}
		return day, true
	case "dayofyear", "ordinalday":
		return int64(temporal.YearDay()), true
	}
	year, _ := temporal.ISOWeek() // weekyear
	return int64(year), true
}

// isTemporalComponent reports whether component is one of the accessors
// date.<component> and datetime.<component> name.
func isTemporalComponent(component string) bool {
	switch component {
	case "year", "month", "day", "hour", "minute", "second", "week", "quarter", "dayofweek", "dayofyear", "ordinalday", "weekyear":
		return true
	}
	return false
}

func rowTemporalTime(value interface{}) (time.Time, bool) {
	switch typed := value.(type) {
	case time.Time:
		return typed, true
	case CypherDate:
		return typed.Time, true
	case CypherDateTime:
		return typed.Time, true
	case CypherLocalDateTime:
		return typed.Time, true
	case CypherTime:
		return typed.Time, true
	case CypherLocalTime:
		return typed.Time, true
	case string:
		if parsed := parseDateTime(typed); !parsed.IsZero() {
			return parsed, true
		}
		// parseDateTime's failure is the zero time, which is also the valid
		// instant 0001-01-01T00:00:00Z: read that text itself.
		for _, layout := range [...]string{"2006-01-02", time.RFC3339Nano} {
			if parsed, err := time.Parse(layout, strings.TrimSpace(typed)); err == nil {
				return parsed, true
			}
		}
		return time.Time{}, false
	default:
		return time.Time{}, false
	}
}

func evaluateRowKalman(name string, values []interface{}) interface{} {
	switch name {
	case "kalman.process":
		if len(values) < 2 {
			return nil
		}
		measurement, _ := toFloat64(values[0])
		state, _ := values[1].(string)
		target := 0.0
		if len(values) > 2 {
			target, _ = toFloat64(values[2])
		}
		return kalmanProcess(measurement, state, target)
	case "kalman.predict":
		if len(values) != 2 {
			return nil
		}
		state, _ := values[0].(string)
		steps, _ := toInt(values[1])
		return kalmanPredict(state, steps)
	case "kalman.state":
		if len(values) != 1 {
			return nil
		}
		state, _ := values[0].(string)
		return kalmanStateValue(state)
	case "kalman.reset":
		if len(values) != 1 {
			return nil
		}
		state, _ := values[0].(string)
		return kalmanReset(state)
	case "kalman.velocity.init":
		if len(values) < 2 {
			return kalmanVelocityInit(0, 0, false)
		}
		pos, _ := toFloat64(values[0])
		vel, _ := toFloat64(values[1])
		return kalmanVelocityInit(pos, vel, true)
	case "kalman.velocity.process":
		if len(values) != 2 {
			return nil
		}
		measurement, _ := toFloat64(values[0])
		state, _ := values[1].(string)
		return kalmanVelocityProcess(measurement, state)
	case "kalman.velocity.predict":
		if len(values) != 2 {
			return nil
		}
		state, _ := values[0].(string)
		steps, _ := toInt(values[1])
		return kalmanVelocityPredict(state, steps)
	case "kalman.adaptive.process":
		if len(values) != 2 {
			return nil
		}
		measurement, _ := toFloat64(values[0])
		state, _ := values[1].(string)
		return kalmanAdaptiveProcess(measurement, state)
	}
	return nil
}
