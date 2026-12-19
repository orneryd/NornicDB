package registry

// Author: Codex NOR-184 lane. Argument policy data for the sole callable invoker.

import (
	"context"
	"reflect"

	apoccypher "github.com/orneryd/nornicdb/apoc/cypher"
	apocexport "github.com/orneryd/nornicdb/apoc/export"
	apocimport "github.com/orneryd/nornicdb/apoc/import"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

// CheckedTextFunction marks a registered text operation whose checked result
// is admitted by the closed root APOC argument policy. The named signature
// avoids also admitting unrelated string/error handlers such as XML functions.
// Invocation and error transport still belong to Callable.
// For example, register a decoder as CheckedTextFunction(decodeText).
type CheckedTextFunction func(string) (string, error)

// CheckedTextSplitFunction marks a registered regular-expression split whose
// checked result is admitted by the closed root APOC argument policy.
type CheckedTextSplitFunction func(string, string) ([]string, error)

// CheckedTextReplaceFunction marks a registered regular-expression replace
// whose checked result is admitted by the closed root APOC argument policy.
type CheckedTextReplaceFunction func(string, string, string) (string, error)

// ArgumentPolicy preserves a consumer's accepted arguments without exposing a
// second invoker. All policies bind into Callable.InvokeValues.
type ArgumentPolicy uint8

const (
	GoArguments ArgumentPolicy = iota
	APOCArguments
	CypherArguments
)

type argumentBinding uint8

const (
	declaredArgument argumentBinding = iota
	numericArgument
	textNumericArgument
	numericListArgument
	textNumericListArgument
	listArgument
	stringListArgument
	stringArgument
)

// These are signature metadata, never invocable functions. Root APOC's
// supported surface stays closed; Cypher preserves its text-to-number rules.
var apocArgumentPlans = map[reflect.Type][]argumentBinding{
	reflect.TypeOf(CheckedTextFunction(nil)):                                                    {stringArgument},
	reflect.TypeOf(CheckedTextSplitFunction(nil)):                                               {stringArgument, stringArgument},
	reflect.TypeOf(CheckedTextReplaceFunction(nil)):                                             {stringArgument, stringArgument, stringArgument},
	reflect.TypeOf((func(interface{}) (interface{}, error))(nil)):                               {declaredArgument},
	reflect.TypeOf((func([]*apocexport.Node, []*apocexport.Relationship) (string, error))(nil)): {declaredArgument, declaredArgument},
	reflect.TypeOf((func([]interface{}) float64)(nil)):                                          {listArgument},
	reflect.TypeOf((func([]interface{}) interface{})(nil)):                                      {listArgument},
	reflect.TypeOf((func([]interface{}, interface{}) bool)(nil)):                                {listArgument, declaredArgument},
	reflect.TypeOf((func([]string, string) string)(nil)):                                        {stringListArgument, stringArgument},
	reflect.TypeOf((func(string, string) []string)(nil)):                                        {stringArgument, stringArgument},
	reflect.TypeOf((func(string) string)(nil)):                                                  {stringArgument},
	reflect.TypeOf((func(string, string) int)(nil)):                                             {stringArgument, stringArgument},
	reflect.TypeOf((func(string, string) float64)(nil)):                                         {stringArgument, stringArgument},
	reflect.TypeOf((func(float64) float64)(nil)):                                                {numericArgument},
	reflect.TypeOf((func([]float64) []float64)(nil)):                                            {numericListArgument},
	reflect.TypeOf((func([]float64, []float64) float64)(nil)):                                   {numericListArgument, numericListArgument},
	reflect.TypeOf((func(int64, int64) (int64, error))(nil)):                                    {declaredArgument, declaredArgument},
	// The whole-graph export file family (apoc.export.{json,csv,cypher,graphml}
	// {All,Data} and apoc.export.toFile) declares exactly one shape per writer:
	// the caller's context first, then the graph the caller already holds plus
	// the destination path for it. Every argument arrives bound to its declared
	// Go type, and pkg/apocio -- the one owner of export admission and writing --
	// reports a missing capability, a denied export or a write failure as the
	// call's error. A context-free declaration of these shapes is not listed:
	// its only remaining match would be an unrelated two-string signature such
	// as apoc.log.toFile, which is not an export surface.
	reflect.TypeOf((func(context.Context, []*apocexport.Node, []*apocexport.Relationship, string) error)(nil)): {declaredArgument, declaredArgument, declaredArgument, declaredArgument},
	reflect.TypeOf((func(context.Context, []*apocexport.Node, string) error)(nil)):                             {declaredArgument, declaredArgument, declaredArgument},
	reflect.TypeOf((func(context.Context, string, string) error)(nil)):                                         {declaredArgument, declaredArgument, declaredArgument},
	// The import readers and the dynamic-Cypher runners registered by apoc/apoc.go
	// declare one shape per family: the source text or path first, then the
	// caller's parameter map. Both arguments arrive bound to their declared Go
	// types -- the source stays text, so root APOC keeps the strict text rule the
	// other string declarations use, and the parameters stay a string-keyed map,
	// so no positional value can stand in for it. Each handler owns its own
	// result: the import readers report an import summary and the Cypher runners
	// a result per statement, and their errors reach the caller unchanged.
	reflect.TypeOf((func(string, map[string]interface{}) (*apocimport.ImportResult, error))(nil)): {stringArgument, declaredArgument},
	reflect.TypeOf((func(string, map[string]interface{}) ([]*apoccypher.Result, error))(nil)):     {stringArgument, declaredArgument},
}

var cypherArgumentPlans = map[reflect.Type][]argumentBinding{
	reflect.TypeOf((func(float64) float64)(nil)):              {textNumericArgument},
	reflect.TypeOf((func([]float64) []float64)(nil)):          {textNumericListArgument},
	reflect.TypeOf((func([]float64, []float64) float64)(nil)): {textNumericListArgument, textNumericListArgument},
}

func (h *Callable) argumentPlan(policy ArgumentPolicy) ([]argumentBinding, bool) {
	switch policy {
	case GoArguments:
		return nil, true
	case APOCArguments:
		plan, ok := apocArgumentPlans[h.signature]
		return plan, ok
	case CypherArguments:
		return cypherArgumentPlans[h.signature], true
	default:
		return nil, false
	}
}

func bindPolicyArgument(value interface{}, target reflect.Type, binding argumentBinding) (reflect.Value, bool) {
	switch binding {
	case numericArgument, textNumericArgument:
		var number float64
		var ok bool
		if binding == numericArgument {
			number, ok = valueconvert.NumericFloat64(value)
		} else {
			number, ok = valueconvert.ToFloat64(value)
		}
		return reflect.ValueOf(number), ok
	case numericListArgument, textNumericListArgument:
		if value == nil && binding == textNumericListArgument {
			return reflect.Zero(target), true
		}
		var numbers []float64
		var ok bool
		if binding == numericListArgument {
			numbers, ok = valueconvert.NumericFloat64Slice(value)
		} else {
			numbers, ok = valueconvert.ToFloat64Slice(value)
		}
		return reflect.ValueOf(numbers), ok
	case listArgument:
		list, ok := valueconvert.ListValue(value)
		return reflect.ValueOf(list), ok
	case stringListArgument:
		view, ok := valueconvert.ReadList(value)
		list := valueconvert.ToStringSlice(value)
		return reflect.ValueOf(list), ok && (list != nil || view.Len() == 0)
	case stringArgument:
		text, ok := value.(string)
		return reflect.ValueOf(text), ok
	default:
		return BindArgument(reflect.ValueOf(value), target)
	}
}
