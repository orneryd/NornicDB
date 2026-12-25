package cypher

import (
	"context"
	"fmt"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"sort"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
)

func (e *StorageExecutor) evaluatePipelinePercentile(ctx context.Context, rows []pipelineRow, name, expression string, distinct bool) (interface{}, bool) {
	arguments := e.splitFunctionArgs(expression)
	if len(arguments) != 2 {
		return nil, false
	}

	type percentileValue struct {
		numeric  float64
		original interface{}
	}
	var values []percentileValue
	var percentile float64
	var seen cypherValueIndex
	for _, row := range rows {
		value, resolved := e.evaluateRowExpressionWithContext(ctx, strings.TrimSpace(arguments[0]), row)
		if !resolved {
			return nil, false
		}
		if value == nil {
			continue
		}
		numeric, _, _, valid := pipelineAggregateNumber(value)
		if !valid {
			// Neo4j's percentiles take numbers only: any other value is a
			// TypeError.
			recordExpressionFailure(ctx, aggregateValueError(name, value))
			return nil, false
		}
		if len(values) == 0 {
			// The percentile belongs to the first contributing row of
			// this group, which need not be the first input row.
			p, ok := e.evaluateRowExpressionWithContext(ctx, strings.TrimSpace(arguments[1]), row)
			if !ok {
				return nil, false
			}
			var err error
			percentile, err = percentileArgumentNumber(name, p)
			if err != nil {
				recordExpressionFailure(ctx, err)
				return nil, false
			}
			values = make([]percentileValue, 0, len(rows))
		}
		if distinct {
			if _, exists := seen.addByContract(value, cypherEquivalenceContract); exists {
				continue
			}
		}
		values = append(values, percentileValue{numeric: numeric, original: value})
	}
	if len(values) == 0 {
		// No value to aggregate: Neo4j never reads the percentile for a null
		// value, so the result is null whatever the percentile is (N152-310).
		return nil, true
	}
	// Ordered as ORDER BY orders numbers (compareValuesForSort): NaN after
	// every number, -0.0 before 0.0, integers and floats exactly (#907).
	sort.SliceStable(values, func(left, right int) bool {
		return compareValuesForSort(values[left].original, values[right].original) < 0
	})

	if name == "percentiledisc" {
		index := int(math.Ceil(percentile*float64(len(values)))) - 1
		if index < 0 {
			index = 0
		}
		return values[index].original, true
	}
	position := percentile * float64(len(values)-1)
	lower := int(math.Floor(position))
	upper := int(math.Ceil(position))
	if lower == upper {
		return values[lower].original, true
	}
	fraction := position - float64(lower)
	return values[lower].numeric + (values[upper].numeric-values[lower].numeric)*fraction, true
}

// percentileArgumentNumber checks a percentile call's percentile argument
// when there is a non-null value to aggregate. A null is Neo4j's TypeError
// (it can't be read as the percentile number); a non-number, NaN or a value
// outside 0.0..1.0 is the range check's ArgumentError (#907). A null value
// has no percentile read at all, so its caller skips this check (N152-310).
func percentileArgumentNumber(function string, value interface{}) (float64, error) {
	if value == nil {
		return 0, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
			localization.CypherCorePercentileNotNumber("NO_VALUE"))
	}
	percentile, _, _, numeric := pipelineAggregateNumber(value)
	if !numeric || math.IsNaN(percentile) || percentile < 0 || percentile > 1 {
		return 0, newSemanticError(
			"Neo.ClientError.Statement.ArgumentError",
			"NumberOutOfRange",
			fmt.Sprintf("%s() percentile must be between 0.0 and 1.0", function),
		)
	}
	return percentile, nil
}
