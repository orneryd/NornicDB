package cypher

import (
	"math"
	"strconv"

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
