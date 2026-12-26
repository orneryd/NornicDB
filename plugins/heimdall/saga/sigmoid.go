package saga

import "math"

const (
	sigmoidRange = 16
	sigmoidSteps = 32
)

var sigmoidExp = func() [2 * sigmoidRange * sigmoidSteps]float64 {
	var table [2 * sigmoidRange * sigmoidSteps]float64
	for i := range table {
		table[i] = math.Exp(float64(i)/sigmoidSteps - sigmoidRange)
	}
	return table
}()

func sigmoid(x float32) float32 {
	return 1 / (1 + sigmoidExponent(-float64(x)))
}

// Keep the reference float32 rounding before the addition and division.
// The table reduces the argument to [0, 1/32]. The degree-five Taylor
// remainder is below 1.4e-12 there; the wider relative interval also
// covers double rounding error in evaluating the polynomial and table.
func sigmoidExponent(x float64) float32 {
	if x >= -sigmoidRange && x < sigmoidRange {
		pos := (x + sigmoidRange) * sigmoidSteps
		i := int(pos)
		if i < len(sigmoidExp) {
			r := (pos - float64(i)) / sigmoidSteps
			result := sigmoidExp[i] * (1 + r*(1+r*(1.0/2+r*(1.0/6+r*(1.0/24+r/120)))))
			const errorBound = 0x1p-37
			lo := float32(result * (1 - errorBound))
			hi := float32(result * (1 + errorBound))
			if lo == hi {
				return lo
			}
		}
	}
	return float32(math.Exp(x))
}
