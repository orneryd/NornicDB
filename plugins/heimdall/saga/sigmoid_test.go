package saga

import (
	"math"
	"testing"
)

func TestSigmoidExponentRounding(t *testing.T) {
	check := func(x float32) {
		t.Helper()
		arg := -float64(x)
		got, want := sigmoidExponent(arg), float32(math.Exp(arg))
		if math.IsNaN(float64(want)) && math.IsNaN(float64(got)) {
			return
		}
		if math.Float32bits(got) != math.Float32bits(want) {
			t.Fatalf("exp(%g): got %08x, want %08x", arg, math.Float32bits(got), math.Float32bits(want))
		}
	}
	for _, x := range []float32{0, float32(math.Copysign(0, -1)), math.SmallestNonzeroFloat32,
		-104, 104, -math.MaxFloat32, math.MaxFloat32,
		float32(math.NaN()), float32(math.Inf(-1)), float32(math.Inf(1))} {
		check(x)
	}
	for i := -sigmoidRange * sigmoidSteps; i <= sigmoidRange*sigmoidSteps; i++ {
		x := float32(i) / sigmoidSteps
		check(x)
		check(math.Nextafter32(x, float32(math.Inf(-1))))
		check(math.Nextafter32(x, float32(math.Inf(1))))
		for j := 1; j < 64; j++ {
			check(x + float32(j)/(64*sigmoidSteps))
		}
	}
	// Directly probe the fallback interval on both sides of midpoints.
	for i := 1; i < 0x00800000; i += 127 {
		a := math.Float32frombits(0x3f800000 + uint32(i))
		b := math.Nextafter32(a, 2)
		x := float32(-math.Log((float64(a) + float64(b)) / 2))
		check(x)
		check(math.Nextafter32(x, -1))
		check(math.Nextafter32(x, 0))
	}
}
