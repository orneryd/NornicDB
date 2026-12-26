package convert

import "testing"

// AppendPythonFloatText is Python's float repr at the plain/exponent
// boundaries, where Java's text (FormatFloat) differs. The texts are what
// python -c "print(repr(1e-4))" and so on print.
func TestAppendPythonFloatText(t *testing.T) {
	for value, want := range map[float64]string{
		1e-4: "0.0001", 9.999e-5: "9.999e-05", 1e16: "1e+16", 9999999999999998: "9999999999999998.0",
		123456.789: "123456.789", 1e100: "1e+100", -2.5e-10: "-2.5e-10", 0.3: "0.3", 1e21: "1e+21",
		float64(1 << 53): "9007199254740992.0", 1.5: "1.5", 1e7: "10000000.0", 5e-324: "5e-324",
	} {
		if got := string(AppendPythonFloatText([]byte("="), value)); got != "="+want {
			t.Errorf("%v: got %s, want =%s", value, got, want)
		}
	}
}
