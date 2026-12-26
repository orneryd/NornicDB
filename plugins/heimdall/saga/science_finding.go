//go:build scifact

package saga

// ScienceFinding ranks only the three texts already admitted by the host.
// Scores compare sentences within a request and are not truth probabilities.
type ScienceFinding [32]float64

func findingFeatures(q string, body []string) []ScienceGate {
	rows := gateFeatures(q, body)
	for i, s := range body {
		f, _ := scopeFeatures(q, s)
		copy(rows[i][16:], f[:16])
	}
	return rows
}

func (w ScienceFinding) selectRow(rows []ScienceGate) int {
	best := 0
	for i := 1; i < len(rows); i++ {
		var delta float64
		for j, a := range w {
			delta += a * (rows[i][j] - rows[best][j])
		}
		if delta > 0 {
			best = i
		}
	}
	return best
}

type FindingTrace struct {
	Index int
	First string
}
