//go:build scifact

package saga

import (
	"bufio"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
)

type roleExample struct {
	f      []uint16
	result bool
}

func roleData(t *testing.T, path string) []roleExample {
	t.Helper()
	file, e := os.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	sc := bufio.NewScanner(file)
	var rows []roleExample
	for sc.Scan() {
		label, text, ok := strings.Cut(sc.Text(), "\t")
		if !ok {
			t.Fatal("invalid row")
		}
		switch label {
		case "BACKGROUND", "METHODS", "OBJECTIVE", "RESULTS", "CONCLUSIONS":
		default:
			t.Fatal(label)
		}
		rows = append(rows, roleExample{roleFeatures(text), label == "RESULTS" || label == "CONCLUSIONS"})
	}
	if sc.Err() != nil || len(rows) == 0 {
		t.Fatal("invalid data", sc.Err())
	}
	return rows
}

func roleEval(w *ScienceRoles, rows []roleExample) ([4]int, float64) {
	var c [4]int
	for _, r := range rows {
		j := 0
		if r.result {
			j += 2
		}
		if w.margin(r.f) >= 0 {
			j++
		}
		c[j]++
	}
	return c, .5 * (float64(c[0])/float64(c[0]+c[1]) + float64(c[3])/float64(c[2]+c[3]))
}
func TestFitRoles(t *testing.T) {
	dir := os.Getenv("SCI_ROLE_FIT")
	if dir == "" {
		t.Skip()
	}
	train := roleData(t, dir+"/train.tsv")
	dev := roleData(t, dir+"/dev.tsv")
	rng := rand.New(rand.NewPCG(20261225, 20))
	var w, g2 [roleBins]float64
	var bias float64
	for epoch := 0; epoch < 4; epoch++ {
		rng.Shuffle(len(train), func(i, j int) { train[i], train[j] = train[j], train[i] })
		for _, row := range train {
			z := bias
			for _, j := range row.f {
				z += w[j]
			}
			d := -1 / (1 + math.Exp(-z))
			if row.result {
				d++
			}
			bias += .015 * d
			for _, j := range row.f {
				g2[j] += d * d
				w[j] += .12 * d / math.Sqrt(1+g2[j])
			}
		}
	}
	var best ScienceRoles
	bestScore := 0.
	var cutoff float64
	for _, cut := range []float64{.04, .08, .12, .16, .20, .25, .30, .4} {
		var model ScienceRoles
		for j, v := range w {
			var c byte
			if v >= cut {
				c = 1
			} else if v <= -cut {
				c = 2
			}
			model.codes[j/4] |= c << (2 * (j % 4))
		}
		for b := -10; b <= 10; b++ {
			model.threshold = int32(b)
			_, score := roleEval(&model, dev)
			if score > bestScore {
				bestScore, best, cutoff = score, model, cut
			}
		}
	}
	b := make([]byte, 8)
	copy(b, "RCT1")
	binary.LittleEndian.PutUint32(b[4:], uint32(best.threshold))
	b = append(b, best.codes[:]...)
	loaded, e := LoadScienceRoles(b)
	if e != nil || *loaded != best {
		t.Fatal("pack mismatch")
	}
	if e = os.WriteFile(dir+"/roles.bin", b, 0600); e != nil {
		t.Fatal(e)
	}
	t.Log("train", len(train), "dev", len(dev), "cut", cutoff, "threshold", best.threshold, "dev balanced", bestScore)
	test := roleData(t, dir+"/test.tsv")
	c, score := roleEval(loaded, test)
	t.Log("test", len(test), "TN FP FN TP", c, "balanced", score)
}

func TestRolesVeto(t *testing.T) {
	if _, e := LoadScienceRoles([]byte("RCT1")); e == nil {
		t.Fatal("truncated")
	}
	data := make([]byte, 8+roleBins/4)
	copy(data, "RCT1")
	data[8] = 3
	if _, e := LoadScienceRoles(data); e == nil {
		t.Fatal("reserved code")
	}
	q := "Treatment reduced mortality."
	body := []string{"Treatment reduced mortality.", "A clinical trial.", "Results."}
	trace := &DirectionTrace{Confident: true, Sign: -1, Combined: -.8}
	w := ScienceRoles{threshold: 1}
	r := w.CheckRoles(q, body, trace, "UNKNOWN")
	if r.CueOnly != "SUPPORT" || r.WithRole != "UNKNOWN" {
		t.Fatal(r)
	}
	w.threshold = 0
	if w.CheckRoles(q, body, trace, "UNKNOWN").WithRole != "SUPPORT" {
		t.Fatal("missed result")
	}
	if w.CheckRoles(q, body[:1], trace, "UNKNOWN").WithRole != "UNKNOWN" {
		t.Fatal("partial")
	}
	trace.Confident = false
	if w.CheckRoles(q, body, trace, "UNKNOWN").WithRole != "UNKNOWN" {
		t.Fatal("low margin")
	}
}

func TestFindingBundle(t *testing.T) {
	w := ScienceRoles{threshold: 1}
	j := roleHash("observed")
	w.codes[j/4] = 1 << (2 * (j % 4))
	q := "Heart treatment"
	packet := []string{"Heart treatment", "Heart", "Treatment", "Observed"}
	keys := []string{"1:0", "1:1", "1:2", "10:3"}
	old := ScienceBundle(q, packet)
	if len(old) != 3 || slices.Contains(old, 3) {
		t.Fatal(old)
	}
	if got := w.FindingBundle(q, packet, keys); !slices.Equal(got, old) {
		t.Fatal("cross-paper substitution", got)
	}
	keys[3] = "1:3"
	got := w.FindingBundle(q, packet, keys)
	if !slices.Equal(got[:2], old[:2]) || got[2] != 3 {
		t.Fatal(got)
	}
	packet[0] += " observed"
	if got := w.FindingBundle(q, packet, keys); !slices.Equal(got, ScienceBundle(q, packet)) {
		t.Fatal("replaced despite existing finding", got)
	}
}
