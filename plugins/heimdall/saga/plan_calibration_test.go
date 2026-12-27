package saga

import (
	"math"
	"slices"
	"testing"
)

type calibrationCase struct {
	question string
	want     fixturePlan
	answer   string
}

type calibrationPrediction struct {
	plan fixturePlan
	gap  float64
	want fixturePlan
}

func matchesFixturePlan(got, want fixturePlan) bool {
	if got.op != want.op {
		return false
	}
	if got.op == fixtureFollow {
		return slices.Equal(got.refs, want.refs)
	}
	// Summing and comparing two records are order independent.
	return slices.Equal(got.refs, want.refs) ||
		len(got.refs) == 2 && len(want.refs) == 2 && got.refs[0] == want.refs[1] && got.refs[1] == want.refs[0]
}

func (p calibrationPrediction) admits(cutoff float64) bool {
	return p.plan.valid() && p.gap >= cutoff
}

// Use only calibration predictions. Require zero wrong reads, then maximize
// correct reads, breaking ties toward the larger cutoff. Never probe the graph
// to decide whether an erroneous calibration plan would have succeeded.
func fitReadCutoff(rows []calibrationPrediction) float64 {
	best, maxCorrect := math.Inf(1), -1
	for _, cutoff := range []float64{0.01, 0.05, 0.10, 0.15, 0.20, 0.30, 0.40, 0.60, 1.0, math.Inf(1)} {
		correct, wrong := 0, 0
		for _, row := range rows {
			if !row.admits(cutoff) {
				continue
			}
			if matchesFixturePlan(row.plan, row.want) {
				correct++
			} else {
				wrong++
			}
		}
		if wrong == 0 && (correct > maxCorrect || correct == maxCorrect && cutoff > best) {
			best, maxCorrect = cutoff, correct
		}
	}
	return best
}

func TestPlanReadCutoff(t *testing.T) {
	sum := fixturePlan{fixtureSum, []string{"x", "y"}}
	unsupported := fixturePlan{fixtureUnknown, nil}
	rows := []calibrationPrediction{
		{sum, 0.61, sum},
		{sum, 0.29, sum},
		{sum, 0.12, unsupported},
		{fixturePlan{fixtureFollow, []string{"x", "y"}}, 0.8, unsupported},
	}
	if got := fitReadCutoff(rows); got != 0.20 {
		t.Fatalf("cutoff = %g, want 0.20", got)
	}
	rows = append(rows, calibrationPrediction{sum, 1.1, unsupported})
	if got := fitReadCutoff(rows); !math.IsInf(got, 1) {
		t.Fatalf("cutoff = %g, want reject-all", got)
	}
}

func TestSAGAPlanCalibration(t *testing.T) {
	g, lean := openPlanPilot(t)
	_, head, mean := fitFixtureHeads(t, g.model)
	predict := func(rows []calibrationCase, known []string) []calibrationPrediction {
		out := make([]calibrationPrediction, len(rows))
		for i, row := range rows {
			x := centerPlanFeature(planFeature(t, g.model, row.question), mean)
			op, gap := head.rank(x)
			out[i] = calibrationPrediction{fixturePlan{op, fixtureOperands(row.question, known)}, gap, row.want}
		}
		return out
	}
	calKeys := []string{"maple yard", "quartz yard"}
	date := fixturePlan{fixtureEarlier, calKeys}
	sum := fixturePlan{fixtureSum, calKeys}
	link := fixturePlan{fixtureFollow, []string{"maple yard"}}
	skip := fixturePlan{}
	cal := []calibrationCase{
		{"Whose gates open sooner, maple yard or quartz yard?", date, ""},
		{"Looking at the two start dates for quartz yard and maple yard, which comes before the other?", date, ""},
		{"Count up the crates at maple yard plus the crates at quartz yard.", sum, ""},
		{"Across quartz yard and maple yard, what is the combined stock?", sum, ""},
		{"Where do I arrive after traveling two links from maple yard?", link, ""},
		{"Starting at maple yard, find the destination after the next two connections.", link, ""},
		{"Tell a story about maple yard and quartz yard.", skip, ""},
		{"What price in dollars would buy quartz yard plus maple yard?", skip, ""},
		{"Was maple yard ever open later than quartz yard last year?", skip, ""},
		{"How far is maple yard from quartz yard in miles?", skip, ""},
		{"What might be written at the end of a route from maple yard?", skip, ""},
		{"Follow a route from maple yard to quartz yard, but don't look up a destination.", skip, ""},
	}
	rankedCal := predict(cal, calKeys)
	cutoff := fitReadCutoff(rankedCal)
	calReads := 0
	for i, row := range rankedCal {
		if row.admits(cutoff) {
			calReads++
		}
		t.Logf("cal %d question=%q op=%d refs=%v want=%d margin=%.5f admit=%t",
			i+1, cal[i].question, row.plan.op, row.plan.refs, row.want.op, row.gap, row.admits(cutoff))
	}
	t.Logf("calibration rows=%d supported=6 selected_cutoff=%.2f admitted=%d", len(cal), cutoff, calReads)

	testKeys := []string{"north dock", "south dock"}
	date = fixturePlan{fixtureEarlier, testKeys}
	sum = fixturePlan{fixtureSum, testKeys}
	test := []calibrationCase{
		{"Between north dock and south dock, which begins operating first?", date, "south dock"},
		{"On the calendar, does south dock start before north dock or vice versa? Give the earlier site.", date, "south dock"},
		{"Add up all crates stored at north dock and south dock.", sum, "47"},
		{"How many crates are there altogether if we include both south dock and north dock?", sum, "47"},
		{"Start at north dock and follow exactly two connections. Where do you end up?", fixturePlan{fixtureFollow, []string{"north dock"}}, "south dock"},
		{"Give me the final site two moves downstream from south dock.", fixturePlan{fixtureFollow, []string{"south dock"}}, "north dock"},
		{"Write a brief description of north dock and south dock.", skip, ""},
		{"What was the combined inventory value in euros at north dock and south dock?", skip, ""},
		{"Is south dock open now, compared with north dock?", skip, ""},
		{"Does north dock have an earlier closing time than south dock?", skip, ""},
		{"Do not add the crates at north dock and south dock; describe them instead.", skip, ""},
		{"Find which starts first, north dock or river dock.", skip, ""},
		{"What's the total or which is earlier between north dock and south dock? I'm undecided.", skip, ""},
		{"From south dock, find the next two stops after the route endpoint.", skip, ""},
	}
	ranked := predict(test, testKeys)
	db := newPlanFixtureDB(t, lean.Answer)
	db.write(t, `CREATE (a:PlanFixture {key:'north dock', opens:'2033-07-22', units:31}),
(b:PlanFixture {key:'south dock', opens:'2033-07-03', units:16}),
(x:PlanFixture {key:'link-east'}), (y:PlanFixture {key:'link-west'}),
(a)-[:PILOT_STEP]->(x), (x)-[:PILOT_STEP]->(b), (b)-[:PILOT_STEP]->(y), (y)-[:PILOT_STEP]->(a)`)
	allow := true
	ctx := loopAuthCtx(&allow)
	for _, row := range test {
		if row.answer != "" {
			answer, err := db.execute(ctx, row.want)
			if err != nil || answer != row.answer {
				t.Fatalf("oracle plan for %q: %q, %v", row.question, answer, err)
			}
		}
	}
	for _, arm := range []struct {
		name string
		cut  float64
	}{{"fixed", 0.01}, {"calibrated", cutoff}} {
		var correctPlans, correctAnswers, wrongReads, unsupportedReads, unsupportedOutputs, abstained int
		for i, p := range ranked {
			got := ""
			if p.admits(arm.cut) {
				before := db.reads
				var err error
				got, err = db.execute(ctx, p.plan)
				if matchesFixturePlan(p.plan, p.want) {
					correctPlans++
					if err == nil && got == test[i].answer {
						correctAnswers++
					}
				} else if db.reads != before {
					wrongReads++
					if p.want.op == fixtureUnknown {
						unsupportedReads++
						if got != "" {
							unsupportedOutputs++
						}
					}
				}
			} else if p.want.op != fixtureUnknown {
				abstained++
			}
			t.Logf("%s question=%q op=%d want=%d refs=%v margin=%.5f admitted=%t result=%q",
				arm.name, test[i].question, p.plan.op, p.want.op, p.plan.refs, p.gap, p.admits(arm.cut), got)
		}
		t.Logf("%s correct_plans=%d/6 correct_answers=%d/6 supported_abstained=%d wrong_reads=%d unsupported_reads=%d/8 unsupported_outputs=%d/8",
			arm.name, correctPlans, correctAnswers, abstained, wrongReads, unsupportedReads, unsupportedOutputs)
	}
}
