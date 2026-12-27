package saga

import (
	"slices"
	"testing"
)

type contrastPair struct {
	supported, unsupported string
	refs                   []string
	op                     fixtureOp
	answer                 string
}

// The pilot receives an explicit list of intended operand names. Resolve
// all of them against the available keys, leaving missing or duplicate
// references as an invalid plan instead of silently dropping them.
func resolvePilotRefs(refs, known []string) ([]string, bool) {
	if len(refs) == 0 {
		return nil, false
	}
	resolved := make([]string, 0, len(refs))
	for _, ref := range refs {
		key := glossaryKey(ref)
		if key == "" || !slices.Contains(known, key) || slices.Contains(resolved, key) {
			return nil, false
		}
		resolved = append(resolved, key)
	}
	return resolved, true
}

func TestPilotOperandResolution(t *testing.T) {
	known := []string{"north dock", "south dock"}
	if refs, ok := resolvePilotRefs([]string{"North Dock", "south dock"}, known); !ok || !slices.Equal(refs, known) {
		t.Fatal("failed to resolve valid explicit operands", refs)
	}
	for _, refs := range [][]string{nil, {"north dock", "river dock"}, {"north dock", "NORTH DOCK"}, {"!"}} {
		if resolved, ok := resolvePilotRefs(refs, known); ok || resolved != nil {
			t.Fatal("invalid reference list produced a partial binding", refs, resolved)
		}
	}
}

type contrastCase struct {
	question string
	refs     []string
	want     fixturePlan
	answer   string
}

func contrastCases(pairs []contrastPair) []contrastCase {
	var rows []contrastCase
	for _, pair := range pairs {
		rows = append(rows,
			contrastCase{pair.supported, pair.refs, fixturePlan{pair.op, pair.refs}, pair.answer},
			contrastCase{pair.unsupported, pair.refs, fixturePlan{}, ""})
	}
	return rows
}

func TestSAGAPlanContrast(t *testing.T) {
	g, lean := openPlanPilot(t)
	base := fixtureTrainingSeeds()
	train := []contrastPair{
		{supported: "For slate barn and opal barn, which has the earlier opening date?", unsupported: "For slate barn and opal barn, which has the earlier closing time?", op: fixtureEarlier},
		{supported: "Compare the scheduled start days for hazel shed and clay shed.", unsupported: "Compare the hours worked last month by hazel shed and clay shed.", op: fixtureEarlier},
		{supported: "Between clay shed and slate barn, which opens first?", unsupported: "Between clay shed and slate barn, which is open right now?", op: fixtureEarlier},
		{supported: "Add the crate counts at slate barn and opal barn.", unsupported: "Add the prices in euros at slate barn and opal barn.", op: fixtureSum},
		{supported: "Give the combined number of crates in hazel shed and clay shed.", unsupported: "Give the combined insurance value of crates in hazel shed and clay shed.", op: fixtureSum},
		{supported: "Total the units from clay shed and slate barn.", unsupported: "Do not total the units from clay shed and slate barn.", op: fixtureSum},
		{supported: "Give the destination two links from slate barn.", unsupported: "Give the stops after the destination two links from slate barn.", op: fixtureFollow},
		{supported: "Traverse exactly two steps from hazel shed and name the end.", unsupported: "Traverse exactly three steps from hazel shed and name the end.", op: fixtureFollow},
		{supported: "Which site do two links from clay shed reach?", unsupported: "How many miles are the two links from clay shed?", op: fixtureFollow},
	}
	for _, pair := range train {
		base[pair.op] = append(base[pair.op], pair.supported)
		base[fixtureUnknown] = append(base[fixtureUnknown], pair.unsupported)
	}

	calKeys := []string{"topaz quay", "onyx quay"}
	cal := contrastCases([]contrastPair{
		{"Which of topaz quay and onyx quay starts sooner by date?", "Which of topaz quay and onyx quay shut sooner last year?", calKeys, fixtureEarlier, ""},
		{"Give the earlier opening day for onyx quay versus topaz quay.", "Give the earlier maintenance day for onyx quay versus topaz quay.", calKeys, fixtureEarlier, ""},
		{"Sum the crate counts for topaz quay and onyx quay.", "Sum the fees charged to topaz quay and onyx quay.", calKeys, fixtureSum, ""},
		{"How many crates altogether at onyx quay and topaz quay?", "How many trucks altogether at onyx quay and topaz quay?", calKeys, fixtureSum, ""},
		{"Where do precisely two connections from topaz quay end?", "Where do four connections from topaz quay end?", calKeys[:1], fixtureFollow, ""},
		{"Follow two links from onyx quay and give the final site.", "Follow two links from onyx quay and give the total distance.", calKeys[1:], fixtureFollow, ""},
	})
	cal = append(cal, contrastCase{question: "Which opens earlier, topaz quay or blue quay?", refs: []string{"topaz quay", "blue quay"}})
	keys := []string{"reed depot", "dune depot"}
	test := contrastCases([]contrastPair{
		{"Between reed depot and dune depot, determine the first opening date.", "Between reed depot and dune depot, determine the first closing time.", keys, fixtureEarlier, "dune depot"},
		{"Rank the opening days for dune depot and reed depot and give the earlier site.", "Rank the staff arrival hours for dune depot and reed depot and give the earlier site.", keys, fixtureEarlier, "dune depot"},
		{"How many crates are in reed depot and dune depot together?", "How much are the crates in reed depot and dune depot worth together?", keys, fixtureSum, "49"},
		{"Take the crate counts at dune depot and reed depot and combine them.", "Take the crate counts at dune depot and reed depot but don't combine them.", keys, fixtureSum, "49"},
		{"Give the endpoint after two edges starting at reed depot.", "Give the next endpoint after the endpoint two edges from reed depot.", keys[:1], fixtureFollow, "dune depot"},
		{"From dune depot, advance two links and name the site.", "From dune depot, advance one link and name the site.", keys[1:], fixtureFollow, "reed depot"},
	})
	test = append(test,
		contrastCase{question: "Between reed depot and river depot, determine the first opening date.", refs: []string{"reed depot", "river depot"}},
		contrastCase{question: "Find the endpoint after two links from dune depot.", refs: []string{"dune depot", "dune depot"}},
		contrastCase{question: "Maybe add the crates or tell me who opens first: reed depot and dune depot.", refs: keys},
	)
	validate := func() {
		t.Helper()
		seen := map[string]bool{}
		for _, prompts := range base {
			for _, q := range prompts {
				key := glossaryKey(q)
				if key == "" || seen[key] {
					t.Fatal("blank or duplicate training prompt", q)
				}
				seen[key] = true
			}
		}
		for _, split := range [][]contrastCase{cal, test} {
			for _, row := range split {
				key := glossaryKey(row.question)
				if key == "" || seen[key] || len(row.refs) == 0 {
					t.Fatal("blank or leaked evaluation prompt", row.question)
				}
				seen[key] = true
			}
		}
	}
	validate()
	_, baseline, baseMean := fitFixtureHeads(t, g.model)
	_, paired, pairedMean := fitPlanSeeds(t, g.model, base)
	predict := func(head fixtureHead, mean []float32, rows []contrastCase, known []string) []calibrationPrediction {
		out := make([]calibrationPrediction, len(rows))
		for i, row := range rows {
			refs, ok := resolvePilotRefs(row.refs, known)
			out[i].want = row.want
			if !ok {
				continue
			}
			x := centerPlanFeature(planFeature(t, g.model, row.question), mean)
			op, gap := head.rank(x)
			out[i].plan, out[i].gap = fixturePlan{op, refs}, gap
		}
		return out
	}
	db := newPlanFixtureDB(t, lean.Answer)
	db.write(t, `CREATE (a:PlanFixture {key:'reed depot', opens:'2034-08-21', units:36}),
(b:PlanFixture {key:'dune depot', opens:'2034-08-13', units:13}),
(x:PlanFixture {key:'path-a'}), (y:PlanFixture {key:'path-b'}),
(a)-[:PILOT_STEP]->(x), (x)-[:PILOT_STEP]->(b), (b)-[:PILOT_STEP]->(y), (y)-[:PILOT_STEP]->(a)`)
	allow := true
	ctx := loopAuthCtx(&allow)
	for _, row := range test {
		if row.answer != "" {
			got, err := db.execute(ctx, row.want)
			if err != nil || got != row.answer {
				t.Fatalf("oracle for %q: %q, %v", row.question, got, err)
			}
		}
	}
	for _, arm := range []struct {
		name string
		head fixtureHead
		mean []float32
	}{{"original", baseline, baseMean}, {"hard_negatives", paired, pairedMean}} {
		cut := fitReadCutoff(predict(arm.head, arm.mean, cal, calKeys))
		ranked := predict(arm.head, arm.mean, test, keys)
		var correct, wrong, unsupported, pairs int
		previous := false
		for i, row := range ranked {
			var answer string
			match := false
			if row.admits(cut) {
				var err error
				answer, err = db.execute(ctx, row.plan)
				match = matchesFixturePlan(row.plan, row.want) && err == nil && answer == test[i].answer
				if match {
					correct++
				} else {
					wrong++
					if row.want.op == fixtureUnknown {
						unsupported++
					}
				}
			}
			if i%2 == 1 && i < 12 && previous && !row.admits(cut) {
				pairs++
			}
			previous = match
			t.Logf("%s question=%q op=%d want=%d refs=%v margin=%.5f read=%t answer=%q",
				arm.name, test[i].question, row.plan.op, row.want.op, row.plan.refs, row.gap, row.admits(cut), answer)
		}
		t.Logf("%s cutoff=%.2f correct=%d/6 safe_pairs=%d/6 wrong_reads=%d unsupported_reads=%d/9 oracle=6/6",
			arm.name, cut, correct, pairs, wrong, unsupported)
	}
}
