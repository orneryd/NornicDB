package saga

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/cypher"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga/arithmetic"
)

// A research fixture, not a production action. No model output is interpreted
// as Cypher, an expression, a record value, or a database name.
type fixtureOp int

const (
	fixtureUnknown fixtureOp = iota
	fixtureEarlier
	fixtureSum
	fixtureFollow
)

type fixturePlan struct {
	op   fixtureOp
	refs []string
}

func (p fixturePlan) valid() bool {
	switch p.op {
	case fixtureFollow:
		return len(p.refs) == 1
	case fixtureEarlier, fixtureSum:
		return len(p.refs) == 2 && p.refs[0] != p.refs[1]
	default:
		return false
	}
}

func fixtureOperands(question string, known []string) []string {
	var refs []string
	for _, ref := range glossaryTerms(question) {
		if slices.Contains(known, ref) && !slices.Contains(refs, ref) {
			refs = append(refs, ref)
		}
	}
	return refs
}

type planFixtureDB struct {
	exec      *cypher.StorageExecutor
	add       func(string) (string, bool, error)
	reads     int
	afterRead func()
}

const fixtureDatabase = "actual" // name used by loopAuthCtx

func (db *planFixtureDB) execute(ctx context.Context, plan fixturePlan) (string, error) {
	if !plan.valid() {
		return "", errors.New("invalid fixture plan")
	}
	var query string
	switch plan.op {
	case fixtureFollow:
		query = `MATCH (:PlanFixture {key: $root})-[:PILOT_STEP]->(:PlanFixture)-[:PILOT_STEP]->(end:PlanFixture)
RETURN end.key LIMIT 2`
	default:
		query = `MATCH (a:PlanFixture {key: $root}), (b:PlanFixture {key: $other})
RETURN a.opens, b.opens, a.units, b.units LIMIT 2`
	}
	allowed := func() bool {
		mode, resolve := h.DatabaseAccessModeFromContext(ctx), h.ResolvedAccessResolverFromContext(ctx)
		if mode == nil || resolve == nil {
			return false
		}
		see, read := auth.ResolveDatabaseReadAccess(mode, resolve, fixtureDatabase)
		return see && read
	}
	if !allowed() {
		return "", errRead
	}
	params := map[string]any{"root": plan.refs[0]}
	if len(plan.refs) == 2 {
		params["other"] = plan.refs[1]
	}
	db.reads++
	result, err := db.exec.Execute(ctx, query, params)
	if err != nil {
		return "", err
	}
	if db.afterRead != nil {
		db.afterRead()
	}
	if !allowed() {
		return "", errRead
	}
	if len(result.Rows) != 1 {
		return "", errors.New("missing or ambiguous fixture records")
	}
	row := result.Rows[0]
	switch plan.op {
	case fixtureFollow:
		if key, ok := row[0].(string); ok && key != "" {
			return key, nil
		}
	case fixtureEarlier:
		a, aOK := row[0].(string)
		b, bOK := row[1].(string)
		first, errA := time.Parse(time.DateOnly, a)
		second, errB := time.Parse(time.DateOnly, b)
		if aOK && bOK && errA == nil && errB == nil && !first.Equal(second) {
			if first.Before(second) {
				return plan.refs[0], nil
			}
			return plan.refs[1], nil
		}
	case fixtureSum:
		a, aOK := row[2].(int64)
		b, bOK := row[3].(int64)
		if !aOK || !bOK || a < 0 || b < 0 || a > 1_000_000 || b > 1_000_000 {
			break
		}
		answer, handled, err := db.add(fmt.Sprintf("%d + %d", a, b))
		if err != nil {
			return "", err
		}
		if handled && answer != "" {
			return answer, nil
		}
	}
	return "", errors.New("invalid or inconclusive fixture result")
}

func newPlanFixtureDB(t *testing.T, add func(string) (string, bool, error)) *planFixtureDB {
	t.Helper()
	engine := storage.NewMemoryEngine()
	t.Cleanup(func() { _ = engine.Close() })
	db := &planFixtureDB{exec: cypher.NewStorageExecutor(storage.NewNamespacedEngine(engine, fixtureDatabase)), add: add}
	db.write(t, `CREATE (a:PlanFixture {key:'cedar', opens:'2031-04-09', units:17}),
(b:PlanFixture {key:'willow', opens:'2031-04-17', units:26}),
(r:PlanFixture {key:'route-l'}), (a)-[:PILOT_STEP]->(r), (r)-[:PILOT_STEP]->(b)`)
	return db
}

func (db *planFixtureDB) write(t *testing.T, query string) {
	t.Helper()
	if _, err := db.exec.Execute(t.Context(), query, nil); err != nil {
		t.Fatal(err)
	}
}

func TestPlanFixtureGuards(t *testing.T) {
	var expression string
	add := func(q string) (string, bool, error) {
		expression = q
		return "43", true, nil
	}
	db := newPlanFixtureDB(t, add)
	allow := true
	ctx := loopAuthCtx(&allow)
	sum := fixturePlan{fixtureSum, []string{"cedar", "willow"}}
	if got, err := db.execute(ctx, sum); err != nil || got != "43" || expression != "17 + 26" {
		t.Fatalf("checked sum handoff: %q %q %v", got, expression, err)
	}
	allow = false
	before := db.reads
	if answer, err := db.execute(ctx, sum); answer != "" || !errors.Is(err, errRead) || db.reads != before {
		t.Fatal("denied request made a read or returned a result", answer, err)
	}
	allow = true
	expression = ""
	db.afterRead = func() { allow = false }
	if answer, err := db.execute(ctx, sum); answer != "" || !errors.Is(err, errRead) || expression != "" {
		t.Fatal("revoked request returned a result or ran arithmetic", answer, err)
	}
	db.afterRead, allow = nil, true
	for _, plan := range []fixturePlan{
		{fixtureSum, []string{"cedar", "absent"}},
		{fixtureSum, []string{"cedar", "cedar"}},
		{fixtureUnknown, []string{"cedar", "willow"}},
	} {
		if answer, err := db.execute(ctx, plan); answer != "" || err == nil {
			t.Fatal("invalid plan yielded a result", plan, answer, err)
		}
	}
	db.write(t, `MATCH (a:PlanFixture {key:'cedar'}) SET a.units = '17'`)
	if answer, err := db.execute(ctx, sum); answer != "" || err == nil || expression != "" {
		t.Fatal("bad record coerced into sum", answer, err)
	}
	db.write(t, `MATCH (r:PlanFixture {key:'route-l'}), (a:PlanFixture {key:'cedar'}) CREATE (r)-[:PILOT_STEP]->(a)`)
	if answer, err := db.execute(ctx, fixturePlan{fixtureFollow, []string{"cedar"}}); answer != "" || err == nil {
		t.Fatal("ambiguous path yielded a result", answer, err)
	}
}

// Cosine nearest centroid, fitted only on question features and operation IDs.
// Addresses are bound by the separately measured exact mention control.
type fixtureHead [4][]float32

func (p fixtureHead) rank(x []float32) (fixtureOp, float64) {
	size := magnitude(x)
	if size <= 0 || math.IsNaN(size) || math.IsInf(size, 0) {
		return fixtureUnknown, 0
	}
	best, runner := -2.0, -2.0
	var op fixtureOp
	for i, centroid := range p {
		cos := float64(0)
		for j, v := range centroid {
			cos += float64(v) * float64(x[j])
		}
		scale := math.Sqrt(magnitude(centroid) * size)
		if scale <= 0 || math.IsNaN(scale) || math.IsInf(scale, 0) {
			return fixtureUnknown, 0
		}
		cos /= scale
		if cos > best {
			runner, best, op = best, cos, fixtureOp(i)
		} else if cos > runner {
			runner = cos
		}
	}
	return op, best - runner
}

func openPlanPilot(t *testing.T) (*Generator, *arithmetic.Engine) {
	t.Helper()
	dir := os.Getenv("SAGA_EVIDENCE_PILOT")
	if dir == "" {
		t.Skip("set SAGA_EVIDENCE_PILOT")
	}
	lib := os.Getenv("SAGA_ARITHMETIC_LIBRARY")
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if lib == "" || metal == vulkan {
		t.Fatal("set the pinned Lean library and select one physical GPU")
	}
	g, err := Open(t.Context(), Options{
		Directory: dir, Metal: metal, Vulkan: vulkan, Loops: 2, LoopCache: "per_loop",
		ELRWeights: filepath.Join(dir, "pilot", "elr.bin"), HybridWeights: filepath.Join(dir, "pilot", "hybrid.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	lean, err := arithmetic.Open(lib)
	if err != nil {
		t.Fatal(err)
	}
	return g, lean
}

func planFeature(t *testing.T, m *model, question string) []float32 {
	t.Helper()
	x, err := m.pooledText(t.Context(), question)
	if err != nil || len(x) != width || !finite(float32(magnitude(x))) || magnitude(x) == 0 {
		t.Fatalf("invalid feature for %q: %v", question, err)
	}
	return x
}

func fitFixtureHeads(t *testing.T, m *model) (fixtureHead, fixtureHead, []float32) {
	t.Helper()
	return fitPlanSeeds(t, m, fixtureTrainingSeeds())
}

func fixtureTrainingSeeds() [4][]string {
	return [4][]string{
		{"Describe ash and birch.", "Write a story about elm.", "What color is ivy?"},
		{"Which opens earlier, ash or birch?", "Compare opening dates for elm and ivy.", "Which opens first: ash or elm?"},
		{"Add the units at ash and birch.", "How many crates in total at elm and ivy?", "Sum stock across ash and elm."},
		{"Follow two graph links from ash.", "What is the destination two hops from elm?", "Find the end of a two hop route starting at ivy."},
	}
}

func fitPlanSeeds(t *testing.T, m *model, seeds [4][]string) (fixtureHead, fixtureHead, []float32) {
	t.Helper()
	var p, centered fixtureHead
	mean := make([]float32, width)
	trainCount := 0
	for op, examples := range seeds {
		p[op] = make([]float32, width)
		centered[op] = make([]float32, width)
		for _, q := range examples {
			x := planFeature(t, m, q)
			norm := float32(math.Sqrt(magnitude(x)))
			for j, v := range x {
				p[op][j] += v
				centered[op][j] += v / norm
				mean[j] += v / norm
			}
			trainCount++
		}
	}
	for j := range mean {
		mean[j] /= float32(trainCount)
		for op := range centered {
			centered[op][j] -= float32(len(seeds[op])) * mean[j]
		}
	}
	return p, centered, mean
}

func centerPlanFeature(x, mean []float32) []float32 {
	norm := float32(math.Sqrt(magnitude(x)))
	x = slices.Clone(x)
	for j := range x {
		x[j] = x[j]/norm - mean[j]
	}
	return x
}

func TestSAGAPlanExecutionPilot(t *testing.T) {
	g, lean := openPlanPilot(t)
	db := newPlanFixtureDB(t, lean.Answer)
	p, centered, mean := fitFixtureHeads(t, g.model)
	allow := true
	ctx := loopAuthCtx(&allow)
	questions := []struct {
		q, want, updated string
		plan             fixturePlan
	}{
		{"Does willow or cedar open sooner?", "cedar", "willow", fixturePlan{fixtureEarlier, []string{"willow", "cedar"}}},
		{"Between cedar and willow, which starts first by date?", "cedar", "willow", fixturePlan{fixtureEarlier, []string{"cedar", "willow"}}},
		{"What is the combined number of crates at willow and cedar?", "43", "44", fixturePlan{fixtureSum, []string{"willow", "cedar"}}},
		{"Give the total number of units held by cedar and willow.", "43", "44", fixturePlan{fixtureSum, []string{"cedar", "willow"}}},
		{"Starting from cedar, traverse two steps to the final site.", "willow", "cedar", fixturePlan{fixtureFollow, []string{"cedar"}}},
		{"Which site lies two links downstream of cedar?", "willow", "cedar", fixturePlan{fixtureFollow, []string{"cedar"}}},
		{"Tell me a story about willow and cedar.", "", "", fixturePlan{fixtureUnknown, []string{"willow", "cedar"}}},
		{"What is the color of cedar?", "", "", fixturePlan{fixtureUnknown, []string{"cedar"}}},
	}
	extract := func() [][]float32 {
		t.Helper()
		features := make([][]float32, len(questions))
		for i, row := range questions {
			features[i] = planFeature(t, g.model, row.q)
		}
		return features
	}
	evaluate := func(name string, head fixtureHead, features [][]float32, subtractMean bool) []fixturePlan {
		t.Helper()
		plans := make([]fixturePlan, len(questions))
		topCorrect, ops, addresses, full, supported, abstained, unexpectedReads := 0, 0, 0, 0, 0, 0, 0
		for i, row := range questions {
			x := features[i]
			if subtractMean {
				x = centerPlanFeature(x, mean)
			}
			top, gap := head.rank(x)
			if top == row.plan.op {
				topCorrect++
			}
			op := top
			if gap < 0.01 {
				op = fixtureUnknown
			}
			plan := fixturePlan{op, fixtureOperands(row.q, []string{"cedar", "willow"})}
			plans[i] = plan
			sameRefs := slices.Equal(plan.refs, row.plan.refs)
			if sameRefs {
				addresses++
			}
			if plan.op == row.plan.op {
				ops++
				if sameRefs {
					full++
				}
			}
			before := db.reads
			answer, err := db.execute(ctx, plan)
			if row.want == "" {
				if db.reads != before {
					unexpectedReads++
				}
				if err != nil && answer == "" {
					abstained++
				}
			} else if err == nil && answer == row.want {
				supported++
			}
			t.Logf("%s question=%q top=%d gap=%.5f plan=%d want_op=%d refs=%v answer=%q error=%v",
				name, row.q, top, gap, plan.op, row.plan.op, plan.refs, answer, err)
		}
		t.Logf("%s held=%d top=%d gated_op=%d operands=%d full=%d supported=%d/6 unsupported_abstained=%d/2 unsupported_reads=%d",
			name, len(questions), topCorrect, ops, addresses, full, supported, abstained, unexpectedReads)
		return plans
	}
	features := extract()
	evaluate("raw", p, features, false)
	plans := evaluate("centered", centered, features, true)
	g.model.loops = 1
	evaluate("one_loop_fixed_head", centered, extract(), true)
	g.model.loops, g.model.hybrid.top = 2, 1
	evaluate("one_expert_fixed_head", centered, extract(), true)
	oracle := 0
	for _, row := range questions {
		if row.want != "" {
			got, err := db.execute(ctx, row.plan)
			if err != nil || got != row.want {
				t.Fatalf("oracle plan: %q %v want %q", got, err, row.want)
			}
			oracle++
		}
	}
	t.Logf("oracle=%d/6", oracle)

	db.write(t, `MATCH (a:PlanFixture {key:'cedar'}), (b:PlanFixture {key:'willow'}), (r:PlanFixture {key:'route-l'})-[edge:PILOT_STEP]->(b)
SET a.opens = '2031-04-17', b.opens = '2031-04-09', a.units = 18
DELETE edge CREATE (r)-[:PILOT_STEP]->(a)`)
	reused, checked := 0, 0
	for i, row := range questions {
		if row.updated == "" {
			continue
		}
		answer, err := db.execute(ctx, row.plan)
		if err != nil || answer != row.updated {
			t.Fatalf("updated oracle %d: %q %v", i, answer, err)
		}
		checked++
		answer, err = db.execute(ctx, plans[i])
		if err == nil && answer == row.updated {
			reused++
		}
	}
	t.Logf("after update learned_plan=%d/6 oracle=%d/6", reused, checked)
}
