package saga

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

func TestTokenDecision(t *testing.T) {
	scores := []float32{0, 0, .1}
	e, err := proposal(scores, 4, false)
	if err != nil || !e.Uncertain || e.Step != 4 || e.Token != 2 {
		t.Fatal(e, err)
	}
	if err := applyBias(scores, map[int]float32{1: 5}); err != nil {
		t.Fatal(err)
	}
	e, err = proposal(scores, 5, false)
	if err != nil || e.Token != 1 || e.Uncertain {
		t.Fatal(e, err)
	}
	for _, bad := range []map[int]float32{{-1: 1}, {3: 1}, {1: 33}, {1: float32(math.NaN())}} {
		if applyBias(scores, bad) == nil {
			t.Fatal("accepted invalid bias", bad)
		}
	}
	if _, err := proposal([]float32{float32(math.NaN())}, 0, false); err == nil {
		t.Fatal("nonfinite score")
	}
}

func TestProposalReference(t *testing.T) {
	for _, span := range []float64{0, 0.0078125, 1, 16, 32, 90, 1000} {
		x := make([]float32, vocabSize)
		for i := range x {
			x[i] = float32(span * math.Sin(float64(i)*1.234))
		}
		x[100] = float32(math.Inf(-1))
		top := slices.Max(x)
		id := slices.Index(x, top)
		var sum float64
		for _, v := range x {
			sum += math.Exp(float64(v - top))
		}
		event, err := proposal(x, 0, false)
		if err != nil || event.Token != id || math.Abs(event.Confidence-1/sum) > 1e-13 || event.Uncertain != (id == 0 || 1/sum < .5) {
			t.Fatal(span, event, 1/sum, err)
		}
	}
	for _, v := range []float32{float32(math.NaN()), float32(math.Inf(1))} {
		if _, err := proposal([]float32{1, v, 2}, 0, false); err == nil {
			t.Fatal("nonfinite accepted")
		}
	}
}

func TestCallBinding(t *testing.T) {
	tools := []h.MCPTool{{Name: "graph_count"}}
	if _, _, err := propose(nil, "graph_count", "label", "Book"); err == nil {
		t.Fatal("unadvertised tool")
	}
	_, calls, err := propose(tools, "graph_count", "label", "Book")
	if err != nil {
		t.Fatal(err)
	}
	start := h.ToolRoundMessage{Role: "assistant", ToolCalls: calls}
	result := h.ToolRoundMessage{Role: "tool", ToolCallID: calls[0].Id, Content: `{"count":17}`}
	hist, err := parseHistory([]h.ToolRoundMessage{start, result})
	if err != nil || hist.label != "Book" || !slices.Equal(hist.counts, []int{17}) {
		t.Fatal(hist, err)
	}
	for _, round := range [][]h.ToolRoundMessage{{result}, {start}, {start, result, start, result}, {start, {Role: "tool", ToolCallID: "foreign", Content: result.Content}}, {start, {Role: "tool", ToolCallID: result.ToolCallID, Content: `{"count":null}`}}} {
		if _, err := parseHistory(round); !errors.Is(err, errRound) {
			t.Fatal(round, err)
		}
	}
}

func TestMask(t *testing.T) {
	if got := mask(`What happened to "North pier" on 2031-01-01? Ask Velmora.`); got != "What happened to [term] on [date]? Ask [term]." {
		t.Fatal(got)
	}
}

func TestCPUProjection(t *testing.T) {
	c := cpu{}
	// fp16 0.25, lanes -1,0,1,0.
	data := make([]byte, 18)
	le.PutUint16(data, 0x3400)
	for i := 2; i < 18; i++ {
		data[i] = 0x64
	}
	x := make([]float32, 64)
	x[0] = 4
	x[32] = 16
	if err := c.Upload("w", data); err != nil {
		t.Fatal(err)
	}
	y, err := c.Multiply("w", x, 1)
	if err != nil || y[0] != 3 {
		t.Fatal(y, err)
	}
}

func TestLifecycle(t *testing.T) {
	life, cancel := context.WithCancel(t.Context())
	p := &Plugin{Generator: &Generator{life: life, cancel: cancel, gate: make(chan struct{}, 1), model: &model{backend: cpu{}}}, status: h.StatusUninitialized}
	ctx := h.SubsystemContext{Context: t.Context()}
	if err := p.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Start(); err != nil || !p.Health().Healthy {
		t.Fatal(err)
	}
	active, release, err := p.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(); err != nil {
		t.Fatal(err)
	}
	<-active.Done()
	release()
	if err := p.Initialize(ctx); err == nil {
		t.Fatal("stop must latch")
	}
	if err := p.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Generate(t.Context(), "Hello", h.GenerateParams{MaxTokens: 1}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
