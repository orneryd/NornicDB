//go:build scifact

package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	cfg "github.com/orneryd/nornicdb/pkg/config"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
	watcher "github.com/orneryd/nornicdb/plugins/heimdall"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
	"github.com/stretchr/testify/require"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

type scienceLookup struct {
	query string
	reply chan sciRetrievalRun
}

// Use either the live retrieval fixture or sealed public packets.
type scienceProvider struct {
	selectFinding   bool
	roles           *saga.ScienceRoles
	attribution     *saga.ScienceAttribution
	selectDirection bool
	direction       *saga.ScienceDirection
	finding         *saga.ScienceFinding
	focus           *saga.ScienceFocus
	gate            *saga.ScienceGate
	*saga.Plugin
	lookup    chan scienceLookup
	runs      map[string]sciRetrievalRun
	sentences map[string]string
	lengths   map[string]int
	evidence  *saga.EvidenceWeights
	third     bool
	recheck   bool
	moe       bool
	contrast  bool
	consult   bool
	scienceModel
	single      bool
	fixed       bool
	comparisons map[string]*scienceModel
}
type scienceModel struct {
	Center, Scale []float64
	Rank, Bias    []float64
	Weights       [][]int
	Multi         bool
	Relations     bool
	Extra         []scienceModel
}

func (m *scienceModel) scores(f []float32) []float64 {
	scores := make([]float64, 3)
	add := func(h *scienceModel) {
		for j, row := range h.Weights {
			z := (float64(f[j]) - h.Center[j]) * h.Scale[j]
			for k, w := range row {
				scores[k] += z * float64(w)
			}
		}
	}
	add(m)
	for i := range m.Extra {
		add(&m.Extra[i])
	}
	for i := range scores {
		scores[i] /= float64(len(m.Extra) + 1)
	}
	for i, b := range m.Bias {
		scores[i] += b
	}
	return scores
}

type scienceAnswer struct {
	Roles                       *saga.RoleTrace      `json:",omitempty"`
	Attribution                 *float64             `json:",omitempty"`
	Consult                     *saga.ScienceConsult `json:",omitempty"`
	Expert                      string               `json:",omitempty"`
	Retry                       bool                 `json:",omitempty"`
	Baseline, Trained, Citation string
	Sources                     []string          `json:",omitempty"`
	Comparisons                 map[string]string `json:",omitempty"`
}

func (p *scienceProvider) GenerateWithTools(ctx context.Context, msg []h.ToolRoundMessage, _ []h.MCPTool, _ h.GenerateParams) (string, []h.ParsedToolCall, error) {
	if len(msg) == 0 || msg[len(msg)-1].Role != "user" {
		return "", nil, fmt.Errorf("expected claim")
	}
	q := strings.TrimSpace(msg[len(msg)-1].Content)
	var consultation *saga.ScienceConsult
	var injected []string
	run, ok := p.runs[q]
	lookup := func(ctx context.Context) error {
		if e := ctx.Err(); e != nil {
			return e
		}
		request := scienceLookup{q, make(chan sciRetrievalRun, 1)}
		select {
		case p.lookup <- request:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case run = <-request.reply:
			ok = true
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
	if p.consult {
		if p.lookup == nil {
			return "", nil, fmt.Errorf("consult requires live retrieval")
		}
		trace, e := p.ConsultScienceWithFinding(ctx, q, func(c context.Context, event saga.TokenEvent) ([]string, error) {
			if event.Step != 1 || ok {
				return nil, fmt.Errorf("unexpected consultation")
			}
			if err := lookup(c); err != nil {
				return nil, err
			}
			var packet []string
			for _, key := range run.Arms["guided"] {
				packet = append(packet, p.sentences[key])
			}
			selected := saga.ScienceBundle(q, packet)
			if p.selectFinding {
				selected = p.roles.FindingBundle(q, packet, run.Arms["guided"])
			}
			for _, i := range selected {
				injected = append(injected, packet[i])
			}
			return injected, nil
		}, p.gate, p.focus, p.finding)
		if e != nil {
			return "", nil, e
		}
		consultation = &trace
		if p.direction != nil {
			consultation.Direction, e = p.ProbeDirection(ctx, q, injected, p.direction)
			if e != nil {
				return "", nil, e
			}
		}
	} else if p.lookup != nil {
		if e := lookup(ctx); e != nil {
			return "", nil, e
		}
	}
	if !ok {
		return "", nil, fmt.Errorf("unknown claim")
	}
	answers := map[string]scienceAnswer{}
	computed := map[string]scienceAnswer{}
	label := func(scores []float64) string {
		i := 0
		for j, v := range scores {
			if v > scores[i] {
				i = j
			}
		}
		return []string{"SUPPORT", "CONTRADICT", "UNKNOWN"}[i]
	}
	for arm, keys := range run.Arms {
		if p.Multi && arm != "guided" {
			continue
		}
		if len(keys) == 0 {
			return "", nil, fmt.Errorf("empty evidence")
		}
		packet := make([]string, len(keys))
		for i, k := range keys {
			packet[i] = p.sentences[k]
		}
		idx := saga.PickScience(q, packet, p.Rank)
		key := keys[idx]
		if a, ok := computed[key]; ok {
			answers[arm] = a
			continue
		}
		var sources, body []string
		var expert string
		retry := -1
		rechecked := false
		var f []float32
		var err error
		if p.Multi {
			selected := saga.ScienceBundle(q, packet)
			if p.selectFinding {
				selected = p.roles.FindingBundle(q, packet, keys)
			}
			if p.evidence != nil {
				lengths := make([]int, len(keys))
				for i, k := range keys {
					paper, _, _ := strings.Cut(k, ":")
					lengths[i] = p.lengths[paper]
					if lengths[i] == 0 || packet[i] == "" {
						return "", nil, fmt.Errorf("missing evidence %s", k)
					}
				}
				if p.third {
					next := p.evidence.CompleteBundle(q, packet, keys, lengths)
					if !p.recheck {
						selected = next
					} else if len(next) == 3 && next[2] != selected[2] {
						primary, _, _ := strings.Cut(keys[selected[0]], ":")
						other, _, _ := strings.Cut(keys[next[2]], ":")
						if primary == other {
							retry = next[2]
						}
					}
				} else {
					selected = p.evidence.Bundle(q, packet, keys, lengths)
				}
				key = keys[selected[0]]
			}
			if p.fixed {
				if len(packet) != 3 {
					return "", nil, fmt.Errorf("expected three fixed sentences")
				}
				selected = []int{0, 1, 2}
			}
			for _, j := range selected {
				sources = append(sources, keys[j])
				body = append(body, packet[j])
				if p.single {
					break
				}
			}
			if consultation != nil && !slices.Equal(body, injected) {
				return "", nil, fmt.Errorf("consult evidence mismatch")
			}
			likelihood := len(p.comparisons) > 0
			for _, scale := range p.Scale[3:15] {
				likelihood = likelihood || scale != 0
			}
			probe := func() ([]float32, error) {
				var v []float32
				var e error
				if p.gate != nil {
					if consultation == nil || consultation.Route == nil {
						return nil, fmt.Errorf("missing generation route")
					}
					route := *consultation.Route
					if p.selectDirection {
						route = saga.ScienceRoute{Reason: "logic"}
					}
					v, expert, e = p.GatedMultiProbe(ctx, q, body, likelihood, route)
				} else if p.contrast {
					v, expert, e = p.ComparisonMultiProbe(ctx, q, body, likelihood)
				} else if p.moe {
					v, expert, e = p.ExpertMultiProbe(ctx, q, body, likelihood)
				} else {
					v, e = p.MultiProbe(ctx, q, body, likelihood)
				}
				if e == nil && p.Relations {
					v = append(v, saga.ScienceRelations(q, body)...)
				}
				return v, e
			}
			f, err = probe()
			if err == nil && retry >= 0 && label(p.comparisons["paired"].scores(f)) == "UNKNOWN" {
				sources[2], body[2] = keys[retry], packet[retry]
				rechecked = true
				f, err = probe()
			}
		} else {
			f, _, err = p.ScienceProbe(ctx, q, packet[idx:idx+1])
		}
		if err != nil {
			return "", nil, err
		}
		a := scienceAnswer{Baseline: label([]float64{float64(f[0]), float64(f[1]), float64(f[2])}), Trained: label(p.scores(f)), Citation: key, Sources: sources}
		a.Retry = rechecked
		a.Expert = expert
		a.Consult = consultation
		if len(p.comparisons) > 0 {
			a.Comparisons = map[string]string{}
			for name, m := range p.comparisons {
				a.Comparisons[name] = label(m.scores(f))
			}
			if p.selectDirection {
				a.Comparisons["selective"] = consultation.Direction.Select(a.Comparisons["paired"])
				if p.roles != nil {
					r := p.roles.CheckRoles(q, injected, consultation.Direction, a.Comparisons["paired"])
					a.Roles = &r
					a.Comparisons["cue_only"] = r.CueOnly
					a.Comparisons["roles"] = r.WithRole
				}
				if p.attribution != nil {
					decision, score := p.attribution.AttributeDirection(q, injected, consultation.Direction, a.Comparisons["paired"])
					a.Comparisons["attributed"] = decision
					a.Attribution = &score
				}
			}
		}
		answers[arm] = a
		computed[key] = a
	}
	data, err := json.Marshal(answers)
	return string(data), nil, err
}

func TestSagaScience(t *testing.T) {
	root := os.Getenv("SCI_EVAL")
	if root == "" {
		t.Skip()
	}
	h.ResetSubsystemManagerForTests()
	t.Cleanup(h.ResetSubsystemManagerForTests)
	p := &scienceProvider{runs: map[string]sciRetrievalRun{}, sentences: map[string]string{}}
	head, err := os.ReadFile(root + "/verdict.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(head, &p.scienceModel))
	dim, arms := 5129, 4
	if p.Multi {
		p.single = os.Getenv("SCI_SINGLE") == "1"
		dim, arms = 5153, 1
		if p.Relations {
			dim += 24
		}
		require.Empty(t, p.Rank)
		require.Len(t, p.Bias, 3)
	}
	validate := func(m *scienceModel, n int) {
		require.LessOrEqual(t, len(m.Bias), 3)
		for _, part := range append([]scienceModel{*m}, m.Extra...) {
			require.Len(t, part.Center, n)
			require.Len(t, part.Scale, n)
			require.Len(t, part.Weights, n)
			for _, row := range part.Weights {
				if len(row) != 3 {
					t.Fatal("invalid verdict shape")
				}
				for _, v := range row {
					if v < -1 || v > 1 {
						t.Fatal("invalid ternary coefficient")
					}
				}
			}
		}
	}
	validate(&p.scienceModel, dim)
	if len(p.Rank) > 0 {
		require.Len(t, p.Rank, 12)
		require.Len(t, p.Bias, 3)
	}
	if p.Relations {
		p.comparisons = map[string]*scienceModel{}
		for name, n := range map[string]int{"control": 5153, "paired": 5177} {
			b, e := os.ReadFile(root + "/" + name + ".json")
			require.NoError(t, e)
			m := new(scienceModel)
			require.NoError(t, json.Unmarshal(b, m))
			validate(m, n)
			p.comparisons[name] = m
		}
	}
	experts := ""
	if _, e := os.Stat(root + "/moe.enabled"); e == nil {
		require.True(t, p.Multi && p.Relations && !p.single)
		p.moe = true
		experts = os.Getenv("SAGA_MODEL") + "/reason/moe"
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	overlay := ""
	if _, e := os.Stat(root + "/logic.npz"); e == nil {
		require.Empty(t, experts)
		overlay = root + "/logic.npz"
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	science := ""
	if _, e := os.Stat(root + "/science.bin"); e == nil {
		require.True(t, p.Multi && p.Relations && !p.single)
		science = root
		p.contrast = true
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	p.Plugin, err = saga.New(t.Context(), saga.Options{Directory: os.Getenv("SAGA_MODEL"), Vulkan: true, ProblemExperts: experts, ReasonNorms: overlay, ScienceExperts: science})
	require.NoError(t, err)
	t.Cleanup(func() { p.Shutdown() })
	pubmed := os.Getenv("SCI_PUBMED") == "1"
	var queries []sciEvidenceDoc
	if !pubmed {
		queries = sciReadJSONL[sciEvidenceDoc](t, root+"/../queries.vectors")
	}
	texts := map[string]string{}
	for _, q := range queries {
		texts[q.ID] = q.Text
	}
	rankFile := "/evidence.json"
	if _, e := os.Stat(root + "/recheck.enabled"); e == nil {
		p.recheck = true
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if _, e := os.Stat(root + "/third.json"); e == nil {
		p.third = true
		rankFile = "/third.json"
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if b, e := os.ReadFile(root + rankFile); e == nil {
		require.True(t, p.Multi && !p.single && os.Getenv("SCI_SHARED") == "")
		var weights []float64
		require.NoError(t, json.Unmarshal(b, &weights))
		p.evidence = new(saga.EvidenceWeights)
		require.Len(t, weights, len(p.evidence))
		copy(p.evidence[:], weights)
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if p.recheck {
		require.True(t, p.third && p.evidence != nil && p.Relations)
	}
	if _, e := os.Stat(root + "/consult.enabled"); e == nil {
		require.True(t, p.contrast && p.evidence == nil && os.Getenv("SCI_LIVE") != "" && os.Getenv("SCI_SHARED") == "")
		p.consult = true
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if b, e := os.ReadFile(root + "/gate.json"); e == nil {
		require.True(t, p.consult)
		var w []float64
		require.NoError(t, json.Unmarshal(b, &w))
		p.gate = new(saga.ScienceGate)
		require.True(t, len(w) == 16 || len(w) == len(p.gate))
		copy(p.gate[:], w)
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if b, e := os.ReadFile(root + "/focus.json"); e == nil {
		require.NotNil(t, p.gate)
		var w []float32
		require.NoError(t, json.Unmarshal(b, &w))
		p.focus = new(saga.ScienceFocus)
		require.Len(t, w, len(p.focus))
		copy(p.focus[:], w)
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if b, e := os.ReadFile(root + "/finding.json"); e == nil {
		require.NotNil(t, p.focus)
		var w []float64
		require.NoError(t, json.Unmarshal(b, &w))
		p.finding = new(saga.ScienceFinding)
		require.Len(t, w, len(p.finding))
		copy(p.finding[:], w)
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if data, e := os.ReadFile(root + "/direction.json"); e == nil {
		require.NotNil(t, p.focus)
		p.direction, err = saga.LoadScienceDirection(data)
		require.NoError(t, err)
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if _, e := os.Stat(root + "/select-direction.enabled"); e == nil {
		require.NotNil(t, p.direction)
		p.selectDirection = true
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if data, e := os.ReadFile(root + "/attribution.json"); e == nil {
		require.True(t, p.selectDirection)
		var w []float64
		require.NoError(t, json.Unmarshal(data, &w))
		p.attribution = new(saga.ScienceAttribution)
		require.Len(t, w, len(p.attribution))
		copy(p.attribution[:], w)
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if data, e := os.ReadFile(root + "/roles.bin"); e == nil {
		require.True(t, p.selectDirection && p.attribution == nil)
		p.roles, err = saga.LoadScienceRoles(data)
		require.NoError(t, err)
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if _, e := os.Stat(root + "/select-finding.enabled"); e == nil {
		require.True(t, p.roles != nil && p.consult && p.Multi && p.evidence == nil && !p.fixed && !p.single)
		p.selectFinding = true
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	p.lengths = map[string]int{}
	if pubmed {
		require.True(t, p.selectDirection && p.consult && p.evidence == nil && os.Getenv("SCI_SHARED") == "")
	} else {
		for _, s := range sciReadJSONL[sciEvidenceSentence](t, root+"/sentences.jsonl") {
			p.sentences[s.key()] = s.Text
			p.lengths[s.Paper] = max(p.lengths[s.Paper], s.Index+1)
		}
	}
	var retrieve func(int, sciEvidenceDoc) sciRetrievalRun
	var reads *json.Encoder
	if os.Getenv("SCI_SHARED") == "1" {
		require.True(t, p.Relations && !p.single)
		p.fixed = true
		inputs := sciReadJSONL[sciRetrievalRun](t, root+"/shared-reads.jsonl")
		for _, r := range inputs {
			require.NotEmpty(t, texts[r.Claim])
			require.Len(t, r.Arms["guided"], 3)
			for _, k := range r.Arms["guided"] {
				require.NotEmpty(t, p.sentences[k])
			}
			p.runs[texts[r.Claim]] = r
		}
		var subset []sciEvidenceDoc
		for _, q := range queries {
			if _, ok := p.runs[q.Text]; ok {
				subset = append(subset, q)
			}
		}
		require.Len(t, subset, len(inputs))
		queries = subset
	} else if os.Getenv("SCI_LIVE") != "" {
		if pubmed {
			queries, retrieve = pubmedReader(t, root, p)
		} else {
			queries, retrieve = sciLiveReader(t, root, false)
		}
		p.lookup = make(chan scienceLookup)
		out, err := os.Create(root + "/endpoint-reads.jsonl")
		require.NoError(t, err)
		defer out.Close()
		reads = json.NewEncoder(out)
	} else {
		for _, r := range sciReadJSONL[sciRetrievalRun](t, root+"/reads.jsonl") {
			require.Len(t, r.Arms, 4)
			for _, keys := range r.Arms {
				require.NotEmpty(t, keys)
				for _, k := range keys {
					require.NotEmpty(t, p.sentences[k])
				}
			}
			p.runs[texts[r.Claim]] = r
		}
		require.Len(t, p.runs, 300)
	}
	h.RegisterHeimdallProvider("saga-science", func(h.Config) (h.Generator, error) { return p, nil })
	s, a := setupTestServerWithConfig(t, func(c *Config) {
		c.PluginsDir = ""
		c.Features = &cfg.FeatureFlagsConfig{HeimdallEnabled: true, HeimdallProvider: "saga-science", HeimdallModel: "saga", HeimdallContextSize: 8192, HeimdallMaxTokens: 512}
	})
	require.Eventually(t, func() bool { return s.getHeimdallHandler() != nil }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, h.GetSubsystemManager().RegisterStartedPlugin(t.Context(), p, "", true))
	require.NoError(t, h.GetSubsystemManager().RegisterStartedPlugin(t.Context(), &watcher.WatcherPlugin{}, "", true))
	srv := httptest.NewServer(s.buildRouter())
	defer srv.Close()
	token := getAuthToken(t, a, "admin")
	name := "answers"
	if p.fixed {
		name = "shared-answers"
	}
	if retrieve != nil {
		name = "endpoint-answers"
	}
	if p.single {
		name = "single-answers"
	}
	if data, e := os.ReadFile(root + "/subset.json"); e == nil {
		var ids []string
		require.NoError(t, json.Unmarshal(data, &ids))
		var subset []sciEvidenceDoc
		for _, q := range queries {
			if slices.Contains(ids, q.ID) {
				subset = append(subset, q)
			}
		}
		require.NotEmpty(t, subset)
		require.Len(t, subset, len(ids))
		queries = subset
	} else if !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if os.Getenv("SCI_SMOKE") != "" {
		queries = queries[:2]
		name = "smoke"
	}
	file, err := os.Create(root + "/" + name + ".jsonl")
	require.NoError(t, err)
	defer file.Close()
	enc := json.NewEncoder(file)
	for i := -1; i < len(queries); i++ {
		q := queries[max(i, 0)]
		body, err := json.Marshal(map[string]any{"message_id": rand.Text(), "messages": []map[string]string{{"role": "user", "content": q.Text}}, "stream": false})
		require.NoError(t, err)
		req, err := http.NewRequestWithContext(t.Context(), "POST", srv.URL+"/api/bifrost/chat/completions", bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if i >= 0 {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		// Run the assertion-heavy NornicDB reader on the test goroutine.
		// Its query is requested by the provider only after authentication.
		ctx, cancel := context.WithTimeout(req.Context(), 90*time.Second)
		type response struct {
			resp *http.Response
			err  error
		}
		finished := make(chan response, 1)
		go func() { r, e := srv.Client().Do(req.WithContext(ctx)); finished <- response{r, e} }()
		var resultHTTP response
		select {
		case lookup := <-p.lookup:
			func() {
				defer func() {
					if t.Failed() {
						cancel()
					}
				}()
				require.GreaterOrEqual(t, i, 0)
				require.Equal(t, q.Text, lookup.query)
				packet := retrieve(i, q)
				require.NoError(t, reads.Encode(packet))
				lookup.reply <- packet
			}()
			resultHTTP = <-finished
		case resultHTTP = <-finished:
			if retrieve != nil && i >= 0 {
				cancel()
				t.Fatal("missing retrieval", q.ID, resultHTTP.err)
			}
		}
		resp, err := resultHTTP.resp, resultHTTP.err
		if err != nil {
			cancel()
		}
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		require.NoError(t, err)
		if i < 0 {
			require.Equal(t, 401, resp.StatusCode)
			continue
		}
		require.Equal(t, 200, resp.StatusCode, string(raw))
		var result struct {
			Choices []struct{ Message struct{ Content string } }
		}
		require.NoError(t, json.Unmarshal(raw, &result))
		require.Len(t, result.Choices, 1)
		var answers map[string]scienceAnswer
		require.NoError(t, json.Unmarshal([]byte(result.Choices[0].Message.Content), &answers), string(raw))
		require.Len(t, answers, arms)
		require.NoError(t, enc.Encode(map[string]any{"id": q.ID, "arms": answers}))
	}
}
