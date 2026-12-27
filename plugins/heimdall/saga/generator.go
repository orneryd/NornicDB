// Package saga implements native SAGA 2.7B inference and a Heimdall subsystem.
package saga

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

// Options selects a checkpoint directory and optional GPU backend.
type Options struct {
	// ProblemExperts enables request routing only for CompleteProblem.
	ProblemExperts string
	// ScienceExperts supplies the paired logic and source-comparison bank.
	ScienceExperts string
	// ReasonNorms supplies experimental last-block gains and optional
	// packed ternary down-projection codes. The base file is never edited.
	ReasonNorms string
	// PlanDirectory enables a bounded pre-read query planning pass.
	PlanDirectory bool
	// ReadingDatabase opts into Bifrost current-state requests for one host-selected database.
	ReadingDatabase string
	// GlossaryDatabase enables reads from ingested SagaGlossaryEntry records.
	GlossaryDatabase string
	glossaryRouter   h.DatabaseRouter
	// ApprovalDatabase enables verified destination lookups in one database.
	ApprovalDatabase string
	approvalRouter   h.DatabaseRouter
	// QuantityDatabase enables verified two-site sums through the Lean library.
	QuantityDatabase string
	// QuantityPlanning opts into SAGA's gated sum/difference operation head.
	QuantityPlanning bool
	quantityRouter   h.DatabaseRouter
	// ConsultHead enables the experimental read-only directory policy.
	ConsultHead string
	// ClarifyHead enables read-only, option-scoped SagaFact lookups.
	ClarifyHead string
	Directory   string
	// PublicContext is fixed operator-provided text prepended to model prompts.
	// Only this public text and the built-in header can be shared across requests.
	PublicContext string
	// Loops sets Elastic Latent Recurrence passes through the shared
	// recurrent block (1..4; 0 selects 1). Without LoopWeights the released
	// checkpoint's single-pass path is unchanged and extra passes are
	// untrained ablations. With LoopWeights the shared block uses Dory2.0
	// input-block re-injection and learned position/budget conditioning.
	Loops int
	// LoopWeights is an optional path to a native Go loop conditioning file
	// (SAGALOOP v1). The base checkpoint is never modified.
	LoopWeights string
	// ELRWeights enables sinusoidal modulation and adaptive-delta recurrence.
	// It is an alternative to the additive LoopWeights format.
	ELRWeights string
	// HybridWeights adds compressed latent attention and sparse ternary experts.
	HybridWeights string
	// ExpertTop selects the number of active experts (0 selects two).
	// One is the single-expert routing control.
	ExpertTop int
	// RouteConsultMargin triggers the request's LoopHook before ambiguous
	// hybrid routing. Zero leaves the unknown/untrained trigger alone.
	RouteConsultMargin float32
	// LoopDraft proposes up to this many tokens at one loop and verifies
	// them at Loops. Hooked requests always use direct decoding.
	LoopDraft int
	// LoopCache selects "last_loop" (default, one recurrent state footprint)
	// or "per_loop" (independent recurrent state per loop).
	LoopCache string
	// LoopDatabase wires a read-only authorization-checked NornicDB lookup
	// into live Plugin generation for unknown/untrained-token loop passes.
	// LoopQuery is a trusted fixed MATCH ... RETURN ... query receiving
	// $text (latest user message) and $piece (flagged token piece), and must
	// return a string column named value. Requires LoopDatabase; the
	// principal's request context supplies DatabaseAccessMode and
	// ResolvedAccess. Empty disables the adapter.
	LoopDatabase     h.DatabaseRouter
	LoopDatabaseName string
	LoopQuery        string
	// UntrainedToken optionally marks additional token IDs as untrained.
	// Unknown IDs and byte-fallback tokens are always flagged; BOS/EOS are not.
	UntrainedToken func(int) bool
	// ArithmeticLibrary optionally enables the compiled Lean arithmetic subsystem.
	ArithmeticLibrary string
	Vulkan            bool
	// VulkanBetaFP16 allows lossy FP16 weight storage for the Vulkan ELR
	// beta gate. Accumulation remains FP32. It may change generated tokens.
	VulkanBetaFP16 bool
	Metal          bool
	Device         int
}

// Generator owns a single resident checkpoint. Each request starts a fresh
// sequence. The admission channel serializes use of GPU scratch buffers.
type Generator struct {
	experts   *expertBank
	path      string
	model     *model
	gate      chan struct{}
	cancel    context.CancelFunc
	life      context.Context
	closeOnce sync.Once
}

var _ h.GeneratorWithTools = (*Generator)(nil)

// Open verifies the checkpoint and uploads projections to the selected backend.
func Open(ctx context.Context, o Options) (*Generator, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.Loops < 0 || o.Loops > 4 {
		return nil, errors.New("SAGA loops must be 1..4 (0 selects the trained default)")
	}
	if o.VulkanBetaFP16 && (!o.Vulkan || o.ELRWeights == "") {
		return nil, errors.New("SAGA VulkanBetaFP16 requires Vulkan and ELR weights")
	}
	if o.ExpertTop < 0 || o.ExpertTop > sparseExperts || (o.ExpertTop != 0 && o.HybridWeights == "") {
		return nil, errors.New("SAGA ExpertTop requires hybrid weights and a count from 1 to 4")
	}
	if !finite(o.RouteConsultMargin) || o.RouteConsultMargin < 0 || (o.RouteConsultMargin != 0 && o.HybridWeights == "") {
		return nil, errors.New("SAGA routing consultation requires hybrid weights and a finite nonnegative margin")
	}
	if o.HybridWeights != "" && (o.ScienceExperts != "" || o.ProblemExperts != "" || o.ReasonNorms != "") {
		return nil, errors.New("SAGA hybrid weights cannot be combined with legacy expert or projection overlays")
	}
	loops := o.Loops
	if loops == 0 {
		loops = 1
	}
	if o.LoopDraft < 0 || o.LoopDraft > 4 || (o.LoopDraft > 0 && (loops < 2 || o.ELRWeights == "")) {
		return nil, errors.New("SAGA loop draft requires ELR weights, at least two loops, and a draft length from 1 to 4")
	}
	cacheMode, err := parseLoopCacheMode(o.LoopCache)
	if err != nil {
		return nil, err
	}
	var loopCond *loopConditioning
	var elr *elasticRecurrence
	if o.ELRWeights != "" {
		if o.LoopWeights != "" || o.ProblemExperts != "" || o.ScienceExperts != "" {
			return nil, errors.New("SAGA ELR weights cannot be combined with additive conditioning or request experts")
		}
		elr, err = loadELR(o.ELRWeights)
		if err != nil {
			return nil, err
		}
	}
	if o.LoopWeights != "" {
		loopCond, err = loadLoopConditioning(o.LoopWeights)
		if err != nil {
			return nil, err
		}
	}
	var bank *expertBank
	if o.ScienceExperts != "" {
		if o.ProblemExperts != "" || o.ReasonNorms != "" {
			return nil, errors.New("science experts require the original SAGA weights")
		}
		bank = &expertBank{dir: o.ScienceExperts, science: true}
	}
	if o.ProblemExperts != "" {
		if o.ReasonNorms != "" {
			return nil, errors.New("problem experts require original SAGA weights")
		}
		bank = &expertBank{dir: o.ProblemExperts}
	}
	var backend projector = cpu{}
	if o.Metal {
		if o.Vulkan || o.Device != 0 {
			return nil, errors.New("Metal requires the default device and no Vulkan")
		}
		gpu, err := openMetal()
		if err != nil {
			return nil, err
		}
		backend = gpu
	} else if o.Vulkan {
		gpu, err := openGPU(o.Device)
		if err != nil {
			return nil, err
		}
		backend = gpu
	}
	m, err := loadWithNorms(ctx, o.Directory, backend, o.ReasonNorms, bank)
	if err != nil {
		backend.Release()
		return nil, err
	}
	if o.PublicContext != "" {
		public, err := m.tok.encode(o.PublicContext + "\n")
		if err != nil || len(public)+len(m.headerIDs)-1 >= contextSize {
			backend.Release()
			return nil, errors.New("invalid SAGA public context")
		}
		m.publicPrefix = public
		m.headerIDs = m.withPublicPrefix(m.headerIDs)
	}
	m.loops = loops
	m.loopCond = loopCond
	m.elr = elr
	m.loopDraft = o.LoopDraft
	m.routeConsultMargin = o.RouteConsultMargin
	if o.HybridWeights != "" {
		top := o.ExpertTop
		if top == 0 {
			top = 2
		}
		m.hybrid, err = loadHybrid(ctx, o.HybridWeights, backend, top)
		if err != nil {
			backend.Release()
			return nil, err
		}
		if o.Metal || o.Vulkan {
			m.hybridInput = make([]float32, width)
		}
	}
	m.loopCache = cacheMode
	m.untrainedToken = o.UntrainedToken
	if device, ok := backend.(interface{ prepareELR(*model, bool) error }); ok && m.elr != nil {
		if err := device.prepareELR(m, o.VulkanBetaFP16); err != nil {
			backend.Release()
			return nil, err
		}
	}
	life, cancel := context.WithCancel(context.Background())
	return &Generator{experts: bank, path: o.Directory, model: m, gate: make(chan struct{}, 1), life: life, cancel: cancel}, nil
}

// ModelPath returns the root containing mmfree and access.
func (g *Generator) ModelPath() string { return g.path }

// Close cancels queued work and releases device buffers after active work exits.
func (g *Generator) Close() error {
	g.closeOnce.Do(func() {
		g.cancel()
		g.gate <- struct{}{}
		g.model.backend.Release()
		g.model = nil
		g.experts = nil
		<-g.gate
	})
	return nil
}

func (g *Generator) acquire(parent context.Context) (context.Context, func(), error) {
	select {
	case <-parent.Done():
		return nil, nil, parent.Err()
	case <-g.life.Done():
		return nil, nil, g.life.Err()
	case g.gate <- struct{}{}:
	}
	if err := g.life.Err(); err != nil {
		<-g.gate
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(g.life, cancel)
	return ctx, func() { stop(); cancel(); <-g.gate }, nil
}

// TokenEvent describes the model proposal before it becomes output.
type TokenEvent struct {
	Step, Token        int
	Confidence         float64
	Uncertain, Copying bool
}

// Decision is either a bounded sparse logit adjustment, an exact terminal
// span, or an empty decision to continue. Return a hook error to deny.
type Decision struct {
	Bias  map[int]float32
	Quote string
}

// Hook is synchronous and scoped to one generation. Errors discard all output.
type Hook func(context.Context, TokenEvent) (Decision, error)

// LoopEvent describes one pass through the recurrent blocks for a token.
// Step is the 0-based token position in the sequence, including prompt tokens.
// Unknown marks <unk>/out-of-vocabulary IDs; Untrained marks byte-fallback
// tokens or IDs flagged by Options.UntrainedToken.
type LoopEvent struct {
	Step, Loop, Loops  int
	Token              int
	Piece              string
	Unknown, Untrained bool
	// Routing marks consultation before an ambiguous sparse expert decision.
	Routing bool
}

// LoopDecision injects bounded retrieved knowledge into the recurrent
// residual stream before one pass. Knowledge is tokenized after BOS (at most
// 512 bytes and 64 tokens) and its mean embedding adds Weight times that mean;
// Weight zero selects 1 and must be finite with |Weight| <= 8. Delta is an
// optional additive width-vector with finite values and L2 norm <= 32.
// Invalid decisions and hook errors fail closed.
type LoopDecision struct {
	Knowledge string
	Weight    float32
	Delta     []float32
}

// LoopHook is synchronous, request-scoped, called under the generator gate
// inside the recurrent loop, and must not reenter the generator. It runs only
// for unknown or untrained tokens before each loop pass, and at ambiguous
// expert routes when RouteConsultMargin is configured. An error discards all output.
type LoopHook func(context.Context, LoopEvent) (LoopDecision, error)

// For softmax every exponent is nonpositive. Split into integer and
// fractional tables so the hot lookup data fits in L1. The remainder
// is at most 1/1024, with degree-four Taylor error below 8e-18.
var expGrid = func() [1024]float64 {
	var table [1024]float64
	for i := range table {
		table[i] = math.Exp(-float64(i) / 1024)
	}
	return table
}()
var expWhole = func() [64]float64 {
	var table [64]float64
	for i := range table {
		table[i] = math.Exp(-float64(i))
	}
	return table
}()

func bestScore(scores []float32) (int, float32, error) {
	id, top := 0, float32(math.Inf(-1))
	for i, v := range scores {
		if v > top {
			id, top = i, v
		} else if v != v {
			return 0, 0, errors.New("nonfinite SAGA scores")
		}
	}
	if math.IsInf(float64(top), 0) {
		return 0, 0, errors.New("nonfinite SAGA scores")
	}
	return id, top, nil
}

func proposal(scores []float32, step int, copying bool) (TokenEvent, error) {
	id, top, err := bestScore(scores)
	if err != nil {
		return TokenEvent{}, err
	}
	var sum float64
	for _, v := range scores {
		x := float64(v - top)
		if x <= -64 {
			// Even across the full vocabulary, the discarded mass is <6e-24.
			continue
		}
		i := uint32(-x * 1024)
		r := x + float64(i)/1024
		sum += expWhole[i>>10] * expGrid[i&1023] * (1 + r*(1+r*(0.5+r*(1.0/6+r*(1.0/24)))))
	}
	if math.Abs(sum-2) < 1e-10 {
		sum = 0
		for _, v := range scores {
			sum += math.Exp(float64(v - top))
		}
	}
	return TokenEvent{step, id, 1 / sum, id == 0 || 1/sum < .5, copying}, nil
}

func applyBias(scores []float32, bias map[int]float32) error {
	if len(bias) > 64 {
		return errors.New("too many SAGA token edits")
	}
	for id, d := range bias {
		if id < 0 || id >= len(scores) || math.IsNaN(float64(d)) || math.Abs(float64(d)) > 32 {
			return errors.New("invalid SAGA token edit")
		}
		scores[id] += d
	}
	return nil
}

const dialogHeader = "NornicDB assistant. Read-only tools: graph_count, check_service.\n"

func prompt(q string) string { return dialogHeader + "User: " + q + "\nAssistant:" }

// Generate runs greedy assistant decoding. Tool proposals are untrusted text.
func (g *Generator) Generate(ctx context.Context, q string, p h.GenerateParams) (string, error) {
	return g.GenerateWithHook(ctx, q, p, nil)
}

// GenerateStream buffers a complete reply so a denied span cannot leak a prefix.
func (g *Generator) GenerateStream(ctx context.Context, q string, p h.GenerateParams, emit func(string) error) error {
	text, err := g.Generate(ctx, q, p)
	if err != nil {
		return err
	}
	return emit(text)
}

// GenerateWithHook runs the optional decision before each token, including
// during an exact copy. A quote ends the answer and cannot exceed the budget.
func (g *Generator) GenerateWithHook(ctx context.Context, q string, p h.GenerateParams, hook Hook) (string, error) {
	return g.GenerateWithHooks(ctx, q, p, hook, nil)
}

// GenerateWithLoopHook adds a request-scoped hook inside each recurrent pass
// for unknown or untrained tokens. It fails closed on hook errors.
func (g *Generator) GenerateWithLoopHook(ctx context.Context, q string, p h.GenerateParams, loopHook LoopHook) (string, error) {
	return g.GenerateWithHooks(ctx, q, p, nil, loopHook)
}

// GenerateWithHooks combines the token decision hook and the in-loop
// unknown-token consultation hook. Either may be nil.
func (g *Generator) GenerateWithHooks(ctx context.Context, q string, p h.GenerateParams, hook Hook, loopHook LoopHook) (string, error) {
	return g.generateWithReference(ctx, q, p, hook, loopHook, "")
}

func (g *Generator) generateWithReference(ctx context.Context, q string, p h.GenerateParams, hook Hook, loopHook LoopHook, reference string) (string, error) {
	ctx, release, err := g.acquire(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	ids, err := g.model.encodeWithReference(prompt(q), reference, p.MaxTokens)
	if err != nil {
		return "", err
	}
	return g.model.decodeWith(ctx, ids, p, hook, loopHook)
}

func (m *model) decode(ctx context.Context, ids []int, p h.GenerateParams, hook Hook) (string, error) {
	return m.decodeWith(ctx, ids, p, hook, nil)
}

func (m *model) decodeWith(ctx context.Context, ids []int, p h.GenerateParams, hook Hook, loopHook LoopHook) (string, error) {
	limit := p.MaxTokens
	if limit <= 0 || limit > contextSize {
		return "", errors.New("invalid SAGA token budget")
	}
	seq := sequence{m: m, loopHook: loopHook}
	x, err := seq.fill(ctx, ids, limit, true)
	if err != nil {
		return "", err
	}
	if m.loopDraft != 0 && hook == nil && loopHook == nil && limit > 1 {
		return m.decodeDraft(ctx, &seq, x, ids, p)
	}
	return m.decodeDirect(ctx, &seq, x, p, hook, nil, nil)
}

func (m *model) decodeDirect(ctx context.Context, seq *sequence, x []float32, p h.GenerateParams, hook Hook, output []int, first []float32) (string, error) {
	limit := p.MaxTokens
	var span []int
	var quoted string
	for i := len(output); i < limit; i++ {
		scores := first
		first = nil
		var err error
		if scores == nil {
			scores, err = m.decodeLogits(x)
			if err != nil {
				return "", err
			}
		}
		var event TokenEvent
		var d Decision
		if hook != nil {
			event, err = proposal(scores, i, len(span) > 0)
			if err != nil {
				return "", err
			}
			d, err = hook(ctx, event)
			if err != nil {
				return "", err
			}
			if err := ctx.Err(); err != nil {
				return "", err
			}
		} else {
			event.Token, _, err = bestScore(scores)
			if err != nil {
				return "", err
			}
		}
		if event.Copying && (d.Quote != "" || len(d.Bias) > 0) || d.Quote != "" && len(d.Bias) > 0 {
			return "", errors.New("conflicting SAGA hook decisions")
		}
		if d.Quote != "" {
			ids, err := m.tok.encode(d.Quote)
			if err != nil || len(ids) < 2 || len(ids)-1 > limit-i || m.tok.decode(ids) != d.Quote {
				return "", errors.New("invalid SAGA quote")
			}
			span = ids[1:]
			quoted = d.Quote
		}
		token := event.Token
		if len(span) > 0 {
			token, span = span[0], span[1:]
			if len(span) == 0 {
				return m.tok.decode(output) + quoted, nil
			}
		} else {
			if err := applyBias(scores, d.Bias); err != nil {
				return "", err
			}
			if len(d.Bias) > 0 {
				token = slices.Index(scores, slices.Max(scores))
			}
			if token == 2 {
				break
			}
			output = append(output, token)
			if text, stopped := m.stopText(output, p.StopTokens); stopped {
				return text, nil
			}
		}
		if i+1 < limit {
			x, err = seq.advance(ctx, token, true)
			if err != nil {
				return "", err
			}
		}
	}
	return m.tok.decode(output), nil
}

func (m *model) stopText(ids []int, stops []string) (string, bool) {
	if len(stops) == 0 {
		return "", false
	}
	text := m.tok.decode(ids)
	for _, stop := range stops {
		if stop != "" && strings.HasSuffix(text, stop) {
			return strings.TrimSuffix(text, stop), true
		}
	}
	return "", false
}

var slots = regexp.MustCompile(`"[^"\n]+"|\b\d{4}-\d{2}-\d{2}\b|\b[A-Z][a-z]+(?:[A-Z][a-z]+)*\b`)

func mask(q string) string {
	var b strings.Builder
	prev := 0
	for _, loc := range slots.FindAllStringIndex(q, -1) {
		pos, end := loc[0], loc[1]
		b.WriteString(q[prev:pos])
		prefix := strings.TrimSpace(q[:pos])
		switch {
		case q[pos] >= '0' && q[pos] <= '9':
			b.WriteString("[date]")
		case q[pos] != '"' && (pos == 0 || len(prefix) > 0 && strings.ContainsRune(".!?", rune(prefix[len(prefix)-1]))):
			b.WriteString(q[pos:end])
		default:
			b.WriteString("[term]")
		}
		prev = end
	}
	b.WriteString(q[prev:])
	return b.String()
}

// Plan selects a named read plan. The host still controls all permissions.
func (g *Generator) Plan(ctx context.Context, q string) (string, error) {
	ctx, release, err := g.acquire(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	if strings.TrimSpace(q) == "" {
		return "", fmt.Errorf("empty SAGA question")
	}
	m := g.model
	if m.elr != nil || m.hybrid != nil {
		// The read-plan selector was fitted on the original single-pass
		// features. Keep its verified control distribution while generation
		// and the separately trained tool-policy objective use the sidecars.
		base := *m
		base.loops, base.loopCond, base.elr, base.hybrid = 1, nil, nil, nil
		base.headerState, base.headerReplay = nil, nil
		base.publicPrefix = nil
		m = &base
	}
	seq := sequence{m: m}
	x, err := seq.prefill(ctx, mask(q), 0)
	if err != nil {
		return "", err
	}
	return m.heads.selector.choose(x), nil
}
