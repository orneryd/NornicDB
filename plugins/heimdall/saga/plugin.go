package saga

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"regexp"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga/arithmetic"
)

// Plugin exposes the native generator and a verified current-state action.
// Construct once per host lifetime. No global generator loader is replaced.
type Plugin struct {
	*Generator
	readingDatabase string
	consult         *head
	planDirectory   bool
	clarify         *clarificationHead
	loopDB          h.DatabaseRouter
	loopDatabase    string
	loopQuery       string
	glossary        glossaryIndex
	approval        approvalLookup
	quantity        quantityLookup
	arithmetic      *arithmetic.Engine
	// Accessed only under Generator.gate. Never cache subjects or results.
	lastPlan     string
	lastTemplate [32]byte
	mu           sync.RWMutex
	status       h.SubsystemStatus
}

var _ h.HeimdallPlugin = (*Plugin)(nil)

// New opens the model before handing ownership to Heimdall's subsystem manager.
func New(ctx context.Context, o Options) (*Plugin, error) {
	if o.PlanDirectory && o.ConsultHead == "" {
		return nil, errRead
	}
	var policy *head
	if o.ConsultHead != "" {
		if o.ReadingDatabase == "" {
			return nil, errRead
		}
		var err error
		policy, err = loadConsult(o.ConsultHead)
		if err != nil {
			return nil, err
		}
	}
	var clarify *clarificationHead
	if o.ClarifyHead != "" {
		if o.ReadingDatabase == "" {
			return nil, errRead
		}
		var err error
		clarify, err = loadClarification(o.ClarifyHead)
		if err != nil {
			return nil, err
		}
	}
	loopDatabase := o.LoopDatabaseName
	if o.LoopDatabase != nil && loopDatabase == "" {
		loopDatabase = o.LoopDatabase.DefaultDatabaseName()
	}
	if o.LoopDatabase != nil || o.LoopDatabaseName != "" || o.LoopQuery != "" {
		if o.LoopDatabase == nil || loopDatabase == "" || !validLoopQuery(o.LoopQuery) {
			return nil, errors.New("invalid SAGA loop database lookup configuration")
		}
	}
	if o.GlossaryDatabase != "" && o.glossaryRouter == nil {
		return nil, errors.New("SAGA glossary lookup requires the host database router")
	}
	if o.ApprovalDatabase != "" && o.approvalRouter == nil {
		return nil, errors.New("SAGA approval lookup requires the host database router")
	}
	if o.QuantityDatabase != "" && (o.quantityRouter == nil || o.ArithmeticLibrary == "") {
		return nil, errors.New("SAGA quantity lookup requires the host database router and ArithmeticLibrary")
	}
	if o.QuantityPlanning && o.QuantityDatabase == "" {
		return nil, errors.New("SAGA quantity planning requires QuantityDatabase")
	}
	var mathEngine *arithmetic.Engine
	if o.ArithmeticLibrary != "" {
		var err error
		mathEngine, err = arithmetic.Open(o.ArithmeticLibrary)
		if err != nil {
			return nil, err
		}
	}
	g, err := Open(ctx, o)
	if err != nil {
		return nil, err
	}
	quantity := quantityLookup{router: o.quantityRouter, database: o.QuantityDatabase, add: mathEngine.Answer}
	if o.QuantityPlanning {
		quantity.plan, err = g.fitQuantityPlanner(ctx)
		if err != nil {
			_ = g.Close()
			return nil, err
		}
	}
	return &Plugin{
		Generator: g, consult: policy, clarify: clarify, loopDB: o.LoopDatabase, loopDatabase: loopDatabase,
		loopQuery: o.LoopQuery, glossary: glossaryIndex{router: o.glossaryRouter, database: o.GlossaryDatabase},
		approval:   approvalLookup{router: o.approvalRouter, database: o.ApprovalDatabase},
		quantity:   quantity,
		arithmetic: mathEngine, planDirectory: o.PlanDirectory, readingDatabase: o.ReadingDatabase, status: h.StatusUninitialized,
	}, nil
}

const stateTool = "heimdall_saga_state"

// GenerateWithTools uses only host-supplied tool results. Resolve a refresh
// from the immediately preceding user request, never from assistant prose.
func (p *Plugin) GenerateWithTools(ctx context.Context, msg []h.ToolRoundMessage, tools []h.MCPTool, params h.GenerateParams) (string, []h.ParsedToolCall, error) {
	if len(msg) > 0 && msg[len(msg)-1].Role == "user" {
		if text, handled, err := p.answerDatabaseCommand(ctx, msg[len(msg)-1].Content); handled {
			return text, nil, err
		}
		if text, handled, err := p.answerArithmetic(ctx, msg[len(msg)-1].Content); handled {
			return text, nil, err
		}
	}
	if p.readingDatabase == "" || len(msg) == 0 {
		return p.generateWithLoopDatabase(ctx, msg, tools, params)
	}
	last := msg[len(msg)-1]
	if p.clarify != nil {
		if subject, detail, rounds, ok := lookupRequest(msg); ok {
			return lookupTurn(subject, detail, rounds, tools)
		}
	}
	if p.consult != nil {
		if p.planDirectory {
			if question, rounds, ok := fieldFollowup(msg); ok {
				return p.consultTurn(ctx, question, rounds, tools)
			}
		}
		if question, rounds, ok := consultRequest(msg); ok {
			return p.consultTurn(ctx, question, rounds, tools)
		}
	}
	if last.Role == "tool" && len(msg) >= 3 {
		prev := msg[len(msg)-2]
		if prev.Role == "assistant" && len(prev.ToolCalls) == 1 && prev.ToolCalls[0].Name == stateTool {
			call := prev.ToolCalls[0]
			var result h.ActionResult
			if call.Id == "" || last.ToolCallID != call.Id || json.Unmarshal([]byte(last.Content), &result) != nil || !result.Success || result.Message == "" || result.Data["plan"] != "now" {
				return "", nil, errRead
			}
			return result.Message, nil, nil
		}
	}
	if last.Role != "user" {
		return p.generateWithLoopDatabase(ctx, msg, tools, params)
	}
	q := last.Content
	if !stateQuestion.MatchString(q) {
		var prior string
		for i := len(msg) - 2; i >= 0; i-- {
			if msg[i].Role == "user" {
				prior = msg[i].Content
				break
			}
		}
		if !stateQuestion.MatchString(prior) || !refreshQuestion.MatchString(q) {
			return p.generateWithLoopDatabase(ctx, msg, tools, params)
		}
		c, release, err := p.acquire(ctx)
		if err != nil {
			return "", nil, err
		}
		action, err := p.model.userAction(c, q)
		release()
		if err != nil {
			return "", nil, err
		}
		if action != "repeat" {
			return "", nil, errRound
		}
		q = prior
	}
	for _, tool := range tools {
		if tool.Name == stateTool {
			args, err := json.Marshal(map[string]string{"question": q, "database": p.readingDatabase})
			if err != nil {
				return "", nil, err
			}
			return "", []h.ParsedToolCall{{Id: rand.Text(), Name: stateTool, Arguments: string(args)}}, nil
		}
	}
	return "", nil, errRound
}

var refreshQuestion = regexp.MustCompile(`(?i)^(?:recheck it|refresh the last reading|do the same check again|check again|please check it again|repeat the last request)[.!?]?$`)

func (*Plugin) Name() string                { return "saga" }
func (*Plugin) Type() string                { return "heimdall" }
func (*Plugin) Version() string             { return "dev" }
func (*Plugin) Description() string         { return "Native SAGA ternary assistant with verified graph reads" }
func (p *Plugin) Summary() string           { return p.Description() }
func (p *Plugin) Status() h.SubsystemStatus { p.mu.RLock(); defer p.mu.RUnlock(); return p.status }
func (p *Plugin) Health() h.SubsystemHealth {
	status := p.Status()
	return h.SubsystemHealth{Status: status, Healthy: status == h.StatusReady || status == h.StatusRunning, LastCheck: time.Now()}
}
func (p *Plugin) Initialize(ctx h.SubsystemContext) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Context.Err(); err != nil {
		return err
	}
	if p.status != h.StatusUninitialized {
		return errors.New("SAGA already initialized or stopped")
	}
	p.status = h.StatusReady
	return nil
}
func (p *Plugin) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.status != h.StatusReady {
		return errors.New("SAGA not ready")
	}
	p.status = h.StatusRunning
	return nil
}
func (p *Plugin) Stop() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.status = h.StatusStopped
	p.cancel()
	return nil
}
func (p *Plugin) Shutdown() error                   { p.Stop(); return p.Close() }
func (*Plugin) RecentEvents(int) []h.SubsystemEvent { return nil }
func (*Plugin) Metrics() map[string]any             { return map[string]any{} }
func (*Plugin) Config() map[string]any              { return map[string]any{} }
func (*Plugin) ConfigSchema() map[string]any {
	return map[string]any{"type": "object", "additionalProperties": false}
}
func (*Plugin) Configure(settings map[string]any) error {
	if len(settings) > 0 {
		return errors.New("SAGA options are fixed at load time")
	}
	return nil
}

// Generate applies the configured authorized loop-database hook to a direct
// generation request. Without LoopDatabase/loopQuery it is the base generator.
func (p *Plugin) Generate(ctx context.Context, q string, params h.GenerateParams) (string, error) {
	command := q
	if userMessage, ok := h.RequestUserMessage(ctx); ok {
		command = userMessage
	}
	if answer, handled, err := p.answerDatabaseCommand(ctx, command); handled {
		return answer, err
	}
	if answer, handled, err := p.answerArithmetic(ctx, q); handled {
		return answer, err
	}
	hook, err := p.loopLookup(ctx, q)
	if err != nil {
		return "", err
	}
	match, err := p.glossary.lookup(ctx, q)
	if err != nil {
		return "", err
	}
	if match.definition != "" {
		return match.definition, nil
	}
	return p.Generator.generateWithReference(ctx, q, params, nil, hook, match.reference)
}

func (p *Plugin) answerDatabaseCommand(ctx context.Context, question string) (string, bool, error) {
	if text, handled, err := p.approval.answer(ctx, question); handled {
		return text, handled, err
	}
	return p.quantity.answer(ctx, question)
}

func (p *Plugin) answerArithmetic(ctx context.Context, q string) (string, bool, error) {
	if p.arithmetic == nil {
		return "", false, nil
	}
	_, release, err := p.acquire(ctx)
	if err != nil {
		return "", true, err
	}
	defer release()
	return p.arithmetic.Answer(q)
}

func (p *Plugin) GenerateStream(ctx context.Context, q string, params h.GenerateParams, emit func(string) error) error {
	text, err := p.Generate(ctx, q, params)
	if err != nil {
		return err
	}
	return emit(text)
}

func (p *Plugin) Actions() map[string]h.ActionFunc {
	actions := map[string]h.ActionFunc{"state": {
		Description: "Verify a Reading's current value in the selected logical database.",
		Category:    "query", Handler: p.state,
		InputSchema: []byte(`{"type":"object","properties":{"database":{"type":"string"},"question":{"type":"string"}},"required":["database","question"],"additionalProperties":false}`),
	}}
	if p.consult != nil {
		actions["directory"] = h.ActionFunc{Category: "query", Description: "Read one office or manager from the configured directory.", Handler: p.directory, InputSchema: []byte(`{"type":"object","properties":{"subject":{"type":"string"},"field":{"enum":["manager","office"]}},"required":["subject","field"],"additionalProperties":false}`)}
	}
	if p.clarify != nil {
		actions["lookup"] = h.ActionFunc{Category: "query", Description: "Resolve an explicit lookup against authorized SagaFact interpretations.", Handler: p.lookup, InputSchema: []byte(`{"type":"object","properties":{"subject":{"type":"string"},"detail":{"type":"string"}},"required":["subject","detail"],"additionalProperties":false}`)}
	}
	return actions
}

var stateQuestion = regexp.MustCompile(`^What state is ([A-Z][a-z]{1,62}) in right now\?$`)
var errRead = errors.New("no authorized unambiguous SAGA reading")

const stateQuery = "MATCH (n:Reading {name:$name}) RETURN n.value AS value LIMIT 2"

func (p *Plugin) state(a h.ActionContext) (*h.ActionResult, error) {
	q, _ := a.Params["question"].(string)
	database, _ := a.Params["database"].(string)
	match := stateQuestion.FindStringSubmatch(q)
	if p.Status() != h.StatusRunning || match == nil || database == "" || a.Database == nil || a.DatabaseAccessMode == nil || a.ResolvedAccess == nil {
		return nil, errRead
	}
	db, err := a.Database.ResolveDatabase(database)
	if err != nil || db == "" {
		return nil, errRead
	}
	ok, read := auth.ResolveDatabaseReadAccess(a.DatabaseAccessMode, a.ResolvedAccess, db)
	if !ok || !read {
		return nil, errRead
	}
	plan, err := p.Plan(a.Context, q)
	if err != nil {
		return nil, err
	}
	if plan != "now" {
		return nil, errRead
	}
	// A live fact requires verification even if the first proposal is confident.
	var value string
	var uncertain bool
	hook := func(ctx context.Context, e TokenEvent) (Decision, error) {
		if e.Copying {
			return Decision{}, nil
		}
		uncertain = e.Uncertain
		rows, err := a.Database.Query(ctx, db, stateQuery, map[string]any{"name": match[1]})
		if err != nil {
			return Decision{}, err
		}
		if len(rows) != 1 {
			return Decision{}, errRead
		}
		value, _ = rows[0]["value"].(string)
		if value == "" {
			return Decision{}, errRead
		}
		return Decision{Quote: value}, nil
	}
	answer, err := p.GenerateWithHook(a.Context, q, h.GenerateParams{MaxTokens: 128}, hook)
	if err != nil {
		return nil, err
	}
	if answer != value || value == "" {
		return nil, errRead
	}
	return &h.ActionResult{Success: true, Message: answer, Data: map[string]any{"plan": plan, "uncertain": uncertain}}, nil
}
