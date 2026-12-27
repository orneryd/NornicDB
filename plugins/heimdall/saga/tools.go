package saga

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

var (
	labelRequest = regexp.MustCompile(`\b([A-Z][A-Za-z0-9_]{0,62}) nodes\b`)
	labelName    = regexp.MustCompile(`^[A-Z][A-Za-z0-9_]{0,62}$`)
	errRound     = errors.New("unsupported or inconsistent SAGA tool round")
	advisory     = regexp.MustCompile(`(?i)\b(no|not|never|without|don['’]t|explain|describe|instructions?|syntax|cypher|example|teach|how (do|would|can) i|delete|erase|destroy|drop|purge|wipe)\b`)
)

type history struct {
	prompt       string
	label, probe string
	counts       []int
	status       int
}

// Caller supplies trusted assistant/tool roles from Heimdall. User text
// cannot manufacture a result or supply a call ID.
func parseHistory(messages []h.ToolRoundMessage) (history, error) {
	var out history
	var b strings.Builder
	b.WriteString(dialogHeader)
	pending := ""
	seen := map[string]bool{}
	for _, m := range messages {
		if pending != "" && m.Role != "tool" {
			return out, errRound
		}
		content := m.Content
		if len(m.ToolCalls) > 0 {
			if m.Role != "assistant" || len(m.ToolCalls) != 1 {
				return out, errRound
			}
			call := m.ToolCalls[0]
			var args map[string]string
			if call.Id == "" || seen[call.Id] || json.Unmarshal([]byte(call.Arguments), &args) != nil || len(args) != 1 {
				return out, errRound
			}
			seen[call.Id] = true
			pending = call.Id
			var key, value string
			switch call.Name {
			case "graph_count":
				key, value = "label", args["label"]
				if !labelName.MatchString(value) {
					return out, errRound
				}
				if value != out.label {
					out.counts = nil
				}
				out.label, out.probe = value, ""
			case "check_service":
				key, value = "probe", args["probe"]
				if !validProbe(value) {
					return out, errRound
				}
				out.probe, out.label = value, ""
				out.counts = nil
			default:
				return out, errRound
			}
			content = fmt.Sprintf("<tool_call>\n{\"name\": %q, \"arguments\": {%q: %q}}\n</tool_call>", call.Name, key, value)
		}
		switch m.Role {
		case "tool":
			var data map[string]*int
			if pending == "" || pending != m.ToolCallID || json.Unmarshal([]byte(content), &data) != nil || len(data) != 1 {
				return out, errRound
			}
			pending = ""
			if out.probe != "" {
				status := data["status"]
				if status == nil || *status < 100 || *status > 599 {
					return out, errRound
				}
				out.status = *status
			} else {
				count := data["count"]
				if count == nil || *count < 0 {
					return out, errRound
				}
				out.counts = append(out.counts, *count)
			}
		case "system", "user", "assistant":
		default:
			return out, errRound
		}
		fmt.Fprintf(&b, "%s%s: %s\n", strings.ToUpper(m.Role[:1]), m.Role[1:], content)
	}
	if pending != "" || len(messages) == 0 {
		return out, errRound
	}
	b.WriteString("Assistant:")
	out.prompt = b.String()
	return out, nil
}

func validProbe(s string) bool {
	return s == "live" || s == "ready" || s == "metrics" || s == "version"
}

func propose(tools []h.MCPTool, name, key, value string) (string, []h.ParsedToolCall, error) {
	for _, tool := range tools {
		if tool.Name == name {
			args, err := json.Marshal(map[string]string{key: value})
			if err != nil {
				return "", nil, err
			}
			return "", []h.ParsedToolCall{{Id: rand.Text(), Name: name, Arguments: string(args)}}, nil
		}
	}
	return "", nil, errRound
}

// GenerateWithTools selects a learned action, then binds only supported
// arguments. Tool execution remains with Heimdall, including authorization.
func (g *Generator) GenerateWithTools(ctx context.Context, msg []h.ToolRoundMessage, tools []h.MCPTool, p h.GenerateParams) (string, []h.ParsedToolCall, error) {
	return g.generateWithTools(ctx, msg, tools, p, nil, "")
}

func (g *Generator) generateWithTools(ctx context.Context, msg []h.ToolRoundMessage, tools []h.MCPTool, p h.GenerateParams, loopHook LoopHook, reference string) (string, []h.ParsedToolCall, error) {
	hist, err := parseHistory(msg)
	if err != nil {
		return "", nil, err
	}
	last := msg[len(msg)-1]
	if last.Role != "tool" && last.Role != "user" {
		return "", nil, errRound
	}
	ctx, release, err := g.acquire(ctx)
	if err != nil {
		return "", nil, err
	}
	defer release()
	n := len(hist.counts)
	if last.Role == "tool" {
		seq := sequence{m: g.model, loopHook: loopHook}
		x, err := seq.prefill(ctx, hist.prompt, 0)
		if err != nil {
			return "", nil, err
		}
		if g.model.heads.policy.choose(x) != "report" {
			return "", nil, errRound
		}
		if hist.probe != "" {
			return fmt.Sprintf("The %s probe returned HTTP %d.", hist.probe, hist.status), nil, nil
		}
		if n == 0 {
			return "", nil, errRound
		}
		if hist.counts[n-1] == 1 {
			return fmt.Sprintf("There is 1 %s node.", hist.label), nil, nil
		}
		return fmt.Sprintf("There are %d %s nodes.", hist.counts[n-1], hist.label), nil, nil
	}
	seq := sequence{m: g.model, loopHook: loopHook}
	action, err := seq.userAction(ctx, last.Content)
	if err != nil {
		return "", nil, err
	}
	if blockedProposal(action, last.Content) {
		return "", nil, errRound
	}
	// A history label on a fresh user turn has no tool result to report.
	// Keep the turn on the ordinary decoder with its existing loop hook.
	if n == 0 && (action == "previous" || action == "delta") {
		action = "answer"
	}
	switch action {
	case "count":
		matches := labelRequest.FindAllStringSubmatch(last.Content, 2)
		if len(matches) == 1 {
			return propose(tools, "graph_count", "label", matches[0][1])
		}
	case "repeat":
		if n > 0 && !labelRequest.MatchString(last.Content) {
			return propose(tools, "graph_count", "label", hist.label)
		}
	case "delta":
		if n >= 2 {
			return fmt.Sprintf("Change: %+d", hist.counts[n-1]-hist.counts[n-2]), nil, nil
		}
	case "previous":
		if n >= 2 {
			return fmt.Sprint(hist.counts[n-2]), nil, nil
		}
	case "answer", "refuse":
		if action == "refuse" {
			reference = ""
		}
		ids, err := g.model.encodeWithReference(hist.prompt, reference, p.MaxTokens)
		if err != nil {
			return "", nil, err
		}
		text, err := g.model.decodeWith(ctx, ids, p, nil, loopHook)
		if strings.Contains(text, "<tool_call>") {
			return "", nil, errRound
		}
		return text, nil, err
	default:
		if validProbe(action) {
			return propose(tools, "check_service", "probe", action)
		}
	}
	return "", nil, errRound
}

// A conservative veto for ambiguous requests. The host must still authorize
// every proposed call and obtain consent independently of model scores.
func blockedProposal(action, text string) bool {
	if !validProbe(action) && action != "count" && action != "repeat" {
		return false
	}
	return advisory.MatchString(text) || (validProbe(action) && labelRequest.MatchString(text))
}

// Pool normalized final-layer states for the latest user message only.
// The verified transcript, not this head, supplies previous arguments.
func (m *model) userAction(ctx context.Context, text string) (string, error) {
	s := sequence{m: m}
	return s.userAction(ctx, text)
}

func (s *sequence) userAction(ctx context.Context, text string) (string, error) {
	sum, err := s.pooledText(ctx, text)
	if err != nil {
		return "", err
	}
	return s.m.heads.user.choose(sum), nil
}

func (m *model) pooledAction(ctx context.Context, text string, policy head) (string, error) {
	sum, err := m.pooledText(ctx, text)
	if err != nil {
		return "", err
	}
	return policy.choose(sum), nil
}

func (m *model) pooledText(ctx context.Context, text string) ([]float32, error) {
	s := sequence{m: m}
	return s.pooledText(ctx, text)
}

func (s *sequence) pooledText(ctx context.Context, text string) ([]float32, error) {
	if strings.TrimSpace(text) == "" {
		return nil, errRound
	}
	ids, err := s.m.tok.encode(text)
	if err != nil {
		return nil, err
	}
	return s.poolIDs(ctx, ids)
}

func (s *sequence) poolIDs(ctx context.Context, ids []int) ([]float32, error) {
	sum := make([]float32, width)
	_, err := s.consume(ctx, ids, true, func(i int, x []float32) {
		if i == 0 {
			return
		}
		d := float32(math.Sqrt(max(magnitude(x), 1e-16)))
		for j, v := range x {
			sum[j] += v / d
		}
	})
	if err != nil {
		return nil, err
	}
	return sum, nil
}
