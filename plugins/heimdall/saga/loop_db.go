package saga

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

// The configured loop query is operator-supplied and never derived from
// model output or user text. Restrict it to one read-only MATCH statement so
// a configuration mistake cannot turn an unknown-token lookup into a write.
var loopReadWrite = regexp.MustCompile(`(?i)\b(CREATE|MERGE|DELETE|DETACH|SET|REMOVE|DROP|CALL|LOAD|FOREACH|ALTER|COPY|GRANT|REVOKE|UNION)\b`)

func validLoopQuery(q string) bool {
	q = strings.TrimSpace(q)
	return len(q) > 0 && len(q) <= 1024 && !strings.ContainsAny(q, ";\x00") &&
		len(q) >= 6 && strings.EqualFold(q[:6], "MATCH ") &&
		strings.Contains(strings.ToUpper(q), " RETURN ") && !loopReadWrite.MatchString(q)
}

// truncateLoopText bounds a UTF-8 string by bytes without splitting a rune.
func truncateLoopText(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// loopLookup builds a request-scoped, authorization-checked database hook.
// The lookup is repeated only for unknown/untrained tokens inside a recurrent
// pass. The principal comes from the request context; absent or denied
// access fails closed when the hook is called.
func (p *Plugin) loopLookup(ctx context.Context, text string) (LoopHook, error) {
	if p.loopDB == nil || p.loopQuery == "" {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !utf8.ValidString(text) {
		return nil, errors.New("invalid SAGA loop lookup text")
	}
	text = truncateLoopText(text, maxLoopKnowledgeBytes)
	return func(ctx context.Context, e LoopEvent) (LoopDecision, error) {
		mode := h.DatabaseAccessModeFromContext(ctx)
		resolveAccess := h.ResolvedAccessResolverFromContext(ctx)
		if mode == nil || resolveAccess == nil || p.loopDB == nil {
			return LoopDecision{}, errRead
		}
		db, err := p.loopDB.ResolveDatabase(p.loopDatabase)
		if err != nil || db == "" {
			return LoopDecision{}, errRead
		}
		allow := func() bool {
			see, read := auth.ResolveDatabaseReadAccess(mode, resolveAccess, db)
			return see && read
		}
		if !allow() {
			return LoopDecision{}, errRead
		}
		piece := truncateLoopText(e.Piece, 64)
		rows, err := p.loopDB.Query(ctx, db, p.loopQuery, map[string]any{"text": text, "piece": piece})
		if err != nil {
			return LoopDecision{}, err
		}
		if !allow() {
			return LoopDecision{}, errRead
		}
		var values []string
		seen := map[string]bool{}
		total := 0
		for _, row := range rows {
			if len(values) >= 4 {
				break
			}
			v, ok := row["value"].(string)
			if !ok || v == "" || !utf8.ValidString(v) {
				continue
			}
			v = strings.TrimSpace(v)
			if v == "" || seen[v] {
				continue
			}
			if total+len(v)+2 > maxLoopKnowledgeBytes {
				return LoopDecision{}, errors.New("oversized SAGA loop lookup result")
			}
			seen[v] = true
			values = append(values, v)
			total += len(v) + 2
		}
		if len(values) == 0 {
			return LoopDecision{}, nil
		}
		return LoopDecision{Knowledge: strings.Join(values, "; ")}, nil
	}, nil
}

// latestUserText returns the latest user message from a trusted Heimdall
// transcript, bounded for a fixed query parameter.
func latestUserText(msg []h.ToolRoundMessage) string {
	for i := len(msg) - 1; i >= 0; i-- {
		if msg[i].Role == "user" {
			s := strings.TrimSpace(msg[i].Content)
			if !utf8.ValidString(s) {
				return ""
			}
			return truncateLoopText(s, maxLoopKnowledgeBytes)
		}
	}
	return ""
}

func (p *Plugin) generateWithLoopDatabase(ctx context.Context, msg []h.ToolRoundMessage, tools []h.MCPTool, params h.GenerateParams) (string, []h.ParsedToolCall, error) {
	hook, err := p.loopLookup(ctx, latestUserText(msg))
	if err != nil {
		return "", nil, err
	}
	var reference string
	if len(msg) > 0 && msg[len(msg)-1].Role == "user" {
		match, err := p.glossary.lookup(ctx, msg[len(msg)-1].Content)
		if err != nil {
			return "", nil, err
		}
		if match.definition != "" {
			return match.definition, nil, nil
		}
		reference = match.reference
	}
	return p.Generator.generateWithTools(ctx, msg, tools, params, hook, reference)
}
