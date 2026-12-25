package saga

import (
	"crypto/rand"
	"encoding/json"
	"regexp"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

const lookupTool = "heimdall_saga_lookup"
const askPrefix = "I'm not sure which meaning you intend. Do you mean "
const missingFact = "I couldn't verify that from the available records."
const conflictFact = "The records disagree. I can't verify a single answer."
const lookupSyntax = `Please give the subject in quotes, for example: Lookup: "Mercury".`

var lookupSyntaxRE = regexp.MustCompile(`^Lookup: "([A-Za-z0-9][A-Za-z0-9 _-]{0,62})"(?: (.{1,256}))?$`)
var optionLabel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 ,.'()/-]{0,95}$`)
var factValue = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 ,.'()/:_%+-]{0,255}$`)

// Follow-ups are scoped to a contiguous clarification exchange. Neither
// the answer nor the option list is accepted from the transcript.
func lookupRequest(msg []h.ToolRoundMessage) (string, string, []h.ToolRoundMessage, bool) {
	i := len(msg) - 1
	for i >= 0 && msg[i].Role != "user" {
		i--
	}
	if i < 0 {
		return "", "", nil, false
	}
	rounds := msg[i+1:]
	q := strings.TrimSpace(msg[i].Content)
	if strings.HasPrefix(q, "Lookup:") {
		m := lookupSyntaxRE.FindStringSubmatch(q)
		if m == nil {
			return "", "", rounds, true
		}
		return m[1], strings.TrimSpace(m[2]), rounds, true
	}
	if len(q) > 256 || strings.ContainsAny(q, "\":\n") || strings.HasSuffix(q, "?") {
		return "", "", nil, false
	}
	for i >= 2 && msg[i-1].Role == "assistant" && strings.HasPrefix(msg[i-1].Content, askPrefix) && msg[i-2].Role == "user" {
		i -= 2
		if m := lookupSyntaxRE.FindStringSubmatch(strings.TrimSpace(msg[i].Content)); m != nil {
			return m[1], q, rounds, true
		}
	}
	return "", "", nil, false
}

func lookupTurn(subject, detail string, rounds []h.ToolRoundMessage, tools []h.MCPTool) (string, []h.ParsedToolCall, error) {
	if subject == "" {
		return lookupSyntax, nil, nil
	}
	if len(rounds) == 0 {
		for _, t := range tools {
			if t.Name == lookupTool {
				args, e := json.Marshal(map[string]string{"subject": subject, "detail": detail})
				if e != nil {
					return "", nil, e
				}
				return "", []h.ParsedToolCall{{Id: rand.Text(), Name: lookupTool, Arguments: string(args)}}, nil
			}
		}
		return "", nil, errRead
	}
	if len(rounds) != 2 || rounds[0].Role != "assistant" || len(rounds[0].ToolCalls) != 1 || rounds[1].Role != "tool" {
		return "", nil, errRound
	}
	call := rounds[0].ToolCalls[0]
	var params map[string]string
	var result h.ActionResult
	if call.Name != lookupTool || call.Id == "" || call.Id != rounds[1].ToolCallID || json.Unmarshal([]byte(call.Arguments), &params) != nil || len(params) != 2 || params["subject"] != subject || params["detail"] != detail {
		return "", nil, errRound
	}
	if _, ok := params["detail"]; !ok {
		return "", nil, errRound
	}
	if json.Unmarshal([]byte(rounds[1].Content), &result) != nil || !result.Success || result.Message == "" {
		return missingFact, nil, nil
	}
	return result.Message, nil, nil
}

func (p *Plugin) lookup(a h.ActionContext) (*h.ActionResult, error) {
	subject, _ := a.Params["subject"].(string)
	detail, ok := a.Params["detail"].(string)
	if p.Status() != h.StatusRunning || p.clarify == nil || a.Database == nil || a.DatabaseAccessMode == nil || a.ResolvedAccess == nil || !ok || len(a.Params) != 2 || len(detail) > 256 || !optionLabel.MatchString(subject) {
		return nil, errRead
	}
	db, err := a.Database.ResolveDatabase(p.readingDatabase)
	if err != nil || db == "" {
		return nil, errRead
	}
	allow := func() bool {
		see, read := auth.ResolveDatabaseReadAccess(a.DatabaseAccessMode, a.ResolvedAccess, db)
		return see && read
	}
	if !allow() {
		return nil, errRead
	}
	reply := func(msg string) (*h.ActionResult, error) { return &h.ActionResult{Success: true, Message: msg}, nil }
	rows, err := a.Database.Query(a.Context, db, "MATCH (n:SagaFact {subject:$subject}) RETURN DISTINCT n.option AS choice LIMIT 9", map[string]any{"subject": subject})
	if err != nil {
		return nil, errRead
	}
	if len(rows) == 0 {
		return reply(missingFact)
	}
	if len(rows) > 8 {
		return reply("There are too many matches. Please narrow the subject before I look it up.")
	}
	options := make([]string, 0, len(rows))
	for _, row := range rows {
		s, _ := row["choice"].(string)
		if !optionLabel.MatchString(s) || strings.TrimSpace(s) != s {
			return reply(missingFact)
		}
		for _, prior := range options {
			if strings.EqualFold(s, prior) {
				return reply(conflictFact)
			}
		}
		options = append(options, s)
	}
	slices.Sort(options)
	idx := -1
	if detail == "" && len(options) == 1 {
		idx = 0
	}
	if detail != "" {
		idx, err = p.rankChoice(a.Context, detail, options)
		if err != nil {
			return nil, err
		}
	}
	if !allow() {
		return nil, errRead
	}
	if idx < 0 {
		if len(options) == 1 {
			return reply("I couldn't match that detail. The only available option is " + options[0] + ".")
		}
		return reply(askPrefix + strings.Join(options[:len(options)-1], ", ") + " or " + options[len(options)-1] + "?")
	}
	values, err := a.Database.Query(a.Context, db, "MATCH (n:SagaFact {subject:$subject, option:$choice}) RETURN DISTINCT n.value AS answer LIMIT 2", map[string]any{"subject": subject, "choice": options[idx]})
	if err != nil || !allow() {
		return nil, errRead
	}
	if len(values) == 0 {
		return reply(missingFact)
	}
	if len(values) != 1 {
		return reply(conflictFact)
	}
	value, _ := values[0]["answer"].(string)
	if !factValue.MatchString(value) {
		return reply(missingFact)
	}
	return reply(options[idx] + ": " + value)
}
