package saga

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"math"
	"regexp"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

const directoryTool = "heimdall_saga_directory"
const noEvidence = "I could not verify that from the directory."
const askField = "I'm not sure which directory information you want. Do you mean the manager or the office?"

// Generate one constrained field token before any read. Only masked subjects
// reach the planning sequence. A disagreement can veto but never expand
// the learned selector's authority or change a bound subject.
func (m *model) planField(ctx context.Context, masked, plan string) (string, error) {
	if plan == "abstain" {
		return plan, nil
	}
	s := sequence{m: m}
	x, err := s.prefill(ctx, "Directory question: "+masked+"\nRequested field (manager or office):", 1)
	if err != nil {
		return "", err
	}
	logits, err := m.project("lm_head", x)
	if err != nil {
		return "", err
	}
	score := func(label string) (float32, error) {
		ids, e := m.tok.encode(label)
		if e != nil || len(ids) != 2 {
			return 0, errRound
		}
		return logits[ids[1]], nil
	}
	boss, err := score("manager")
	if err != nil {
		return "", err
	}
	site, err := score("office")
	if err != nil {
		return "", err
	}
	wantSite := plan == "office" || plan == "mgrsite" || plan == "samesite"
	if (wantSite && site > boss) || (!wantSite && boss > site) {
		return plan, nil
	}
	return "clarify", nil
}

var quotedSubject = regexp.MustCompile(`"([A-Za-z][A-Za-z0-9_-]{0,62})"`)
var directoryValue = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,62}$`)
var siteCue = regexp.MustCompile(`(?i)\b(office|location|site|city|based|where|located)\b`)
var bossCue = regexp.MustCompile(`(?i)\b(manager|supervisor|boss|manages|managed|reports?|oversees|above)\b`)
var eitherField = regexp.MustCompile(`(?i)\b(or|either)\b`)

func needsField(masked string) bool {
	return eitherField.MatchString(masked) && siteCue.MatchString(masked) && bossCue.MatchString(masked)
}

// A chained lookup uses the manager as an intermediate subject. Distinguish
// that role from a request to choose between two alternative fields.
func fieldConfirmed(masked, plan string) bool {
	site, boss := siteCue.MatchString(masked), bossCue.MatchString(masked)
	if needsField(masked) {
		return false
	}
	switch plan {
	case "mgrsite":
		return site && boss
	case "office", "samesite":
		return site && !boss
	case "manager", "sameboss", "skip":
		return boss && !site
	}
	return false
}

// A direct choice is a new user instruction, scoped to exactly one subject
// and an immediately preceding clarification. Never reuse prior facts.
func fieldFollowup(msg []h.ToolRoundMessage) (string, []h.ToolRoundMessage, bool) {
	i := len(msg) - 1
	for i >= 0 && msg[i].Role != "user" {
		i--
	}
	if i < 2 || msg[i-1].Role != "assistant" || strings.TrimSpace(msg[i-1].Content) != askField || msg[i-2].Role != "user" {
		return "", nil, false
	}
	q, ok := strings.CutPrefix(msg[i-2].Content, "Directory: ")
	if !ok || len(q) > 512 || advisory.MatchString(q) || strings.Count(q, `"`) != 2 {
		return "", nil, false
	}
	name := quotedSubject.FindString(q)
	if name == "" {
		return "", nil, false
	}
	switch strings.ToLower(strings.TrimSpace(msg[i].Content)) {
	case "office":
		return "Which office is " + name + " in?", msg[i+1:], true
	case "manager":
		return "Who manages " + name + "?", msg[i+1:], true
	}
	return "", nil, false
}

func loadConsult(path string) (*head, error) {
	d, err := readArrays(path, 1<<20)
	if err != nil {
		return nil, err
	}
	p := &head{unicodeStrings(d["names"], 8), floats(d["center"]), d["weights"]}
	if len(d["base"]) != 256 || unicodeStrings(d["base"], 64)[0] != backbone || strings.Join(p.names, ",") != "abstain,manager,mgrsite,office,sameboss,samesite,skip" || len(d["center"]) != 4*width || len(p.weights) != width*7 {
		return nil, errRound
	}
	for _, b := range p.weights {
		if b != 0 && b != 1 && b != 255 {
			return nil, errRound
		}
	}
	for _, v := range p.center {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, errRound
		}
	}
	return p, nil
}

// Only an explicit directory request or a refresh of one can enter this path.
func consultRequest(msg []h.ToolRoundMessage) (string, []h.ToolRoundMessage, bool) {
	const prefix = "Directory: "
	for i := len(msg) - 1; i >= 0; i-- {
		if msg[i].Role != "user" {
			continue
		}
		q := msg[i].Content
		if refreshQuestion.MatchString(q) {
			for j := i - 1; j >= 0; j-- {
				if msg[j].Role == "user" {
					q = msg[j].Content
					break
				}
			}
		}
		text, ok := strings.CutPrefix(q, prefix)
		return text, msg[i+1:], ok
	}
	return "", nil, false
}

// The model chooses a bounded plan. Each round binds a single parameterized
// read; a chained subject is obtained only from a correlated tool response.
func (p *Plugin) consultTurn(ctx context.Context, q string, rounds []h.ToolRoundMessage, tools []h.MCPTool) (string, []h.ParsedToolCall, error) {
	if len(q) > 512 || len(rounds) > 4 || len(rounds)%2 != 0 {
		return "", nil, errRound
	}
	matches := quotedSubject.FindAllStringSubmatch(q, 3)
	if len(matches) == 0 || len(matches) > 2 || strings.Count(q, `"`) != 2*len(matches) || advisory.MatchString(q) {
		return noEvidence, nil, nil
	}
	idx := 0
	masked := quotedSubject.ReplaceAllStringFunc(q, func(string) string { idx++; return []string{"X", "Y"}[idx-1] })
	if p.planDirectory && needsField(masked) {
		return askField, nil, nil
	}
	c, release, err := p.acquire(ctx)
	if err != nil {
		return "", nil, err
	}
	// Reuse a deterministic classifier result only within the tool loop.
	// A fresh user request (even a refresh) runs inference again. A miss,
	// e.g. due to an interleaved request, simply recomputes the plan.
	key := sha256.Sum256([]byte(masked))
	plan := p.lastPlan
	if len(rounds) == 0 || plan == "" || key != p.lastTemplate {
		plan, err = p.model.pooledAction(c, masked, *p.consult)
		if err == nil && p.planDirectory {
			checked, e := p.model.planField(c, masked, plan)
			err = e
			if checked != "clarify" || !fieldConfirmed(masked, plan) {
				plan = checked
			}
		}
		if err == nil {
			p.lastTemplate, p.lastPlan = key, plan
		}
	}
	if err == nil {
		err = c.Err()
	}
	release()
	if err != nil {
		return "", nil, err
	}
	compare := plan == "sameboss" || plan == "samesite"
	if plan == "clarify" {
		return askField, nil, nil
	}
	if plan == "abstain" || compare != (len(matches) == 2) {
		return noEvidence, nil, nil
	}
	subject, field := matches[0][1], "manager"
	if plan == "office" || plan == "samesite" {
		field = "office"
	}
	var first, previousID string
	for i := 0; i < len(rounds); i += 2 {
		a, b := rounds[i], rounds[i+1]
		if a.Role != "assistant" || len(a.ToolCalls) != 1 || b.Role != "tool" {
			return "", nil, errRound
		}
		call := a.ToolCalls[0]
		var args map[string]string
		if call.Name != directoryTool || call.Id == "" || call.Id == previousID || b.ToolCallID != call.Id || json.Unmarshal([]byte(call.Arguments), &args) != nil || len(args) != 2 || args["subject"] != subject || args["field"] != field {
			return "", nil, errRound
		}
		previousID = call.Id
		var result h.ActionResult
		if json.Unmarshal([]byte(b.Content), &result) != nil || !result.Success || !directoryValue.MatchString(result.Message) {
			return noEvidence, nil, nil
		}
		value := result.Message
		if i == 2 || plan == "manager" || plan == "office" {
			if i+2 != len(rounds) {
				return "", nil, errRound
			}
			if compare {
				if first == value {
					return "yes", nil, nil
				}
				return "no", nil, nil
			}
			return value, nil, nil
		}
		first = value
		if compare {
			subject = matches[1][1]
		} else {
			subject = value
		}
		if plan == "mgrsite" {
			field = "office"
		}
	}
	for _, tool := range tools {
		if tool.Name == directoryTool {
			args, err := json.Marshal(map[string]string{"subject": subject, "field": field})
			if err != nil {
				return "", nil, err
			}
			return "", []h.ParsedToolCall{{Id: rand.Text(), Name: directoryTool, Arguments: string(args)}}, nil
		}
	}
	return "", nil, errRead
}

func (p *Plugin) directory(a h.ActionContext) (*h.ActionResult, error) {
	subject, _ := a.Params["subject"].(string)
	field, _ := a.Params["field"].(string)
	if p.Status() != h.StatusRunning || p.consult == nil || a.Database == nil || a.DatabaseAccessMode == nil || a.ResolvedAccess == nil || len(a.Params) != 2 || !directoryValue.MatchString(subject) || (field != "manager" && field != "office") {
		return nil, errRead
	}
	db, err := a.Database.ResolveDatabase(p.readingDatabase)
	if err != nil || db == "" {
		return nil, errRead
	}
	ok, read := auth.ResolveDatabaseReadAccess(a.DatabaseAccessMode, a.ResolvedAccess, db)
	if !ok || !read {
		return nil, errRead
	}
	rows, err := a.Database.Query(a.Context, db, "MATCH (n:DirectoryFact {subject:$subject, field:$field}) RETURN n.value AS value LIMIT 2", map[string]any{"subject": subject, "field": field})
	if err != nil || len(rows) != 1 {
		return nil, errRead
	}
	value, _ := rows[0]["value"].(string)
	if !directoryValue.MatchString(value) {
		return nil, errRead
	}
	return &h.ActionResult{Success: true, Message: value}, nil
}
