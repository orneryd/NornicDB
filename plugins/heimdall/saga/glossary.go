package saga

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"unicode"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

const glossaryFields = `
RETURN entry.id AS id, entry.name AS name, entry.definition AS definition,
       entry.source AS source, entry.scope AS scope, entry.terms AS terms
LIMIT 65`

const glossaryQuery = `
MATCH (entry:SagaGlossaryEntry)
WHERE entry.version = 1 AND any(term IN entry.terms WHERE term IN $terms)` + glossaryFields

const glossaryTypoQuery = `
MATCH (entry:SagaGlossaryEntry)
WHERE entry.version = 1 AND any(gram IN entry.trigrams WHERE gram IN $grams)` + glossaryFields

type glossaryIndex struct {
	router   h.DatabaseRouter
	database string
}

type glossaryMatch struct {
	reference  string
	definition string
}

var glossaryDefinitionRequest = regexp.MustCompile(`(?i)^\s*(?:what is (.+?)|what does (.+?) mean|define (.+?))[?!.]?\s*$`)

func glossaryKey(text string) string {
	return strings.Join(strings.FieldsFunc(strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}), " ")
}

func glossaryRequestedTerm(question string) string {
	if len(question) > 1024 {
		return ""
	}
	match := glossaryDefinitionRequest.FindStringSubmatch(question)
	if match == nil {
		return ""
	}
	if match[1] != "" {
		return glossaryKey(match[1])
	}
	return glossaryKey(match[2] + match[3])
}

func (m *model) encodeWithReference(prompt, reference string, maxTokens int) ([]int, error) {
	if reference != "" {
		ids, err := m.tok.encode(reference + prompt)
		if err != nil || len(ids) <= contextSize-maxTokens {
			return ids, err
		}
	}
	return m.tok.encode(prompt)
}

// glossaryTerms matches the ingest normalization: Unicode letters and decimal
// digits, with ASCII case folding and other characters treated as separators.
func glossaryTerms(text string) []string {
	words := strings.Fields(glossaryKey(truncateLoopText(text, 1024)))
	terms := make([]string, 0, len(words))
	for start := range words {
		for end := start + 1; end <= len(words) && end <= start+6; end++ {
			term := strings.Join(words[start:end], " ")
			if len(term) <= 96 {
				terms = append(terms, term)
			}
		}
	}
	return terms
}

func (g glossaryIndex) lookup(ctx context.Context, question string) (glossaryMatch, error) {
	var result glossaryMatch
	if g.router == nil || question == "" {
		return result, nil
	}
	mode := h.DatabaseAccessModeFromContext(ctx)
	resolveAccess := h.ResolvedAccessResolverFromContext(ctx)
	if mode == nil || resolveAccess == nil {
		return result, nil
	}
	db, err := g.router.ResolveDatabase(g.database)
	if err != nil {
		return result, err
	}
	allow := func() bool {
		see, read := auth.ResolveDatabaseReadAccess(mode, resolveAccess, db)
		return see && read
	}
	if db == "" || !allow() {
		return result, nil
	}
	requested := glossaryRequestedTerm(question)
	terms := glossaryTerms(question)
	if len(terms) == 0 {
		return result, nil
	}
	// Only the explicit Define command is glossary-only. Preserve ordinary
	// generation on misses for conversational questions such as “What is …?”.
	command := requested != "" && strings.HasPrefix(strings.ToLower(strings.TrimSpace(question)), "define ")
	if command {
		result.definition = "I found no definition for that term in the glossary."
	}
	rows, err := g.router.Query(ctx, db, glossaryQuery, map[string]any{"terms": terms})
	if err != nil {
		return result, err
	}
	if !allow() {
		return glossaryMatch{}, nil
	}
	if len(rows) >= 65 {
		return glossaryUnresolved(command), nil
	}
	typo := ""
	if len(rows) == 0 {
		typo = glossaryTypoTarget(requested)
		if typo == "" {
			return result, nil
		}
		runes := []rune(typo)
		grams := make([]string, 0, len(runes)-2)
		for i := 2; i < len(runes); i++ {
			grams = append(grams, string(runes[i-2:i+1]))
		}
		rows, err = g.router.Query(ctx, db, glossaryTypoQuery, map[string]any{"grams": grams})
		if err != nil {
			return result, err
		}
		if !allow() {
			return glossaryMatch{}, nil
		}
		if len(rows) >= 65 {
			return glossaryUnresolved(command), nil
		}
	}
	matches := make(map[string]bool, len(terms))
	for _, term := range terms {
		matches[term] = true
	}
	var best map[string]any
	bestTerm := ""
	score, ambiguous := 0, false
	for _, row := range rows {
		rowTerm := ""
		consider := func(term string) {
			if typo != "" {
				if glossaryNear(typo, term) {
					rowTerm = term
				}
				return
			}
			if matches[term] && len(term) > len(rowTerm) {
				rowTerm = term
			}
		}
		switch aliases := row["terms"].(type) {
		case []string:
			for _, term := range aliases {
				consider(term)
			}
		case []any:
			for _, alias := range aliases {
				if term, ok := alias.(string); ok {
					consider(term)
				}
			}
		}
		if typo != "" && rowTerm != "" && best != nil {
			return glossaryMatch{definition: "Several glossary entries are close. Please clarify the term."}, nil
		}
		if len(rowTerm) > score {
			best, bestTerm, score, ambiguous = row, rowTerm, len(rowTerm), false
		} else if rowTerm != "" && len(rowTerm) == score {
			ambiguous = true
		}
	}
	if ambiguous {
		return glossaryUnresolved(command), nil
	}
	if best == nil {
		return result, nil
	}
	record := make(map[string]string, 5)
	for _, field := range []struct {
		name  string
		limit int
	}{{"id", 96}, {"name", 96}, {"definition", 256}, {"source", 192}, {"scope", 96}} {
		value, ok := best[field.name].(string)
		if !ok || value == "" || len(value) > field.limit || strings.ContainsAny(value, "\r\n\x00") {
			return glossaryUnresolved(command), nil
		}
		record[field.name] = value
	}
	// Require the whole object of an explicit definition question to
	// match. “What is the cost of a V-latch?” still goes to generation.
	if typo != "" {
		result.definition = "If you mean " + record["name"] + ": " + record["definition"]
		return result, nil
	}
	if requested == bestTerm || requested == "a "+bestTerm ||
		requested == "an "+bestTerm || requested == "the "+bestTerm {
		result.definition = record["definition"]
		return result, nil
	}
	if command {
		return result, nil
	}
	// JSON keeps the database text in one data record rather than adding
	// transcript lines or altering the original user's tool-routing input.
	data, err := json.Marshal(map[string]string{
		"term": record["name"], "definition": record["definition"], "scope": record["scope"],
	})
	if err != nil {
		return result, err
	}
	result.reference = "Glossary reference: " + string(data) + "\n"
	return result, nil
}

func glossaryUnresolved(command bool) glossaryMatch {
	if command {
		return glossaryMatch{definition: "I couldn't resolve a unique glossary entry. Please clarify the term."}
	}
	return glossaryMatch{}
}
