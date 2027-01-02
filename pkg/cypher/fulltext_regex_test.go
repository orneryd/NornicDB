package cypher

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/stretchr/testify/require"
)

type fulltextRegexAnswers struct {
	Texts   map[string]string
	Answers [][2]any // question, keys of the texts Neo4j 5.26.30 finds; nil where it refuses
}

func readFulltextRegexAnswers(t *testing.T) (map[string]string, [][2]any) {
	raw, err := os.ReadFile("testdata/fulltext_regex_neo4j.json")
	require.NoError(t, err)
	var recorded fulltextRegexAnswers
	require.NoError(t, json.Unmarshal(raw, &recorded))
	require.Len(t, recorded.Answers, 125)
	return recorded.Texts, recorded.Answers
}

func fulltextRegexSource(t *testing.T, question string) string {
	for _, token := range ftTokenize(question) {
		if token.kind == tkRegex {
			return token.text
		}
	}
	t.Fatalf("no regular expression in %s", question)
	return ""
}

// Neo4j asks each word of a text, and the whole word has to match. Asked the same
// way, an expression matches the same words here.
func TestFulltextRegexAsNeo4j(t *testing.T) {
	texts, answers := readFulltextRegexAnswers(t)
	// Neo4j has no flags, groups with a name or a mark, names of classes and letters
	// given by an octal number, and lowers the names \S, \D and \W to \s, \d and \w.
	otherLanguage := regexp.MustCompile(`^(text:)?/(\(\?|\[\[:|\\[SDW1])`)
	// Of a range from a capital to a small letter or a sign Neo4j lowers the ends
	// only: [X-z] is [x-z] there. Here it has all letters it names, also _ and a to z.
	mixedRanges := []string{"/[A-z]ecipe/", "/[0-Z]ecipe/", "/[X-z]ecipe/", "/[Z-À]ecipe/"}
	// σ and ς are one letter to Go's (?i) and two to Neo4j: our answers.
	oneSigma := map[string][]any{
		"/[Α-Ω]δος/": {"g1", "g2", "g3"}, `/\ΟΔΟΣ/`: {"g1", "g2", "g3"}, "/οδο[^Σ]/": {}, "/οδο[^ς]/": {},
	}
	asked := 0
	for _, answer := range answers {
		question := answer[0].(string)
		if answer[1] == nil || otherLanguage.MatchString(question) || slices.Contains(mixedRanges, question) {
			continue
		}
		asked++
		t.Run(question, func(t *testing.T) {
			want := answer[1]
			if ours, differs := oneSigma[question]; differs {
				require.NotEqual(t, len(want.([]any)), len(ours), "Neo4j's answer is another")
				want = ours
			}
			re, err := compileFulltextRegex("^(?:" + fulltextRegexSource(t, question) + ")$")
			require.NoError(t, err)
			found := []any{}
			for key, text := range texts {
				words := strings.FieldsFunc(lowerFulltext(text), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' })
				if slices.ContainsFunc(words, re.MatchString) {
					found = append(found, key)
				}
			}
			require.ElementsMatch(t, want, found)
		})
	}
	require.Equal(t, 73, asked)
}

// What a form means here, where Neo4j refuses it, reads it otherwise or has two
// letters for our one. The expression may match a part of the text.
func TestFulltextRegexForms(t *testing.T) {
	texts, _ := readFulltextRegexAnswers(t)
	texts["s1"], texts["s2"], texts["s3"], texts["s4"], texts["d1"], texts["d2"] = "σοφια", "ΣΟΦΙΑ", "ποφια", "ςοφια", "Stadt", "ſtadt"
	const recipes = "r1 r2 r6 r7" // the texts with рецепт
	for source, want := range map[string]string{
		// An escaped letter, İ, and one letter for each fold group.
		`\Рецепт`: recipes, `\рец.*`: recipes, `[\Р]ецепт`: recipes, `\Р\ецепт`: recipes, `\Q\Рецепт\E`: "", `\QРЕ\E\ЦЕПТ`: recipes, "\\\u212Aelvin": "k1 k2",
		`İst.*`: "t1", `\İst`: "t1", `[İ]stanbul`: "t1", `[^İ]stanbul`: "t2", `[İ-ı]stanbul`: "t1 t2", `[^ -~]stanbul`: "t2", `\x{0130}st`: "",
		`οδος`: "g1 g2 g3", `ΟΔΟΣ`: "g1 g2 g3", `οδο[σ]`: "g1 g2 g3", `ΟΔΟ[Α-Ω]`: "g1 g2 g3", `ΟΔΟ[Α-Ϋά]`: "g1 g2 g3", `ΟΔΟ[^Α-Ω]`: "", `ΟΔΟ[ΣΤ]`: "g1 g2 g3", `ΟΔΟ[^ΣΤ]`: "",
		`stadt`: "d1 d2", `ſtadt`: "d1 d2", `STADT`: "d1 d2",
		// Ranges, numbers, quotes, names and flags.
		`[Ё-я]ецепт`: recipes, `[Ё-Я]ецепт`: recipes, `[^А-Я]ецепт`: "", `[Z-a]ecipe`: "en4", `[A-z]ecipe`: "en1 en2 en3 en4", `[0-Z]ecipe`: "en1 en2 en3 en5", `[X-z]ecipe`: "en1 en2 en3 en4", `[Z-À]ecipe`: "en1 en2 en3 en4",
		"[\u0100-\u0178]ves": "y1 y2", "[\u13A0-\u13FF]\u13A1": "c1 c2", `[Ⱥ-Ɏ]bc`: "a1 a2",
		`\x{0420}ецепт`: recipes, `\x{0440}ецепт`: recipes, `[\x{0410}-\x{042F}]ецепт`: recipes, `[^\x{0420}]ецепт`: "",
		`\x52ecipe`: "en1 en2", `\122ecipe`: "en1 en2", `[\x41-\x5A]ecipe`: "en1 en2 en3",
		`\QРецепт\E`: recipes, `Рец\QЕПТ\E`: recipes, `A\Q\C\EB`: "q1", `\QA\CB\E`: "q1",
		`[(?]*РЕЦЕ(ПТ|ПС)`: recipes, `[(?]*RECI(PE|PX)`: "en1 en2", `[(?A:]?РЕЦЕПТ`: recipes,
		`\p{Lu}ецепт`: recipes, `\P{Lu}ецепт`: "", `\pLецепт`: recipes, `\p{Lu}ecipe`: "en1 en2 en3", `[^\p{Lu}]ECIPE`: "en4 en5",
		`[[:upper:]]ecipe`: "en1 en2 en3", `[[:^upper:]]ecipe`: "en4 en5", `[[:alpha:]]ECIPE`: "en1 en2 en3", `\P{Cyrillic}ecipe`: "en1 en2 en3 en4 en5",
		`(?P<Name>Р)ецепт`: recipes, `(?i)РЕЦЕПТ`: recipes, `(?i:Р)ЕЦЕПТ`: recipes, `(?s)Р.*ПТ`: recipes, `(?-i)рецепт`: recipes, `(?-i)Рецепт`: "", `(?-i)Recipe`: "",
		`\Sецепт`: recipes, `\Decipe`: "en1 en2 en3 en4", `\Wecipe`: "", `\Ar.*`: "en1 en2",
		// Parts that the parser joins into one class.
		`([^a-z]|R)ecipe`: "en1 en2 en4 en5", `([^A-Z]|r)ecipe`: "en1 en2 en4 en5", `([^RX]|x)ecipe`: "en3 en4 en5", `([^Р]|р)ецепт`: recipes, `(σ|[^Σ])οφια`: "s1 s2 s3 s4", `(σ|[^σ])οφια`: "s1 s2 s3 s4", `[^Σ]οφια`: "s3",
		`[\WA-Z]ecipe`: "en1 en2 en3", `^(\W|[A-Z])ecipe`: "en1 en2 en3", `[\W\p{Lu}]ecipe`: "en1 en2 en3", `^[\P{L}А-Я]ецепт`: "r1 r2",
		`[^\x00-\x7F]elvin`: "", `[[:^ascii:]]elvin`: "", `[^\x00-\x7F]stanbul`: "t2",
	} {
		re, err := compileFulltextRegex(source)
		require.NoError(t, err, source)
		found := []string{}
		for key, text := range texts {
			if re.MatchString(lowerFulltext(text)) {
				found = append(found, key)
			}
		}
		require.ElementsMatch(t, strings.Fields(want), found, source)
	}
	for _, refused := range []string{`\Recipe`, `(?P<Имя>Р)`, `[Я-А]`, `(Р`, `[Ĭ-İ]`} {
		_, err := ParseFulltextQuery("/" + refused + "/")
		require.ErrorContains(t, err, "/"+refused+"/", "the message shows the expression as it was written")
	}
}

// TestFulltextRegexPromise: an expression finds a lowered text exactly when Go finds
// the text as it was written with the same expression under (?i), İ counting as i.
func TestFulltextRegexPromise(t *testing.T) {
	const escaped = "\uE000" // stands for the backslash before a letter outside ASCII
	random := rand.New(rand.NewPCG(1038, 3))
	pick := func(options ...string) string { return options[random.IntN(len(options))] }
	letters := []string{"Р", "р", "Σ", "σ", "ς", "I", "i", "İ", "ı", "K", "k", "\u212A", "S", "s", "ſ", "µ", "μ", "Ÿ", "ÿ", "ẞ", "ß", "Ⱥ", "ⱥ", "ǅ", "ǆ", "Ꭰ", "ꭰ", "1", "_", " "}
	letter := func() string { return letters[random.IntN(len(letters))] }
	spelled := func() string {
		plain := letter()
		r := []rune(plain)[0]
		switch {
		case r < 0x80:
			return pick(plain, fmt.Sprintf(`\x%02X`, r), fmt.Sprintf(`\%03o`, r))
		case r == 'İ': // its number is not among the promises
			return pick(plain, escaped+plain)
		}
		return pick(plain, plain, escaped+plain, fmt.Sprintf(`\x{%X}`, r))
	}
	class := func() string {
		source := "[" + pick("", "", "^")
		for range 1 + random.IntN(4) {
			source += pick(spelled(), spelled(), `\x00-\x7F`, `\x00-Я`, `\x00-k`, "А-Я", "Α-Ω", "a-z", "A-Z", "A-z", "H-J", "(?", `\W`, `\D`, `\S`, `\w`,
				`\P{L}`, `\p{Lu}`, `\P{Lu}`, `\pL`, `\P{Greek}`, "[:^ascii:]", "[:upper:]", "[:^upper:]", `\x{100}-\x{10FFFF}`)
		}
		return source + "]"
	}
	var write func(depth int) string
	write = func(depth int) string {
		kind := random.IntN(9)
		if depth == 0 {
			kind = random.IntN(5)
		}
		switch kind {
		case 0, 1:
			return class()
		case 2:
			return pick(`\W`, `\S`, `\D`, `\w`, `\P{Lu}`, `\p{Lu}`, `\pL`, ".")
		case 3:
			return `\Q` + letter() + pick("", `\`) + letter() + `\E`
		case 4:
			return spelled()
		case 5:
			return "(?:" + write(depth-1) + ")" + pick("?", "*", "+", "{2}", "{1,2}")
		case 6, 7:
			return "(" + write(depth-1) + "|" + write(depth-1) + pick("", "|"+write(depth-1)) + ")"
		default:
			return write(depth-1) + write(depth-1)
		}
	}
	texts := make([]string, 2000)
	for i := range texts {
		for range 1 + random.IntN(5) {
			texts[i] += letter()
		}
	}
	found := 0
	for range 800 {
		source := "^(?:" + write(3) + ")$"
		re, err := compileFulltextRegex(strings.ReplaceAll(source, escaped, `\`))
		plain, plainErr := regexp.Compile("(?i)" + strings.NewReplacer(escaped, "", "İ", "i").Replace(source))
		require.Equal(t, plainErr, err, source)
		if err != nil {
			continue
		}
		for _, text := range texts {
			want := plain.MatchString(strings.ReplaceAll(text, "İ", "i"))
			if re.MatchString(lowerFulltext(text)) != want {
				t.Fatalf("%s on %q: as written %t", source, text, want)
			}
			if want {
				found++
			}
		}
	}
	require.Greater(t, found, 100000)
}

// Go prepares an expression without looking at a time limit, so it has to be quick:
// 5,000 large classes once took 12 s with a limit of 1 s.
func TestFulltextRegexIsPreparedInTime(t *testing.T) {
	exec := NewStorageExecutor(newTestBadgerNamespacedStore(t), QueryCachePolicy{MaxEntries: 0})
	for _, statement := range []string{"CREATE FULLTEXT INDEX words FOR (n:Passage) ON EACH [n.text]", "CREATE (:Passage {text: 'Рецепт супа'})"} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	for question, rows := range map[string]int{"/" + strings.Repeat(`\S`, 5000) + "/": 0, "/" + strings.Repeat(`\pL?`, 200) + "/": 1, `/\S+/`: 1} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		result, err := exec.Execute(ctx, "CALL db.index.fulltext.queryNodes('words', $question) YIELD node RETURN node.text", map[string]any{"question": question})
		cancel()
		require.NoError(t, err, "%.20s", question)
		require.Len(t, result.Rows, rows, "%.20s", question)
	}
}
