package cypher

import (
	"fmt"
	"strings"
	"testing"
	"unicode"

	"github.com/stretchr/testify/require"
)

func TestLowerFulltextIsLetterByLetter(t *testing.T) {
	var every strings.Builder
	for r := rune(0); r <= unicode.MaxRune; r++ {
		every.WriteRune(r)
		if alone := string(r); lowerFulltext(alone) != strings.ToLower(alone) {
			t.Errorf("%U becomes %q, not %q", r, lowerFulltext(alone), strings.ToLower(alone))
		}
	}
	require.Equal(t, strings.ToLower(every.String()), lowerFulltext(every.String()))
	for _, text := range []string{
		"", "plain text", "Plain TEXT", "простой текст", "Простой ТЕКСТ", "北京 A",
		"ȺȺ x", "x Ⱥ İ K ẞ Ω", "İİ", "ⱥ i k ß", // the lower case has more or fewer bytes
		"a\xffB", "b\xd0", "\xd0\xd0Р", "\xed\xa0\xbd X", "\ufffd ok", // broken UTF-8
	} {
		require.Equal(t, strings.ToLower(text), lowerFulltext(text), "%q", text)
	}
}

// Neo4j 5.26.30 answers every question here with the same texts. The questions
// go through each operator with letters that are more than one byte long, whose
// bytes 0x85 and 0xA0 are spaces when they are read as letters (Р, х, à, Š), and
// that have a case.
func TestFulltextReadsLettersOutsideASCII(t *testing.T) {
	texts := []any{
		"Рецепт теста и воды", "рецепт супа", "Погода хорошая сегодня", "ХЛЕБ", "Ёлка стоит",
		"Bücher über Straßen", "ÜBER DEN WOLKEN", "Größe Maß", "à la carte", "Déjà vu", "De\u0301ja\u0300 vu",
		"Škoda auto", "ŠKODA Příbram", "İstanbul", "istanbul", "ISTANBUL", "Οδός Αθηνών", "ΟΔΟΣ", "北京 旅行",
		// The lower case of Ⱥ is a byte longer than Ⱥ, that of İ a byte shorter.
		"ȺȺȺ İİİ Рыба",
		"οδος",
	}
	questions := []struct {
		question string
		want     []int
	}{
		{"рецепт", []int{0, 1}}, {"Рецепт", []int{0, 1}}, {"РЕЦЕПТ", []int{0, 1}}, {"ХЛЕБ", []int{3}}, {"хорошая", []int{2}}, {"ёлка", []int{4}},
		{"über", []int{5, 6}}, {"ÜBER", []int{5, 6}}, {"maß", []int{7}}, {`"à la"`, []int{8}}, {`"À LA"`, []int{8}}, {"DÉJÀ", []int{9}}, {"DE\u0301JA\u0300", []int{10}},
		{"škoda", []int{11, 12}}, {"Škoda", []int{11, 12}}, {"istanbul", []int{13, 14, 15}}, {"İSTANBUL", []int{13, 14, 15}},
		{"ΟΔΌΣ", nil}, {"οδός", []int{16}}, {"οδοσ", []int{17}}, {"οδος", []int{20}}, {"ΑΘΗΝΏΝ", []int{16}}, {"北京", []int{18}}, {"рыба", []int{19}}, {"ⱥⱥⱥ", []int{19}},
		{`"Рецепт Супа"`, []int{1}}, {`"BÜCHER ÜBER"`, []int{5}}, {`"\Рецепт супа"`, []int{1}},
		{"Реце*", []int{0, 1}}, {"*ЦЕПТ", []int{0, 1}}, {"Ре?епт", []int{0, 1}}, {"Р??епт", []int{0, 1}}, {"İst*", []int{13, 14, 15}}, {"stra?en", []int{5}}, {"*οσ", []int{17}},
		{"Рицепт~1", []int{0, 1}}, {"рицепд~1", nil}, {"рицепд~2", []int{0, 1}}, {"uber~1", []int{5, 6}},
		{"text:Рецепт", []int{0, 1}}, {`text:"ПОГОДА Хорошая"`, []int{2}}, {"text:(Рецепт AND Супа)", []int{1}}, {"text:Реце*", []int{0, 1}},
		{"Заголовок:рыба", []int{19}}, {"Заголовок:Ры*", []int{19}}, {"Заголовок:*", []int{19}},
		{"Заголовок:[Рыба TO Рыбак]", []int{19}}, {"Заголовок:{рыба TO рыбак}", nil},
		{`\Рецепт`, []int{0, 1}}, {`Рец\епт`, []int{0, 1}},
		{"Рецепт AND Супа", []int{1}}, {"Рецепт && Супа", []int{1}}, {"Супа OR Погода", []int{1, 2}}, {"Рецепт NOT Теста", []int{1}}, {"+Рецепт -Супа", []int{0}},
		{"Супа\u00a0Погода", []int{1, 2}}, {"Супа\u3000Погода", []int{1, 2}}, {"Супа^2 Погода", []int{1, 2}},
		{"/Рец.*/", []int{0, 1}}, {"/İst.*/", []int{13, 14, 15}}, {`/\Рецепт/`, []int{0, 1}},
		{"/[А-Я]ЕЦЕПТ/", []int{0, 1}}, {"/[^Р]ецепт/", nil}, {"/[a-zÀ-Ü]ber/", []int{5, 6}},
	}
	for _, others := range []int{0, 200} { // 128 texts and more are chosen by their signatures first
		t.Run(fmt.Sprintf("others=%d", others), func(t *testing.T) {
			forEachParser(t, func(t *testing.T) {
				exec := NewStorageExecutor(newTestBadgerNamespacedStore(t), QueryCachePolicy{MaxEntries: 0})
				run := func(statement string, params map[string]any) [][]any {
					t.Helper()
					result, err := exec.Execute(t.Context(), statement, params)
					require.NoError(t, err, "%s %v", statement, params)
					return result.Rows
				}
				run("CREATE FULLTEXT INDEX letters FOR (n:Passage) ON EACH [n.text, n.Заголовок]", nil)
				run("CREATE FULLTEXT INDEX said FOR ()-[r:SAYS]-() ON EACH [r.text, r.Заголовок]", nil)
				run("UNWIND range(0, size($texts) - 1) AS i CREATE (n:Passage {i: i, text: $texts[i]})-[r:SAYS {i: i, text: $texts[i]}]->(:Other)", map[string]any{"texts": texts})
				run("MATCH (n:Passage {i: 19})-[r:SAYS]->() SET n.Заголовок = 'Рыба', r.Заголовок = 'Рыба'", nil)
				run("UNWIND range(1, $others) AS i CREATE (:Passage {i: -i, text: 'другое письмо ' + i})-[:SAYS {i: -i, text: 'другое письмо ' + i}]->(:Other)", map[string]any{"others": others})
				for _, c := range questions {
					want := make([][]any, len(c.want))
					for i, text := range c.want {
						want[i] = []any{int64(text)}
					}
					for _, call := range []string{
						"CALL db.index.fulltext.queryNodes('letters', $question) YIELD node AS x RETURN x.i AS i ORDER BY i",
						"CALL db.index.fulltext.queryRelationships('said', $question) YIELD relationship AS x RETURN x.i AS i ORDER BY i",
					} {
						require.ElementsMatch(t, want, run(call, map[string]any{"question": c.question}), "%s of %s", c.question, call)
					}
				}
				// A byte that belongs to no letter is U+FFFD on both sides.
				run("CREATE (:Passage {i: 100, text: $text})", map[string]any{"text": "caf\xe9 \xd0Нуар"})
				for _, question := range []string{"caf\xe9", "CAF\ufffd", "caf\xe8", "/CAF\xe9/", "caf\xe9~0", "caf?", "\"caf\xe9 \xd0нуар\""} {
					rows := run("CALL db.index.fulltext.queryNodes('letters', $question) YIELD node RETURN node.i", map[string]any{"question": question})
					require.Equal(t, [][]any{{int64(100)}}, rows, "%q", question)
				}
				scores := "CALL db.index.fulltext.queryNodes('letters', $question) YIELD node, score RETURN node.i, score"
				require.Equal(t, run(scores, map[string]any{"question": "рецепт"}), run(scores, map[string]any{"question": "РЕЦЕПТ"}), "the case of a question does not change a score")
			})
		})
	}
}
