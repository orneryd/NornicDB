package cypher

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func newPythonJSONExecutor(t testing.TB) *StorageExecutor {
	return NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "pythonjson"))
}

func pythonJSONResult(t *testing.T, exec *StorageExecutor, query string, params map[string]interface{}) interface{} {
	t.Helper()
	result, err := exec.Execute(context.Background(), query, params)
	require.NoError(t, err, query)
	require.Len(t, result.Rows, 1, query)
	return result.Rows[0][0]
}

// pythonJSONAnswers is what Python answers, written by
// testdata/python_json.py: nothing in it comes from this code.
//
//go:embed testdata/python_json.json
var pythonJSONAnswers []byte

type pythonJSONTexts struct {
	Value     json.RawMessage `json:"value"`
	Cypher    string          `json:"cypher"`
	Canonical *string         `json:"canonical"` // null: json.dumps raises
	Sorted    string          `json:"sorted"`
}

type pythonJSONFixture struct {
	Values      []pythonJSONTexts `json:"values"`
	Expressions []pythonJSONTexts `json:"expressions"`
	Unreadable  []string          `json:"unreadable"`
	Hashes      struct {
		Payload       json.RawMessage `json:"payload"`
		PayloadSHA256 string          `json:"payload_sha256"`
		Parts         json.RawMessage `json:"parts"`
		ID            string          `json:"id"`
		Summary       json.RawMessage `json:"summary"`
		Fingerprint   string          `json:"fingerprint"`
	} `json:"hashes"`
	Powers    string `json:"powers"`
	Generated struct {
		Seed    uint64      `json:"seed"`
		Block   int         `json:"block"`
		Digests [][2]string `json:"digests"`
	} `json:"generated"`
}

func readPythonJSONFixture(t *testing.T) pythonJSONFixture {
	t.Helper()
	var fixture pythonJSONFixture
	require.NoError(t, json.Unmarshal(pythonJSONAnswers, &fixture))
	return fixture
}

// taggedPythonValue reads a [kind, content] value of the fixture.
func taggedPythonValue(t *testing.T, raw json.RawMessage) interface{} {
	t.Helper()
	var tagged [2]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &tagged))
	var kind, text string
	require.NoError(t, json.Unmarshal(tagged[0], &kind))
	switch kind {
	case "list":
		var items []json.RawMessage
		require.NoError(t, json.Unmarshal(tagged[1], &items))
		values := make([]interface{}, len(items))
		for index, item := range items {
			values[index] = taggedPythonValue(t, item)
		}
		return values
	case "map":
		var entries map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(tagged[1], &entries))
		values := make(map[string]interface{}, len(entries))
		for key, item := range entries {
			values[key] = taggedPythonValue(t, item)
		}
		return values
	case "boolean":
		return string(tagged[1]) == "true"
	}
	require.NoError(t, json.Unmarshal(tagged[1], &text))
	switch kind {
	case "null":
		return nil
	case "string":
		return text
	case "bytes":
		data, err := hex.DecodeString(text)
		require.NoError(t, err)
		return data
	case "float":
		bits, err := strconv.ParseUint(text, 16, 64)
		require.NoError(t, err)
		return math.Float64frombits(bits)
	}
	require.Equal(t, "integer", kind)
	if signed, err := strconv.ParseInt(text, 10, 64); err == nil {
		return signed
	}
	unsigned, err := strconv.ParseUint(text, 10, 64)
	require.NoError(t, err)
	return unsigned
}

// Each value's text is what Python writes, and what Python can't write is a
// client error.
func TestPythonJSONEqualsPython(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	fixture := readPythonJSONFixture(t)
	require.NotEmpty(t, fixture.Values)
	require.NotEmpty(t, fixture.Expressions)
	check := func(want pythonJSONTexts, expression string, params map[string]interface{}) {
		sorted, err := exec.Execute(context.Background(), "RETURN apoc.convert.toPythonJson("+expression+", {profile: 'python-sorted'}) AS v", params)
		require.NoError(t, err, "%s %s", want.Cypher, want.Value)
		require.Equal(t, want.Sorted, sorted.Rows[0][0], "%s %s", want.Cypher, want.Value)
		canonical, err := exec.Execute(context.Background(), "RETURN apoc.convert.toPythonJson("+expression+", {profile: 'python-canonical'}) AS v", params)
		if want.Canonical == nil {
			require.ErrorContains(t, err, "python-canonical", "%s %s", want.Cypher, want.Value)
			return
		}
		require.NoError(t, err, "%s %s", want.Cypher, want.Value)
		require.Equal(t, *want.Canonical, canonical.Rows[0][0], "%s %s", want.Cypher, want.Value)
	}
	for _, want := range fixture.Values {
		check(want, "$value", map[string]interface{}{"value": taggedPythonValue(t, want.Value)})
	}
	for _, want := range fixture.Expressions {
		check(want, want.Cypher, nil)
	}
}

// Every power of two and ten a FLOAT holds, each with its two neighbours.
func TestPythonJSONPowersEqualPython(t *testing.T) {
	var exact []float64
	for shift := 0; shift < 52; shift++ {
		exact = append(exact, math.Float64frombits(1<<shift))
	}
	for exponent := uint64(1); exponent < 2047; exponent++ {
		exact = append(exact, math.Float64frombits(exponent<<52))
	}
	for exponent := -323; exponent < 309; exponent++ {
		value, err := strconv.ParseFloat("1e"+strconv.Itoa(exponent), 64)
		require.NoError(t, err)
		exact = append(exact, value)
	}
	var values []interface{}
	for _, value := range exact {
		for _, near := range []float64{math.Nextafter(value, 0), value, math.Nextafter(value, math.Inf(1))} {
			if !math.IsInf(near, 0) {
				values = append(values, near)
			}
		}
	}
	canonical, _ := pythonJSONDigests(t, newPythonJSONExecutor(t), values)
	require.Equal(t, readPythonJSONFixture(t).Powers, canonical)
}

// 100,000 generated values, nested lists and maps with strings of any
// character and floats of any size, have the digests of Python's texts.
func TestPythonJSONGeneratedValuesEqualPython(t *testing.T) {
	generated := readPythonJSONFixture(t).Generated
	require.Equal(t, 100000, generated.Block*len(generated.Digests))
	exec := newPythonJSONExecutor(t)
	generator := pythonJSONGenerator{state: generated.Seed}
	for block, want := range generated.Digests {
		values := make([]interface{}, generated.Block)
		for index := range values {
			values[index] = generator.value(0)
		}
		canonical, sorted := pythonJSONDigests(t, exec, values)
		require.Equal(t, want, [2]string{canonical, sorted}, "block %d", block)
	}
}

// pythonJSONDigests are the SHA-256 of the values' texts in both profiles,
// one per line.
func pythonJSONDigests(t *testing.T, exec *StorageExecutor, values []interface{}) (canonical, sorted string) {
	t.Helper()
	result, err := exec.Execute(context.Background(), `UNWIND $values AS value
RETURN apoc.convert.toPythonJson(value, {profile: 'python-canonical'}) AS canonical, apoc.convert.toPythonJson(value, {profile: 'python-sorted'}) AS sorted`,
		map[string]interface{}{"values": values})
	require.NoError(t, err)
	require.Len(t, result.Rows, len(values))
	digests := [2]string{}
	for column := range digests {
		digest := sha256.New()
		for _, row := range result.Rows {
			digest.Write([]byte(row[column].(string) + "\n"))
		}
		digests[column] = hex.EncodeToString(digest.Sum(nil))
	}
	return digests[0], digests[1]
}

// pythonJSONGenerator is the script's Generator: SplitMix64 and the values
// drawn from it, in the same order.
type pythonJSONGenerator struct{ state uint64 }

func (g *pythonJSONGenerator) next() uint64 {
	g.state += 0x9E3779B97F4A7C15
	z := g.state
	z = (z ^ z>>30) * 0xBF58476D1CE4E5B9
	z = (z ^ z>>27) * 0x94D049BB133111EB
	return z ^ z>>31
}

func (g *pythonJSONGenerator) below(limit uint64) uint64 { return g.next() % limit }

func (g *pythonJSONGenerator) integer() int64 {
	value := int64(g.next())
	return value >> g.below(64)
}

func (g *pythonJSONGenerator) number() float64 {
	switch g.below(4) {
	case 0:
		value := math.Float64frombits(g.next())
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return 0.5
		}
		return value
	case 1:
		return math.Float64frombits(g.below(2047) << 52)
	case 2:
		return float64(g.integer())
	}
	value := float64(g.integer())
	return value / math.Pow10(int(g.below(20)))
}

func (g *pythonJSONGenerator) character() rune {
	switch g.below(6) {
	case 0:
		return rune(g.below(0x20))
	case 1:
		return rune(0x7F + g.below(0x781))
	case 2:
		point := rune(0x800 + g.below(0xF000))
		if point >= 0xD800 {
			point += 0x800
		}
		return point
	case 3:
		return rune(0x10000 + g.below(0x100000))
	}
	return rune(0x20 + g.below(0x5F))
}

func (g *pythonJSONGenerator) string() string {
	var text strings.Builder
	for count := g.below(12); count > 0; count-- {
		text.WriteRune(g.character())
	}
	return text.String()
}

func (g *pythonJSONGenerator) value(depth int) interface{} {
	kinds := uint64(12)
	if depth >= 4 {
		kinds = 8
	}
	switch g.below(kinds) {
	case 0:
		return nil
	case 1:
		return g.below(2) == 1
	case 2, 3:
		return g.integer()
	case 4, 5:
		return g.number()
	case 6, 7:
		return g.string()
	case 8, 9:
		items := make([]interface{}, g.below(6))
		for index := range items {
			items[index] = g.value(depth + 1)
		}
		return items
	}
	entries := map[string]interface{}{}
	for count := g.below(6); count > 0; count-- {
		key := g.string()
		entries[key] = g.value(depth + 1)
	}
	return entries
}

// A payload digest, a name-based ID over canonical parts and a fingerprint over
// python-sorted text, computed in Cypher, equal the ones Python computes.
func TestPythonJSONHashesEqualPython(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	want := readPythonJSONFixture(t).Hashes
	params := map[string]interface{}{"payload": taggedPythonValue(t, want.Payload), "parts": taggedPythonValue(t, want.Parts), "summary": taggedPythonValue(t, want.Summary)}
	result, err := exec.Execute(context.Background(), `
WITH '6ba7b811-9dad-11d1-80b4-00c04fd430c8' AS url, apoc.convert.toPythonJson($summary, {profile: 'python-sorted'}) AS inner
RETURN apoc.util.sha256([apoc.convert.toPythonJson($payload, {profile: 'python-canonical'})]) AS hash,
       toString(uuid.v5(url, 'example:record:' + apoc.convert.toPythonJson($parts, {profile: 'python-canonical'}))) AS id,
       toString(uuid.v5(url, 'example:summary-input:' + apoc.convert.toPythonJson([inner], {profile: 'python-canonical'}))) AS fingerprint`, params)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{want.PayloadSHA256, want.ID, want.Fingerprint}}, result.Rows)
}

// Typed lists and maps, stored lists, collected rows and the Go forms of
// temporal and spatial values, pointers included, have the text Python writes
// for the same value written in Cypher.
func TestPythonJSONReadsEveryForm(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	python := map[string]string{}
	for _, answer := range readPythonJSONFixture(t).Expressions {
		python[answer.Cypher] = answer.Sorted
	}
	_, err := exec.Execute(context.Background(), "CREATE (:Record {starts: [0, 5, 12], weights: [1.0, 2.5]})", nil)
	require.NoError(t, err)
	stJohns, ok := loadPinnedTemporalLocation("America/St_Johns")
	require.True(t, ok)
	at := time.Unix(1719835200, 0)
	day := CypherDate{Time: time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC)}
	clock := CypherLocalTime{Time: time.Date(1970, 1, 1, 9, 8, 0, 0, time.UTC)}
	zoned := CypherDateTime{Time: at.In(stJohns), ZoneID: "America/St_Johns"}
	inZone, fixed := at.In(stJohns), at.In(time.FixedZone("", -12600))
	point := CypherPoint{SRID: 7203, X: 1, Y: 2}
	const inStJohns, atOffset = "datetime({epochSeconds: 1719835200, timezone: 'America/St_Johns'})", "datetime({epochSeconds: 1719835200, timezone: '-03:30'})"
	for _, c := range []struct {
		plain, form string
		value       interface{}
	}{
		{plain: "{f: [1.0, 0.5], i: [3, -1], m: {k: 'v'}, s: ['x']}", value: map[string]interface{}{"f": []float64{1, 0.5}, "i": []int64{3, -1}, "m": map[string]string{"k": "v"}, "s": []string{"x"}}},
		{plain: "{starts: [0, 5, 12], weights: [1.0, 2.5]}", form: "head(COLLECT { MATCH (r:Record) RETURN properties(r) })"},
		{plain: "[1.0, 1e16]", form: "COLLECT { UNWIND [1.0, 1e16] AS f RETURN f }"},
		{plain: "date('2024-03-05')", value: day}, {plain: "date('2024-03-05')", value: &day},
		{plain: "localtime('09:08')", value: &clock},
		{plain: inStJohns, value: zoned}, {plain: inStJohns, value: &zoned}, {plain: inStJohns, value: inZone}, {plain: inStJohns, value: &inZone},
		{plain: atOffset, value: fixed}, {plain: atOffset, value: &fixed},
		{plain: "duration({seconds: 2, nanoseconds: -1})", value: CypherDuration{Seconds: 2, Nanos: -1}},
		{plain: "duration({seconds: -1, nanoseconds: 1})", value: &CypherDuration{Seconds: -1, Nanos: 1}},
		{plain: "point({x: 1, y: 2})", value: point}, {plain: "point({x: 1, y: 2})", value: &point},
	} {
		form := c.form
		if form == "" {
			form = "$value"
		}
		require.Contains(t, python, c.plain)
		got := pythonJSONResult(t, exec, "RETURN apoc.convert.toPythonJson("+form+", {profile: 'python-sorted'}) AS v", map[string]interface{}{"value": c.value})
		require.Equal(t, python[c.plain], got, "%s as %T %s", c.plain, c.value, c.form)
	}
}

// A temporal value the driver raises an error for has no Python text: it is
// refused, and the message shows the value.
func TestPythonJSONRefusesWhatTheDriverCannotRead(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	unreadable := readPythonJSONFixture(t).Unreadable
	require.NotEmpty(t, unreadable)
	for _, expression := range unreadable {
		text := pythonJSONResult(t, exec, "RETURN toString("+expression+") AS v", nil)
		_, err := exec.Execute(context.Background(), "RETURN apoc.convert.toPythonJson(["+expression+"], {profile: 'python-sorted'})", nil)
		require.ErrorContains(t, err, " in the python-sorted profile", expression)
		require.ErrorContains(t, err, text.(string)[:10], expression)
		requireStatusCode(t, err, "Neo.ClientError.Statement.TypeError")
	}
}

// A Go time carries a zone by name only as an IANA path.
func TestNamedZone(t *testing.T) {
	stJohns, ok := loadPinnedTemporalLocation("America/St_Johns")
	require.True(t, ok)
	for location, want := range map[*time.Location]string{stJohns: "America/St_Johns", time.UTC: "", time.Local: "", time.FixedZone("", 3600): "", time.FixedZone("EST", -18000): ""} {
		require.Equal(t, want, NamedZone(time.Unix(0, 0).In(location)), location.String())
	}
}

// A string can hold an unpaired UTF-16 unit. Python writes json.dumps('\ud83d')
// as "\ud83d" with ensure_ascii and as the unit itself without it.
func TestPythonJSONUnpairedUnit(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	unit := string(cyphertext.AppendCodepoint(nil, 0xd83d))
	params := map[string]interface{}{"value": unit}
	require.Equal(t, `"\ud83d"`, pythonJSONResult(t, exec, "RETURN apoc.convert.toPythonJson($value, {profile: 'python-sorted'}) AS v", params))
	require.Equal(t, `"`+unit+`"`, pythonJSONResult(t, exec, "RETURN apoc.convert.toPythonJson($value, {profile: 'python-canonical'}) AS v", params))
}

// Graph entities, vectors and UUIDs are an error in both profiles, whether
// they stand alone or in a list or map; every error names its cause and has
// its status code.
func TestPythonJSONErrorsHaveStatusCodes(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	_, err := exec.Execute(context.Background(), "CREATE (:Item {name: 'a', profile: 'python-sorted'})-[:NEXT]->(:Item)", nil)
	require.NoError(t, err)
	const argument, typed, syntax = "Neo.ClientError.Statement.ArgumentError", "Neo.ClientError.Statement.TypeError", "Neo.ClientError.Statement.SyntaxError"
	for _, c := range []struct{ query, code, message string }{
		{"MATCH (n:Item {name: 'a'}) RETURN apoc.convert.toPythonJson(n, {profile: 'python-sorted'})", typed, "can't write Node in the python-sorted profile"},
		{"MATCH ()-[r:NEXT]->() RETURN apoc.convert.toPythonJson([r], {profile: 'python-canonical'})", typed, "can't write Relationship in the python-canonical profile"},
		{"MATCH p = ()-[:NEXT]->() RETURN apoc.convert.toPythonJson(p, {profile: 'python-sorted'})", typed, "can't write Path in the python-sorted profile"},
		{"MATCH p = ()-[:NEXT]->() RETURN apoc.convert.toPythonJson({p: p}, {profile: 'python-canonical'})", typed, "can't write Path in the python-canonical profile"},
		{"RETURN apoc.convert.toPythonJson(uuid.v5('6ba7b811-9dad-11d1-80b4-00c04fd430c8', 'x'), {profile: 'python-sorted'})", typed, "can't write UUID in"},
		{"CYPHER 25 RETURN apoc.convert.toPythonJson(vector([1, 2], 2, INTEGER), {profile: 'python-sorted'})", typed, "can't write Vector in"},
		{"RETURN apoc.convert.toPythonJson(date('2024-03-05'), {profile: 'python-canonical'})", typed, "can't write Date in the python-canonical profile"},
		{"RETURN apoc.convert.toPythonJson($bytes, {profile: 'python-canonical'})", typed, "can't write ByteArray in the python-canonical profile"},
		{"RETURN apoc.convert.toPythonJson([0.0 / 0.0], {profile: 'python-canonical'})", argument, "can't write NaN in the python-canonical profile"},
		{"RETURN apoc.convert.toPythonJson(-1.0 / 0.0, {profile: 'python-canonical'})", argument, "can't write -Infinity in"},
		{"RETURN apoc.convert.toPythonJson(1, {profile: 'python'})", argument, "profile must be python-canonical or python-sorted, got: python"},
		{"RETURN apoc.convert.toPythonJson(1, {})", argument, "got: Null"},
		{"RETURN apoc.convert.toPythonJson(1, null)", argument, "got: Null"},
		{"RETURN apoc.convert.toPythonJson(1, {profile: 5})", argument, "got: Integer"},
		// A wrong type known when the statement compiles, and one known only in the row.
		{"RETURN apoc.convert.toPythonJson(1, 'python-sorted')", syntax, "Type mismatch: expected Map"},
		{"MATCH (n:Item {name: 'a'}) RETURN apoc.convert.toPythonJson(1, n.name)", syntax, "Type mismatch: expected Map"},
		{"UNWIND [{profile: 'python-sorted'}, 'python-sorted'] AS config RETURN apoc.convert.toPythonJson(1, config)", typed, "Invalid input for function 'apoc.convert.toPythonJson()'"},
		{"MATCH (n:Item {name: 'a'}) RETURN apoc.convert.toPythonJson(1, n)", typed, "Invalid input for function 'apoc.convert.toPythonJson()'"},
		{"RETURN apoc.convert.toPythonJson(1)", syntax, "apoc.convert.toPythonJson"},
	} {
		_, err := exec.Execute(context.Background(), c.query, map[string]interface{}{"bytes": []byte("x")})
		require.ErrorContains(t, err, c.message, c.query)
		requireStatusCode(t, err, c.code)
	}
}

// pythonJSONCancelingContext is canceled from its third reading on, inside
// the value: the function reads it once before the first item.
type pythonJSONCancelingContext struct {
	context.Context
	readings int
}

func (c *pythonJSONCancelingContext) Err() error {
	c.readings++
	if c.readings > 2 {
		return context.Canceled
	}
	return nil
}

// A canceled statement ends the function with its error and no text: before
// the value, while an argument is evaluated, and inside one long value.
func TestPythonJSONStopsAtCanceledStatement(t *testing.T) {
	items := make([]interface{}, 100*apocCopyCancellationStride)
	for index := range items {
		items[index] = int64(index)
	}
	values := map[string]interface{}{"value": items, "config": map[string]interface{}{"profile": "python-canonical"}}
	call := func(workCtx context.Context, scope cypherfn.Context) (interface{}, error) {
		value, found, err := cypherfn.EvaluateFunction(workCtx, "apoc.convert.toPythonJson", []string{"value", "config"}, scope)
		require.True(t, found)
		return value, err
	}
	value, err := call(context.Background(), neo5FunctionContext(values))
	require.NoError(t, err)
	require.NotEmpty(t, value)

	canceled, cancel := context.WithCancel(context.Background())
	value, err = call(canceled, cypherfn.Context{Eval: func(expression string) (interface{}, error) {
		cancel()
		return values[expression], nil
	}})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, value)

	inside := &pythonJSONCancelingContext{Context: context.Background()}
	value, err = call(inside, neo5FunctionContext(values))
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, value)
	require.Equal(t, 3, inside.readings, "the function reads no further after the cancellation")
}

// The texts a statement keeps count toward its memory limit.
func TestPythonJSONTextsCountTowardMemory(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	const query = "UNWIND range(1, 2000) AS i WITH collect(apoc.convert.toPythonJson({i: i, text: $text}, {profile: 'python-canonical'})) AS texts RETURN size(texts) AS n"
	params := map[string]interface{}{"text": strings.Repeat("x", 4096)}
	// The limited statement first: the answer of the other one is cached.
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 4 << 20})
	t.Cleanup(func() { ConfigureTransactionMemory(0, TransactionMemoryLimits{}) })
	_, err := exec.Execute(context.Background(), query, params)
	requireStatusCode(t, err, transactionMemoryLimitCode)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{})
	require.Equal(t, int64(2000), pythonJSONResult(t, exec, query, params))
}

func TestPythonJSONIsListed(t *testing.T) {
	exec := newPythonJSONExecutor(t)
	result, err := exec.Execute(context.Background(), "SHOW FUNCTIONS YIELD name, category, signature, isBuiltIn, argumentDescription, returnDescription WHERE name = 'apoc.convert.toPythonJson' RETURN category, signature, isBuiltIn, [a IN argumentDescription | a.name + ' ' + a.type] AS arguments, returnDescription", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"", "apoc.convert.toPythonJson(value :: ANY, config :: MAP) :: STRING", false, []interface{}{"value ANY", "config MAP"}, "STRING"}}, result.Rows)
}

// The function keeps the rules of the APOC functions the engine has built in,
// shown beside two of them: any spelling of the name, the listing as a function
// that isn't built in, the switches of the APOC configuration and the
// precedence of a plugin's handler of exactly that name.
func TestPythonJSONKeepsTheRulesOfBuiltInAPOCFunctions(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		parts     [3]string
		arguments string
		want      string
		plugin    interface{}
	}{
		{[3]string{"apoc", "convert", "toJson"}, "([1])", "[1]", func(interface{}) string { return "plugin" }},
		{[3]string{"apoc", "util", "sha256"}, "(['abc'])", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", func(interface{}) string { return "plugin" }},
		{[3]string{"apoc", "convert", "toPythonJson"}, "([1], {profile: 'python-canonical'})", "[1]", func(interface{}, interface{}) string { return "plugin" }},
	} {
		name := strings.Join(c.parts[:], ".")
		t.Run(name, func(t *testing.T) {
			spellings := []string{name, strings.ToUpper(name), strings.ToLower(name), "`" + strings.Join(c.parts[:], "`.`") + "`", c.parts[0] + "." + c.parts[1] + ".`" + c.parts[2] + "`"}
			exec := newPythonJSONExecutor(t)
			for _, spelling := range spellings {
				require.Equal(t, c.want, pythonJSONResult(t, exec, "RETURN "+spelling+c.arguments+" AS v", nil), spelling)
				require.Equal(t, c.want, pythonJSONResult(t, exec, "UNWIND [1] AS i WITH i WHERE i = 1 RETURN "+spelling+c.arguments+" AS v", nil), spelling)
			}
			_, err := exec.Execute(ctx, "RETURN "+name+c.arguments+" * 2", nil)
			requireStatusCode(t, err, "Neo.ClientError.Statement.TypeError")
			require.Equal(t, "", pythonJSONResult(t, exec, "SHOW FUNCTIONS YIELD name, category, isBuiltIn WHERE name = '"+name+"' AND NOT isBuiltIn RETURN category", nil))

			for rules, allowed := range map[string]bool{
				"functions: {" + strings.ToLower(name) + ": false}":                                         false,
				"functions: {\"apoc." + c.parts[1] + ".*\": false}":                                         false,
				"categories: {" + c.parts[1] + ": false}":                                                   false,
				"functions: {\"apoc.*\": false, " + strings.ToLower(name) + ": true}":                       true,
				"categories: {" + c.parts[1] + ": false}\nfunctions: {" + strings.ToLower(name) + ": true}": true,
			} {
				path := filepath.Join(t.TempDir(), "apoc.yaml")
				require.NoError(t, os.WriteFile(path, []byte(rules+"\n"), 0o600))
				exec := newPythonJSONExecutor(t)
				exec.configureAPOC(path)
				for _, spelling := range spellings {
					_, err := exec.Execute(ctx, "RETURN "+spelling+c.arguments+" AS v", nil)
					if allowed {
						require.NoError(t, err, "%s %s", rules, spelling)
						continue
					}
					requireStatusCode(t, err, "Neo.ClientError.Security.Forbidden")
					require.ErrorContains(t, err, "is disabled by APOC configuration", "%s %s", rules, spelling)
				}
			}

			withPluginFunctions(t, map[string]interface{}{name: c.plugin})
			require.Equal(t, "plugin", pythonJSONResult(t, newPythonJSONExecutor(t), "RETURN "+name+c.arguments+" AS v", nil))
			require.Equal(t, "plugin", pythonJSONResult(t, newPythonJSONExecutor(t), "UNWIND [1] AS i WITH i WHERE i = 1 RETURN "+name+c.arguments+" AS v", nil))
			require.Equal(t, c.want, pythonJSONResult(t, newPythonJSONExecutor(t), "RETURN "+strings.ToUpper(name)+c.arguments+" AS v", nil), "another spelling is the built-in")
		})
	}
}
