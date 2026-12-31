package cypher

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	nerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// contentTestEmbedder is a provider of its own that takes content parts. The procedures
// know it only by what it declares.
type contentTestEmbedder struct {
	textOnly bool
	fail     error
	wait     chan struct{} // closed when a request has begun; the request then waits for its context
	texts    []string      // "input type: text"
	contents []any
	types    []string
}

func (e *contentTestEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	return e.EmbedWithInputType(ctx, text, "query")
}
func (e *contentTestEmbedder) EmbedWithInputType(_ context.Context, text, inputType string) ([]float32, error) {
	e.texts = append(e.texts, inputType+": "+text)
	return embeddingFor(inputType), e.fail
}
func (e *contentTestEmbedder) ChunkText(text string, _, _ int) ([]string, error) {
	return []string{text}, nil
}
func (e *contentTestEmbedder) Model() string      { return "shop-pictures" }
func (e *contentTestEmbedder) TakesContent() bool { return !e.textOnly }
func (e *contentTestEmbedder) EmbedContent(ctx context.Context, content any, inputType string) ([]float32, error) {
	e.contents, e.types = append(e.contents, content), append(e.types, inputType)
	if e.wait != nil {
		close(e.wait)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if e.fail != nil {
		return nil, e.fail
	}
	return embeddingFor(inputType), nil
}

func embeddingFor(inputType string) []float32 {
	if inputType == "document" {
		return []float32{0, 1}
	}
	return []float32{1, 0}
}

func keptAnswers(exec *StorageExecutor) int {
	_, _, size, _, _ := exec.cache.Stats()
	return size
}

const testPicture = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgPictureOfARedTeapot"

func teapotParts() []interface{} {
	return []interface{}{
		map[string]interface{}{"type": "text", "text": "a red teapot"},
		map[string]interface{}{"type": "image_base64", "image_base64": testPicture},
		map[string]interface{}{"type": "text", "text": "seen from the left"},
	}
}

func TestVectorEmbedTakesContentParts(t *testing.T) {
	const embed = "CALL db.index.vector.embed($q%s) YIELD embedding RETURN embedding"
	parts := map[string]interface{}{"q": teapotParts()}
	for _, tc := range []struct {
		name, query, inputType string
		params                 map[string]interface{}
	}{
		{"default", fmt.Sprintf(embed, ""), "query", parts},
		{"no input type", fmt.Sprintf(embed, ", {}"), "query", parts},
		{"query", fmt.Sprintf(embed, ", {inputType: 'query'}"), "query", parts},
		{"document", fmt.Sprintf(embed, ", {inputType: 'document'}"), "document", parts},
		{"options as a parameter", fmt.Sprintf(embed, ", $o"), "document", map[string]interface{}{"q": teapotParts(), "o": map[string]interface{}{"inputType": "document"}}},
		{"row", "UNWIND [$q] AS picture CALL db.index.vector.embed(picture) YIELD embedding RETURN embedding", "query", parts},
		{"literal", "CALL db.index.vector.embed([{type: 'text', text: 'a red teapot'}, {type: 'image_base64', image_base64: $p}, {type: 'text', text: 'seen from the left'}]) YIELD embedding RETURN embedding", "query", map[string]interface{}{"p": testPicture}},
		{"subquery", "CALL { WITH $q AS picture CALL db.index.vector.embed(picture) YIELD embedding RETURN embedding } RETURN embedding", "query", parts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := newVectorInputExecutor(t, 2)
			provider := &contentTestEmbedder{}
			exec.SetEmbedder(provider)
			for asked := 1; asked <= 2; asked++ {
				result, err := exec.Execute(t.Context(), tc.query, tc.params)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{embeddingFor(tc.inputType)}}, result.Rows)
				require.Len(t, provider.contents, asked, "one call, one request, and no answer is kept")
				require.Equal(t, teapotParts(), provider.contents[asked-1])
				require.Equal(t, tc.inputType, provider.types[asked-1])
			}
			require.Empty(t, provider.texts)
			require.Zero(t, keptAnswers(exec), "the key would hold the picture")
		})
	}
}

// A STRING is embedded and kept as before; the input type tells two answers apart.
func TestVectorEmbedInputTypeOfText(t *testing.T) {
	exec := newVectorInputExecutor(t, 2)
	provider := &contentTestEmbedder{textOnly: true}
	exec.SetEmbedder(provider)
	ask := func(options interface{}) interface{} {
		result, err := exec.Execute(t.Context(), "CALL db.index.vector.embed($q, $o) YIELD embedding RETURN embedding", map[string]interface{}{"q": "teapot", "o": options})
		require.NoError(t, err)
		return result.Rows[0][0]
	}
	question, document := map[string]interface{}{"inputType": "query"}, map[string]interface{}{"inputType": "document"}
	for range 2 {
		require.Equal(t, embeddingFor("query"), ask(question))
		require.Equal(t, embeddingFor("document"), ask(document))
	}
	require.Equal(t, []string{"query: teapot", "document: teapot"}, provider.texts, "the second round is answered from the result cache")

	// A provider without input types accepts the option.
	exec.SetEmbedder(&stubVectorEmbedder{vec: []float32{0.5, 0.5}})
	require.Equal(t, []float32{0.5, 0.5}, ask(document))
	require.Equal(t, []float32{0.5, 0.5}, ask(question))
}

func TestVectorEmbedRefusals(t *testing.T) {
	status := func(err error) string { code, _ := nerrors.Neo4jStatus(err); return code }
	for _, tc := range []struct {
		name, arguments string
		params          map[string]interface{}
		textOnly        bool
		message, status string
	}{
		{name: "unknown option", arguments: "$q, {input_type: 'query'}", message: "unknown option 'input_type'"},
		{name: "unknown value", arguments: "$q, {inputType: 'passage'}", message: "unknown inputType 'passage'"},
		{name: "value of another type", arguments: "$q, {inputType: 1}", message: "inputType must be STRING", status: "Neo.ClientError.Statement.TypeError"},
		{name: "options of another type", arguments: "$q, 'document'", message: "options must be MAP", status: "Neo.ClientError.Statement.TypeError"},
		{name: "options for a text", arguments: "'teapot', {model: 'x'}", message: "unknown option 'model'"},
		{name: "a number", arguments: "123", message: "text must be STRING or LIST<MAP>", status: "Neo.ClientError.Statement.TypeError"},
		{name: "a map", arguments: "{type: 'text', text: 'teapot'}", message: "text must be STRING or LIST<MAP>", status: "Neo.ClientError.Statement.TypeError"},
		{name: "texts", arguments: "['a', 'b']", message: "text must be STRING or LIST<MAP>, not LIST<STRING>", status: "Neo.ClientError.Statement.TypeError"},
		{name: "texts for a model for texts", arguments: "['a', 'b']", textOnly: true, message: "text must be STRING or LIST<MAP>, not LIST<STRING>"},
		{name: "a vector", arguments: "[0.5, 0.25]", textOnly: true, message: "text must be STRING or LIST<MAP>, not LIST<FLOAT>"},
		{name: "null", arguments: "null", message: "is null", status: "Neo.ClientError.Procedure.ProcedureCallFailed"},
		{name: "a model for texts", arguments: "$q", textOnly: true, message: "the embedding model 'shop-pictures' of this database takes text only"},
		{name: "a picture as a name", arguments: "$q, $o", params: map[string]interface{}{"o": map[string]interface{}{"inputType": testPicture + strings.Repeat("A", 200)}}, message: "unknown inputType"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := newVectorInputExecutor(t, 2)
			provider := &contentTestEmbedder{textOnly: tc.textOnly}
			exec.SetEmbedder(provider)
			params := map[string]interface{}{"q": teapotParts()}
			for name, value := range tc.params {
				params[name] = value
			}
			_, err := exec.Execute(t.Context(), "CALL db.index.vector.embed("+tc.arguments+")", params)
			require.ErrorContains(t, err, tc.message)
			require.NotContains(t, err.Error(), testPicture)
			if tc.status != "" {
				require.Equal(t, tc.status, status(err))
			}
			require.Empty(t, provider.contents)
			require.Empty(t, provider.texts)
		})
	}
	exec := newVectorInputExecutor(t, 2)
	for _, call := range []string{"db.index.vector.embed($q)", "db.index.vector.queryNodes('doc_idx', 1, $q)"} {
		_, err := exec.Execute(t.Context(), "CALL "+call, map[string]interface{}{"q": teapotParts()})
		require.ErrorContains(t, err, "no embedder configured")
		exec.SetEmbedder(&stubVectorEmbedder{vec: []float32{1, 0}}) // knows nothing of content
		_, err = exec.Execute(t.Context(), "CALL "+call, map[string]interface{}{"q": teapotParts()})
		require.ErrorContains(t, err, "takes text only")
		exec.SetEmbedder(nil)
	}
}

// A picture is a question like a text: directly, or through its vector.
func TestVectorQueryTakesContentParts(t *testing.T) {
	for _, procedure := range vectorInputProcedures {
		ids := []string{"n1", "n2"}
		if procedure.name == "queryRelationships" {
			ids = []string{"r1", "r2"}
		}
		t.Run(procedure.name, func(t *testing.T) {
			exec := newVectorInputExecutor(t, 2)
			provider := &contentTestEmbedder{}
			exec.SetEmbedder(provider)
			direct := vectorInputQuery(procedure.procedure, procedure.index, "5", "$q")
			byVector := strings.Replace(vectorInputQuery(procedure.procedure, procedure.index, "5", "embedding"), "CALL", "CALL db.index.vector.embed($q) YIELD embedding CALL", 1) + fmt.Sprintf(" YIELD %s, score RETURN %[1]s, score", procedure.entityColumn)
			for asked, query := range []string{direct, direct, byVector, byVector} {
				result, err := exec.Execute(t.Context(), query, map[string]interface{}{"q": teapotParts()})
				require.NoError(t, err, query)
				requireVectorInputRows(t, result, procedure.entityColumn, ids)
				require.Len(t, provider.types, asked+1)
				require.Equal(t, "query", provider.types[asked])
			}
			require.Zero(t, keptAnswers(exec))
			// A vector and a text are kept as before.
			for kept, question := range []interface{}{[]float32{1, 0}, "teapot"} {
				_, err := exec.Execute(t.Context(), direct, map[string]interface{}{"q": question})
				require.NoError(t, err)
				require.Equal(t, kept+1, keptAnswers(exec))
			}
			provider.fail = errors.New("busy")
			_, err := exec.Execute(t.Context(), direct, map[string]interface{}{"q": teapotParts()})
			require.ErrorIs(t, err, provider.fail)
			require.NotContains(t, err.Error(), testPicture)
		})
	}
}

// The vector of a picture that lies elsewhere is stored on an entity, the picture is not.
func TestContentVectorIsStoredWithoutTheContent(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	exec.SetEmbedder(&contentTestEmbedder{})
	params := map[string]interface{}{"q": teapotParts()}
	run := func(query string) [][]interface{} {
		result, err := exec.Execute(t.Context(), query, params)
		require.NoError(t, err, query)
		return result.Rows
	}
	run("CREATE (:Product {name: 'teapot'})-[:SHOWN_IN {page: 7}]->(:Catalogue {year: 2026})")
	run("MATCH (p:Product {name: 'teapot'}) CALL db.index.vector.embed($q, {inputType: 'document'}) YIELD embedding CALL db.create.setNodeVectorProperty(p, 'picture', embedding) RETURN p.name")
	run("MATCH (:Product)-[s:SHOWN_IN]->() CALL db.index.vector.embed($q, {inputType: 'document'}) YIELD embedding CALL db.create.setRelationshipVectorProperty(s, 'picture', embedding) RETURN s.page")
	rows := run("MATCH (p:Product)-[s:SHOWN_IN]->() RETURN p.picture, s.picture, keys(p), keys(s)")
	require.Equal(t, embeddingFor("document"), toFloat32Slice(rows[0][0]))
	require.Equal(t, embeddingFor("document"), toFloat32Slice(rows[0][1]))
	require.ElementsMatch(t, []interface{}{"name", "picture"}, rows[0][2])
	require.ElementsMatch(t, []interface{}{"page", "picture"}, rows[0][3])
}

func TestContentEmbeddingIsCancelled(t *testing.T) {
	for _, call := range []string{"db.index.vector.embed($q)", "db.index.vector.queryNodes('doc_idx', 1, $q)"} {
		exec := newVectorInputExecutor(t, 2)
		provider := &contentTestEmbedder{wait: make(chan struct{})}
		exec.SetEmbedder(provider)
		ctx, cancel := context.WithCancel(t.Context())
		go func() { <-provider.wait; cancel() }()
		result, err := exec.Execute(ctx, "CALL "+call, map[string]interface{}{"q": teapotParts()})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, result)
		require.Len(t, provider.contents, 1)
	}
}

// Neither the slow-query log nor a trace shows a picture: of a call, of a refused one and
// of one whose provider fails.
func TestContentPartsAreNotLogged(t *testing.T) {
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	tracing := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(tracing)
	t.Cleanup(func() { otel.SetTracerProvider(previous); _ = tracing.Shutdown(context.Background()) })
	for name, provider := range map[string]*contentTestEmbedder{
		"answered": {}, "refused": {textOnly: true}, "failed": {fail: errors.New("busy")},
	} {
		for _, call := range []string{"db.index.vector.embed($q)", "db.index.vector.queryNodes('doc_idx', 1, $q)", "db.index.vector.embed([{type: 'image_base64', image_base64: '" + testPicture + "'}])"} {
			title, _, _ := strings.Cut(call, "$")
			t.Run(name+"/"+title[:min(len(title), 40)], func(t *testing.T) {
				exec := newVectorInputExecutor(t, 2)
				exec.SetEmbedder(provider)
				var logs bytes.Buffer
				exec.SetLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
				exec.SetSlowQueryThreshold(time.Nanosecond)
				recorder.Reset()
				_, err := exec.Execute(t.Context(), "PROFILE CALL "+call, map[string]interface{}{"q": teapotParts()})
				require.Equal(t, name == "answered", err == nil, "%v", err)
				require.Contains(t, logs.String(), "slow_query")
				var spans strings.Builder
				for _, span := range recorder.Ended() {
					fmt.Fprint(&spans, span.Name(), span.Attributes(), span.Status(), span.Events())
				}
				require.NotEmpty(t, spans.String())
				for _, output := range []string{logs.String(), spans.String(), fmt.Sprint(err)} {
					require.NotContains(t, output, "iVBORw0KGgo")
				}
			})
		}
	}
}

// The procedures share input diagnostics. Embed has a typed text argument;
// the query procedures take ANY and reject an unsupported value at runtime.
func TestVectorProceduresNameWhatTheyTake(t *testing.T) {
	exec := newVectorInputExecutor(t, 2)
	exec.SetEmbedder(&contentTestEmbedder{})
	const typeError = "Neo.ClientError.Statement.TypeError"
	const callFailed = "Neo.ClientError.Procedure.ProcedureCallFailed"
	procedures := []struct {
		call, takes, status string
	}{
		{"db.index.vector.embed(%s)", "argument text must be STRING or LIST<MAP>, not ", typeError},
		{"db.index.vector.queryNodes('doc_idx', 1, %s)", "argument query must be STRING, LIST<FLOAT> or LIST<MAP>, not ", callFailed},
		{"db.index.vector.queryRelationships('link_idx', 1, %s)", "argument query must be STRING, LIST<FLOAT> or LIST<MAP>, not ", callFailed},
	}
	for value, actual := range map[string]string{"['a', 'b']": "LIST<STRING>", "[true]": "LIST<BOOLEAN>", "true": "BOOLEAN"} {
		for _, procedure := range procedures {
			query := "CALL " + fmt.Sprintf(procedure.call, value)
			_, err := exec.Execute(t.Context(), query, nil)
			require.ErrorContains(t, err, procedure.takes+actual, query)
			code, _ := nerrors.Neo4jStatus(err)
			require.Equal(t, procedure.status, code, query)
		}
	}
}

// Content parts in an explicit transaction and in a statement that another one runs.
func TestContentPartsInNestedExecution(t *testing.T) {
	exec := newVectorInputExecutor(t, 2)
	provider := &contentTestEmbedder{}
	exec.SetEmbedder(provider)
	params := map[string]interface{}{"q": teapotParts()}
	const nested = "CALL apoc.cypher.run('CALL db.index.vector.embed($q) YIELD embedding RETURN embedding', {q: $q}) YIELD value RETURN value.embedding"
	for asked, query := range []string{nested, nested, "BEGIN", "CALL db.index.vector.embed($q) YIELD embedding RETURN embedding", "CALL db.index.vector.queryNodes('doc_idx', 1, $q) YIELD score RETURN score", "ROLLBACK"} {
		result, err := exec.Execute(t.Context(), query, params)
		require.NoError(t, err, query)
		if asked < 2 || asked == 3 {
			require.Equal(t, embeddingFor("query"), toFloat32Slice(result.Rows[0][0]))
		}
	}
	require.Len(t, provider.contents, 4)
	require.Zero(t, keptAnswers(exec))
}

// USE selects a part of a composite database: its provider gets the parts, and neither the
// gateway nor the part keeps the answer.
func TestContentPartsInACompositeDatabase(t *testing.T) {
	exec, _ := compositeTestFixture(t)
	provider := &contentTestEmbedder{}
	exec.SetEmbedder(provider)
	const embed = "CALL db.index.vector.embed($q) YIELD embedding RETURN embedding"
	for asked, query := range []string{"USE comp.a " + embed, "USE comp.a " + embed, "CALL { USE comp.a " + embed + " } RETURN embedding", "CALL { USE comp.a " + embed + " } RETURN embedding"} {
		result, err := exec.Execute(t.Context(), query, map[string]interface{}{"q": teapotParts()})
		require.NoError(t, err, query)
		require.Equal(t, embeddingFor("query"), toFloat32Slice(result.Rows[0][0]))
		require.Len(t, provider.contents, asked+1)
		require.Equal(t, teapotParts(), provider.contents[asked])
	}
	require.Zero(t, keptAnswers(exec))
}
