package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/localization"
)

const maxVectorQueryEmbedCacheEntries = 2048

func cloneFloat32Slice(src []float32) []float32 {
	if len(src) == 0 {
		return nil
	}
	out := make([]float32, len(src))
	copy(out, src)
	return out
}

// embeddingInput is what the argument of a vector procedure is.
type embeddingInput uint8

const (
	inputOther embeddingInput = iota
	inputText
	inputParts  // for the provider, which checks the parts themselves
	inputVector // its coordinates are checked where they are read; an empty list is one, too
)

// embeddingInputOf is the one place that tells what db.index.vector.embed, queryNodes and
// queryRelationships were given. The first element decides for a list.
func embeddingInputOf(value interface{}) embeddingInput {
	if _, isText := value.(string); isText {
		return inputText
	}
	list, isList := valueconvert.ReadList(value)
	switch {
	case !isList:
		return inputOther
	case list.Len() == 0 || list.ElementNumberKind() != valueconvert.NotNumber:
		return inputVector
	}
	first := list.At(0)
	if _, isPart := first.(map[string]interface{}); isPart {
		return inputParts
	}
	if _, isNumber := valueconvert.ReadNumber(first); isNumber {
		return inputVector
	}
	return inputOther
}

// embeddingInputError is the error of a vector procedure for value, with what it takes.
func embeddingInputError(procedure, argument, takes string, value interface{}) error {
	if value == nil {
		return procedureArgumentNullError(procedure, argument)
	}
	is := cypherTypeSystemName(value)
	if list, isList := valueconvert.ReadList(value); isList && list.Len() > 0 {
		is = "LIST<" + cypherTypeSystemName(list.At(0)) + ">"
	}
	return localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
		localization.CypherProceduresArgumentType(procedure, argument, takes, is))
}

// embedContentParts makes one vector of a list of content parts. Neither the parts nor the
// vector are kept, in no cache, because an image that somebody searches with must not stay.
func embedContentParts(ctx context.Context, embedder QueryEmbedder, parts interface{}, inputType string) ([]float32, error) {
	provider, ok := embedder.(contentQueryEmbedder)
	if !ok || !provider.TakesContent() {
		model := ""
		if named, ok := embedder.(interface{ Model() string }); ok {
			model = named.Model()
		}
		return nil, localizedError(localization.CypherSpecializedCallsVectorEmbedContentUnsupported(model), nil)
	}
	doNotKeepResult(ctx)
	queryprofile.Callback(ctx, "query embedding provider", "")
	embedding, err := provider.EmbedContent(ctx, parts, inputType)
	if err != nil {
		return nil, localizedError(localization.CypherSpecializedCallsVectorEmbedFailed(err), err)
	}
	return embedding, nil
}

// embedVectorQueryContent embeds the content parts that a vector query asks with.
func (e *StorageExecutor) embedVectorQueryContent(ctx context.Context, parts interface{}) ([]float32, error) {
	ctx, finish, err := e.queryEmbedder.BeginUse(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()
	embedder := e.queryEmbedderForStatement(ctx)
	if embedder == nil {
		return nil, localizedError(localization.CypherSpecializedCallsEmbedderNotConfigured(), nil)
	}
	return embedContentParts(ctx, embedder, parts, embedInputQuery)
}

func (e *StorageExecutor) embedVectorQueryText(ctx context.Context, text string) ([]float32, error) {
	ctx, finish, err := e.queryEmbedder.BeginUse(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()
	state := e.queryEmbeddingState(ctx)
	if state == nil || state.embedder == nil {
		return nil, localizedError(localization.CypherCoreEmbedderNotConfigured(), nil)
	}
	// Only the provider can determine whether case or whitespace changes meaning.
	// Share work only for identical input, including concurrent requests.
	if strings.TrimSpace(text) == "" {
		return embedQueryChunked(ctx, state.embedder, text)
	}

	state.mu.Lock()
	if vec, ok := state.cache[text]; ok {
		state.mu.Unlock()
		return cloneFloat32Slice(vec), nil
	}
	if in, ok := state.inflight[text]; ok {
		state.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-in.done:
			if in.err != nil {
				return nil, in.err
			}
			return cloneFloat32Slice(in.vec), nil
		}
	}

	in := &vectorEmbedInflight{done: make(chan struct{})}
	state.inflight[text] = in
	state.mu.Unlock()

	vec, err := embedQueryChunked(ctx, state.embedder, text)
	in.vec = cloneFloat32Slice(vec)
	in.err = err

	state.mu.Lock()
	delete(state.inflight, text)
	if err == nil && len(in.vec) > 0 {
		if len(state.cache) >= maxVectorQueryEmbedCacheEntries {
			// Keep eviction policy simple and deterministic: clear on capacity.
			state.cache = make(map[string][]float32, 512)
		}
		// Detach the retained key from the source statement.
		state.cache[strings.Clone(text)] = cloneFloat32Slice(in.vec)
	}
	close(in.done)
	state.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return cloneFloat32Slice(in.vec), nil
}
