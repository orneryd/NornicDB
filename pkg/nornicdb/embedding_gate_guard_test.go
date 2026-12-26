package nornicdb

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// embeddingRequests are the functions that send a text because a caller asks for its
// vector now: a question of a search, a statement WITH EMBEDDING, a check of the provider.
// Automatic embedding does not belong here. It has only an embed.Background.
var embeddingRequests = map[string]string{
	"pkg/nornicdb.embedQueryChunksWithEmbedder": "a question of a search",
	"pkg/cypher.embedQueryChunked":              "a question of a search",
	"pkg/cypher.runRetrieval":                   "a question of a search",
	"pkg/mcp.handleDiscover":                    "a question of a search",
	"pkg/heimdall.Discover":                     "a question of a search",
	"pkg/cypher.applyInlineEmbeddingMutations":  "a statement WITH EMBEDDING",
	"pkg/server.initEmbedderWithRetry":          "a check that the provider answers",
}

// A text of a node or relationship can't come to a provider without a question, whatever
// way is added later: nobody outside the packages of the providers names a method that
// sends, whether it is called or only taken, but the requests of a caller above. The rest
// has an embed.Background, whose methods have other names and take the question. The names
// come from the interfaces in pkg/embed.
func TestNobodySendsPastTheQuestion(t *testing.T) {
	root := filepath.Join("..", "..")
	methods := map[string]bool{}
	for _, file := range parseSources(t, filepath.Join(root, "pkg", "embed")) {
		ast.Inspect(file, func(n ast.Node) bool {
			if provider, ok := n.(*ast.InterfaceType); ok {
				for _, method := range provider.Methods.List {
					if f, ok := method.Type.(*ast.FuncType); ok && len(f.Params.List) > 0 && strings.HasPrefix(method.Names[0].Name, "Embed") {
						methods[method.Names[0].Name] = true
					}
				}
			}
			return true
		})
	}
	require.Len(t, methods, 8)

	requests := map[string]bool{}
	sendsPast := func(name string, files []*ast.File) (past []string) {
		for _, file := range files {
			for _, declaration := range file.Decls {
				own := name
				if f, ok := declaration.(*ast.FuncDecl); ok {
					own += "." + f.Name.Name
				}
				ast.Inspect(declaration, func(n ast.Node) bool {
					if used, ok := n.(*ast.SelectorExpr); ok && methods[used.Sel.Name] {
						if embeddingRequests[own] != "" {
							requests[own] = true
						} else {
							past = append(past, own+" names "+used.Sel.Name)
						}
					}
					return true
				})
			}
		}
		return past
	}
	for _, top := range []string{"pkg", "cmd", "internal"} {
		require.NoError(t, filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || !entry.IsDir() {
				return err
			}
			name, _ := filepath.Rel(root, path)
			switch name = filepath.ToSlash(name); name {
			case "pkg/embed", "pkg/localllm", "pkg/voyage": // these are the providers
			default:
				require.Empty(t, sendsPast(name, parseSources(t, path)))
			}
			return nil
		}))
	}
	for request, reason := range embeddingRequests {
		require.True(t, requests[request], "%s (%s) sends nothing any more", request, reason)
	}

	// What it must find, whatever is asked before or beside it.
	for _, body := range []string{
		`_ = db.decideEmbedding("nornic", node); _, _ = p.EmbedBatch(ctx, nil)`,
		`if false { db.decideEmbedding("nornic", node) }; _, _ = p.EmbedBatch(ctx, nil)`,
		`send := p.EmbedDocumentBatchChunks; go send(ctx, nil, 0, 0)`,
		`send(p.Embed)`,
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "way.go", "package nornicdb\nfunc (db *DB) Way() { "+body+" }", parser.SkipObjectResolution)
		require.NoError(t, err)
		require.Len(t, sendsPast("pkg/nornicdb", []*ast.File{file}), 1, body)
	}
}

func parseSources(t *testing.T, dir string) (files []*ast.File) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	require.NoError(t, err)
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		files = append(files, file)
	}
	return files
}
