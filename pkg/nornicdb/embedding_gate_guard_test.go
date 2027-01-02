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
	"pkg/cypher.embedText":                      "a question of a search, a statement that asks for a vector or WITH EMBEDDING",
	"pkg/cypher.embedContentParts":              "the same with content parts, of a search or a statement",
	"pkg/cypher.runRetrieval":                   "a question of a search",
	"pkg/mcp.handleDiscover":                    "a question of a search",
	"pkg/heimdall.Discover":                     "a question of a search",
	"pkg/server.initEmbedderWithRetry":          "a check that the provider answers",
}

// A way by which a text of a node or relationship comes to a provider without a question is
// found here when it is added: nobody outside the packages of the providers names a method that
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
	require.Len(t, methods, 9)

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

// questionPassed are the functions that hand the question they get to the next one. The only
// question is submission.ask, for nodes and relationships. It asks while claimMu is held,
// which a pause takes before it answers.
var questionPassed = map[string]bool{"callProvider": true, "embedDocument": true, "embedPieces": true, "sendPieces": true}

// The question that comes with a text is the queue's own, and its answer reaches the
// request. Any other question is found here, also one that asks something before or beside it.
// This knows the forms that have come up. A question without a subject, another database in the
// question of a relationship, or a method that is taken as a value would pass.
func TestTheQuestionIsTheQueuesOwn(t *testing.T) {
	root := filepath.Join("..", "..")
	sends := map[string]bool{"SendPieces": true, "SendDocument": true, "SendDocuments": true, "SendProperties": true, "SendPropertyBatch": true}
	calls := 0
	unknown := func(files []*ast.File) (unknown []string) {
		for _, file := range files {
			for _, declaration := range file.Decls {
				function, ok := declaration.(*ast.FuncDecl)
				if !ok || function.Body == nil {
					continue
				}
				own := map[string]bool{} // the names that hold a question of the queue here
				if questionPassed[function.Name.Name] {
					for _, parameter := range function.Type.Params.List {
						for _, name := range parameter.Names {
							own[name.Name] = name.Name == "ask"
						}
					}
				}
				ast.Inspect(function.Body, func(n ast.Node) bool {
					switch n := n.(type) {
					case *ast.AssignStmt:
						for i, left := range n.Lhs {
							name, ok := left.(*ast.Ident)
							if !ok || i >= len(n.Rhs) {
								continue
							}
							own[name.Name] = false // no question of the queue has a name of its own
						}
					case *ast.CallExpr:
						used, ok := n.Fun.(*ast.SelectorExpr)
						if !ok || !sends[used.Sel.Name] && !questionPassed[used.Sel.Name] {
							return true
						}
						calls++
						place := 1 // after the context
						if questionPassed[used.Sel.Name] {
							place = 2 // and the provider
						}
						switch question := n.Args[place].(type) {
						case *ast.Ident:
							if own[question.Name] {
								return true
							}
						case *ast.SelectorExpr:
							if question.Sel.Name == "ask" && isSubmission(function, question.X) {
								return true
							}
						}
						unknown = append(unknown, function.Name.Name+" calls "+used.Sel.Name)
					}
					return true
				})
			}
		}
		return unknown
	}
	for _, top := range []string{"pkg", "cmd", "internal"} {
		require.NoError(t, filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || !entry.IsDir() || strings.HasSuffix(filepath.ToSlash(path), "pkg/embed") {
				return err
			}
			require.Empty(t, unknown(parseSources(t, path)), path)
			return nil
		}))
	}
	require.Equal(t, 10, calls, "every way to a provider, and every function on it")

	for _, body := range []string{
		`_, _ = bg.SendPieces(ctx, func() error { return nil }, []string{text})`,
		`_, _ = bg.SendDocuments(ctx, func() error { _ = question.ask(); return nil }, texts, 512, 0)`,
		`_, _ = bg.SendDocument(ctx, nil, text, 512, 0)`,
		`_, _ = bg.SendPieces(ctx, other.ask, texts)`,
		`_, _ = bg.SendPieces(ctx, ask, texts)`,
		`question := &submission{ew: ew}; ask := func() error { if err := before(); err != nil { return err }; return question.ask() }; _, _ = bg.SendPieces(ctx, ask, texts)`,
		`question := &submission{ew: ew}; ask := question.ask; _, _ = bg.SendPieces(ctx, ask, texts)`,
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "way.go", "package nornicdb\nfunc Way() { "+body+" }", parser.SkipObjectResolution)
		require.NoError(t, err)
		require.Len(t, unknown([]*ast.File{file}), 1, body)
	}
	file, err := parser.ParseFile(token.NewFileSet(), "way.go", "package nornicdb\nfunc Way() { question := &submission{ew: ew}; _, _ = bg.SendPieces(ctx, question.ask, texts) }", parser.SkipObjectResolution)
	require.NoError(t, err)
	require.Empty(t, unknown([]*ast.File{file}))
}

// isSubmission reports whether e is a submission that function has made.
func isSubmission(function *ast.FuncDecl, e ast.Expr) bool {
	name, ok := e.(*ast.Ident)
	made := false
	ast.Inspect(function.Body, func(n ast.Node) bool {
		if assigned, is := n.(*ast.AssignStmt); is && ok && len(assigned.Lhs) == 1 {
			if left, is := assigned.Lhs[0].(*ast.Ident); is && left.Name == name.Name {
				if address, is := assigned.Rhs[0].(*ast.UnaryExpr); is {
					if literal, is := address.X.(*ast.CompositeLit); is {
						kind, is := literal.Type.(*ast.Ident)
						made = is && kind.Name == "submission"
					}
				}
			}
		}
		return true
	})
	return made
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
