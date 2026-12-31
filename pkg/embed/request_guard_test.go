package embed

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// requestSenders are the functions that make one request and ask before it (Send), or do
// that where the provider does not (call, background).
var requestSenders = []string{"Send", "providerbatch.Send", "call", "background"}

// requestsPast finds what sends a text to a provider, or can, without being the one request
// of a sender: an HTTP call, the local model, and each method of a provider that is not the
// function's own.
func requestsPast(files []*ast.File, methods map[string]bool) (past []string) {
	for _, file := range files {
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			own := map[string]bool{} // its receiver, or the wrapper that it works for: their methods are senders
			for _, list := range []*ast.FieldList{function.Recv, function.Type.Params} {
				if list == nil {
					continue
				}
				for _, field := range list.List {
					for _, name := range field.Names {
						own[name.Name] = list == function.Recv || nameOf(field.Type) == "documentWrapper"
					}
				}
			}
			from := assertedFrom(function.Body)
			var path []ast.Node
			ast.Inspect(function.Body, func(n ast.Node) bool {
				if n == nil {
					path = path[:len(path)-1]
					return true
				}
				path = append(path, n)
				used, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				// An HTTP request is sent by providerbatch.Do only, which asks at the first byte too.
				if sendsHTTP(used) && !(file.Name.Name == "providerbatch" && function.Name.Name == "Do" && insideSender(path, from)) ||
					!sendsHTTP(used) && sendsText(used, methods, own) && !insideSender(path, from) {
					past = append(past, function.Name.Name+" uses "+nameOf(used))
				}
				return true
			})
		}
	}
	return past
}

// providersHanded are the providers that the forwarding functions get. call sends without a
// question of its own for a provider that asks by itself, so it must get the one that the
// call is made of. The functions of wrapped_provider.go get what is wrapped, and the wrapper
// itself, whose methods are senders.
func providersHanded(files []*ast.File) (handed []string) {
	for _, file := range files {
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			ast.Inspect(function.Body, func(n ast.Node) bool {
				used, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch name := nameOf(used.Fun); {
				case name == "call":
					handed = append(handed, "call gets "+nameOf(used.Args[1]))
				case name == "embedDocumentPropertyBatchFallback":
					handed = append(handed, name+" gets "+nameOf(used.Args[5]))
				case name == "forwardContent": // it hands nothing back to the wrapper
					handed = append(handed, name+" gets "+nameOf(used.Args[1]))
				case strings.HasPrefix(name, "forward"):
					wrapper := nameOf(used.Args[2])
					if function.Recv != nil && wrapper == function.Recv.List[0].Names[0].Name {
						wrapper = "its caller"
					}
					handed = append(handed, "forward gets "+nameOf(used.Args[1])+" and "+wrapper)
				}
				return true
			})
		}
	}
	return handed
}

func nameOf(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return nameOf(e.X) + "." + e.Sel.Name
	case *ast.CallExpr:
		return nameOf(e.Fun) + "()"
	case *ast.TypeAssertExpr:
		return nameOf(e.X)
	case *ast.IndexExpr:
		return nameOf(e.X)
	}
	return "?"
}

func sendsHTTP(used *ast.SelectorExpr) bool {
	of := nameOf(used.X)
	switch used.Sel.Name {
	case "Do":
		return of != "providerbatch" && !strings.HasSuffix(of, "Once")
	case "RoundTrip", "PostForm", "Post":
		return true
	case "Get", "Head":
		return of == "http" || strings.HasSuffix(strings.ToLower(of), "client")
	}
	return false
}

func sendsText(used *ast.SelectorExpr, methods, own map[string]bool) bool {
	return used.Sel.Name == "embedWithRecovery" || methods[used.Sel.Name] && !own[nameOf(used.X)]
}

// assertedFrom maps a local name to the value that it is another type of: x in x, ok := y.(T).
func assertedFrom(body *ast.BlockStmt) map[string]string {
	from := map[string]string{}
	ast.Inspect(body, func(n ast.Node) bool {
		if set, ok := n.(*ast.AssignStmt); ok && len(set.Rhs) == 1 {
			if asserted, ok := set.Rhs[0].(*ast.TypeAssertExpr); ok {
				name, value := nameOf(set.Lhs[0]), nameOf(asserted.X)
				if earlier, twice := from[name]; twice && earlier != value {
					value = "?"
				}
				from[name] = value
			}
		}
		return true
	})
	return from
}

// insideSender reports whether the last node of path, which sends, is in a function that is
// handed to a sender, and is run once by it: not in a loop there. For call and background it
// is all that the function returns, so nothing is sent beside it, and it is a method of the
// provider that they are given.
func insideSender(path []ast.Node, from map[string]string) bool {
	for i := len(path) - 1; i > 0; i-- {
		switch n := path[i].(type) {
		case *ast.ForStmt, *ast.RangeStmt, *ast.GoStmt, *ast.DeferStmt:
			return false
		case *ast.FuncLit:
			sender, ok := path[i-1].(*ast.CallExpr)
			if !ok || !slices.Contains(requestSenders, nameOf(sender.Fun)) || sender.Args[len(sender.Args)-1] != ast.Expr(n) {
				return false
			}
			provider := ""
			switch nameOf(sender.Fun) {
			case "call":
				provider = nameOf(sender.Args[1])
			case "background":
				provider = nameOf(sender.Args[1]) + ".provider"
			default:
				return true
			}
			of := nameOf(path[len(path)-1].(*ast.SelectorExpr).X)
			if value, asserted := from[of]; asserted {
				of = value
			}
			returned, ok := path[len(path)-3].(*ast.ReturnStmt)
			return ok && len(returned.Results) == 1 && returned.Results[0] == path[len(path)-2] && of == provider
		}
	}
	return false
}

// Whatever sends a text to a provider is one request of providerbatch.Send, which asks, and
// over HTTP of providerbatch.Do, which asks again at the first byte of the text. So
// no loop, no batch that is taken apart, no wrapper and no repeated request can send a
// second text for one answer. What is added later is found by its form. This knows the forms
// that have come up, and proves nothing about every other one.
func TestEveryRequestIsSentWhereItIsAsked(t *testing.T) {
	methods := map[string]bool{}
	sources := map[string][]*ast.File{}
	for _, dir := range []string{".", filepath.Join("..", "voyage"), filepath.Join("..", "..", "internal", "providerbatch")} {
		paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
		require.NoError(t, err)
		require.NotEmpty(t, paths)
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			require.NoError(t, err)
			sources[dir] = append(sources[dir], file)
			ast.Inspect(file, func(n ast.Node) bool {
				if provider, ok := n.(*ast.InterfaceType); ok && dir == "." {
					for _, method := range provider.Methods.List {
						if f, ok := method.Type.(*ast.FuncType); ok && len(f.Params.List) > 0 && strings.HasPrefix(method.Names[0].Name, "Embed") {
							methods[method.Names[0].Name] = true
						}
					}
				}
				return true
			})
		}
	}
	require.Len(t, methods, 9)
	var past []string
	for _, files := range sources {
		past = append(past, requestsPast(files, methods)...)
	}
	slices.Sort(past)
	require.Equal(t, []string{
		// It is handed the wrapper that calls it, whose method for one document is a sender.
		"embedDocumentPropertyBatchFallback uses provider.EmbedDocumentPropertyChunks",
		// The one place that calls the model: Embed sends through it, and the warmup has no text.
		"embedWithRecovery uses model.Embed",
		"startWarmup uses e.embedWithRecovery",
	}, past)
	var meant []string
	for _, files := range sources {
		meant = append(meant, providersHanded(files)...)
	}
	slices.Sort(meant)
	require.Equal(t, []string{
		"call gets b.provider", "call gets c.base", "call gets inner", "call gets t.inner",
		"embedDocumentPropertyBatchFallback gets wrapper",
		"forward gets c.base and its caller", "forward gets t.inner and its caller",
		"forwardContent gets c.base", "forwardContent gets t.inner",
	}, slices.Compact(meant))

	// What it must find, whatever is asked before or beside it.
	for _, body := range []string{
		`response, err := e.client.Do(request)`,
		`if err := providerbatch.Question(ctx)(); err == nil { response, err = e.client.Do(request) }`,
		`_, _ = providerbatch.Send(ctx, func() (*http.Response, error) { return e.client.Do(request) })`,
		`_, _ = providerbatch.Send(ctx, func() (int, error) { for _, text := range texts { _, _ = e.embedWithRecovery(ctx, text) }; return 0, nil })`,
		`_, _ = http.Post(url, "application/json", body)`,
		`_, _ = e.client.Transport.RoundTrip(request)`,
		`return typed.EmbedBatchWithInputType(ctx, texts, inputType)`,
		`send := e.base.EmbedBatch; return send(ctx, texts)`,
		`return other(ctx, e.base, func() ([][]float32, error) { return e.base.EmbedBatch(ctx, texts) })`,
		`return call(ctx, e.base, func() ([][]float32, error) { return other.EmbedBatch(ctx, texts) })`,
		`typed := other.(TypedEmbedder); return call(ctx, e.base, func() ([][]float32, error) { return typed.EmbedBatchWithInputType(ctx, texts, inputType) })`,
		`return call(ctx, e.base, func() ([][]float32, error) { _, _ = e.base.EmbedBatch(ctx, texts); return e.base.EmbedBatch(ctx, texts) })`,
		`return background(ctx, e, ask, func(ctx context.Context) ([][]float32, error) { return e.other.EmbedBatch(ctx, texts) })`,
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "way.go", "package embed\nfunc (e *Way) EmbedBatch() { "+body+" }", parser.SkipObjectResolution)
		require.NoError(t, err)
		require.Len(t, requestsPast([]*ast.File{file}, methods), 1, body)
	}
}
