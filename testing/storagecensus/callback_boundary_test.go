package storagecensus

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func parseCallbackOwner(t *testing.T, filename, name string, source []byte) (*token.FileSet, *ast.FuncDecl) {
	t.Helper()
	set := token.NewFileSet()
	file, err := parser.ParseFile(set, filename, source, 0)
	require.NoError(t, err)
	for _, node := range file.Decls {
		if fn, ok := node.(*ast.FuncDecl); ok && fn.Name.Name == name {
			return set, fn
		}
	}
	t.Fatalf("callback owner %s is missing from %s", name, filename)
	return nil, nil
}

func TestPublicationCallbackSummaryRejectsOwnerAndBodyDrift(t *testing.T) {
	const file = "pkg/storage/publication_decision.go"
	source, err := os.ReadFile(filepath.Join(root, file))
	require.NoError(t, err)
	set, declaration := parseCallbackOwner(t, file, "DecidePublication", source)
	require.True(t, reviewedCallbackBoundary("", "pkg/storage.DecidePublication", 1, declaration, set))
	require.False(t, reviewedCallbackBoundary("", "pkg/other.DecidePublication", 1, declaration, set))
	require.False(t, reviewedCallbackBoundary("", "pkg/storage.DecidePublication", 0, declaration, set))
	require.False(t, reviewedCallbackBoundary("", "pkg/storage.DecidePublication", 1, nil, set))
	// An owner that no longer seals retained actions must lose its summary,
	// even while its exported name and callback parameter remain unchanged.
	changed := strings.ReplaceAll(string(source), "sealed = true", "sealed = false")
	require.NotEqual(t, string(source), changed)
	changedSet, changedDeclaration := parseCallbackOwner(t, file, "DecidePublication", []byte(changed))
	require.False(t, reviewedCallbackBoundary("", "pkg/storage.DecidePublication", 1, changedDeclaration, changedSet))
}

func TestTemporalRebuildCallbackSummaryRequiresReviewedCall(t *testing.T) {
	const file = "pkg/storage/badger_stats.go"
	const caller = "pkg/storage.BadgerEngine.rebuildTemporalDatabase"
	const callee = "pkg/storage.BadgerEngine.StreamNodesWithOptions"
	source, err := os.ReadFile(filepath.Join(root, file))
	require.NoError(t, err)
	set, declaration := parseCallbackOwner(t, file, "StreamNodesWithOptions", source)
	require.True(t, reviewedCallbackBoundary(caller, callee, 3, declaration, set))
	require.False(t, reviewedCallbackBoundary("pkg/storage.BadgerEngine.StreamNodes", callee, 3, declaration, set))
	require.False(t, reviewedCallbackBoundary(caller, callee, 2, declaration, set))
	start := set.Position(declaration.Body.Pos()).Offset
	changed := string(source[:start]) + strings.Replace(string(source[start:]), "if fn == nil {", "if fn == nil || ctx == nil {", 1)
	require.NotEqual(t, string(source), changed)
	changedSet, changedDeclaration := parseCallbackOwner(t, file, "StreamNodesWithOptions", []byte(changed))
	require.False(t, reviewedCallbackBoundary(caller, callee, 3, changedDeclaration, changedSet))
}
