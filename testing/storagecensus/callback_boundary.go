package storagecensus

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"go/ast"
	"go/format"
	"go/token"
)

// reviewedCallbackBoundary records a quiescence contract that the escape
// walk cannot infer. A summary grants no acquisition. It only propagates
// the caller's existing holds into the callback.
func reviewedCallbackBoundary(caller, callee string, argument int, syntax ast.Node, set *token.FileSet) bool {
	declaration, ok := syntax.(*ast.FuncDecl)
	if !ok || declaration.Body == nil {
		return false
	}
	switch {
	case callee == "pkg/storage.DecidePublication" && argument == 1:
		// The mutex joins an in-flight action before return. The sealed flag
		// rejects a retained action. See TestResidualPublicationDecisionRoutes.
		return matchesReviewedBody(declaration.Body, set, "ecaa5aa04706799b8116c64a788fbf51a2e923386332eb1cd0f85ae6b2ebcf25")
	case caller == "pkg/storage.BadgerEngine.rebuildTemporalDatabase" &&
		callee == "pkg/storage.BadgerEngine.StreamNodesWithOptions" && argument == 3:
		// The rebuild supplies a prefix and projection only. The scan visits
		// the pinned view and overlay in the call, so each batch write runs
		// under the caller's maintenance acquisition. See
		// TestTemporalRebuildRunsAcrossNoWrite.
		return matchesReviewedBody(declaration.Body, set, "595846777a20f7398a5026092c4bbf8cd6cce095d058d5bb207dc10d95364800")
	default:
		return false
	}
}

func matchesReviewedBody(body *ast.BlockStmt, set *token.FileSet, digest string) bool {
	var normalized bytes.Buffer
	if err := format.Node(&normalized, set, body); err != nil {
		return false
	}
	return fmt.Sprintf("%x", sha256.Sum256(normalized.Bytes())) == digest
}
