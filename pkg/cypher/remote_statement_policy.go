package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/fabric"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// readRemoteStatementPolicy is the remote adapter of the existing syntax
// preparation owner. A fragment with interpolation is lowered only on the
// copy compiled for effects; no transport parses or lowers the submitted text.
func readRemoteStatementPolicy(ctx context.Context, source string) (fabric.RemoteStatementPolicy, error) {
	policy := fabric.RemoteStatementPolicy{AccessMode: storage.RemoteAccessWrite, Uncertain: true}
	syntax, err := cypherantlr.ParseSyntax(ctx, source, cypherantlr.StatementEntry, cypherVersionFromContext(ctx) == "25", cypherantlr.RawSource)
	if err != nil && ctx.Err() == nil {
		accepted := cyphertext.NewSource(ctx, source, cyphertext.RawSource)
		if accepted.Err == nil {
			if lowered, rewrite, _ := desugarInterpolation(ctx, accepted.Text); rewrite != nil {
				syntax, err = cypherantlr.ParseSyntax(ctx, lowered, cypherantlr.StatementEntry, cypherVersionFromContext(ctx) == "25", cypherantlr.AcceptedSource)
			}
		}
	}
	if canceled := ctx.Err(); canceled != nil {
		return policy, canceled
	}
	if err != nil {
		return policy, nil
	} // The remote grammar remains authoritative.
	effects := syntax.Effects()
	policy.Uncertain = effects.CallCount() > 0
	if _, projects := projectingFunctionCall(effects); effects.RemoteReadOnly() && !projects {
		policy.AccessMode = storage.RemoteAccessRead
	}
	return policy, nil
}
