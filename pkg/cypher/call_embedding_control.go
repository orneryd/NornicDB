package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// EmbeddingStatus is what apoc.embedding.pause, resume and status and the routes
// /nornicdb/embed/pause, resume and status answer: whether automatic embedding is
// paused, and how many nodes wait for it, those included that are being embedded.
type EmbeddingStatus struct {
	Paused  bool `json:"paused"`
	Pending int  `json:"pending"`
}

// AutomaticEmbedding pauses and resumes the embedding that a server does by itself.
// nornicdb.DB implements it and binds itself with
// QueryEmbedderBinding.SetAutomaticEmbedding.
type AutomaticEmbedding interface {
	SetEmbeddingPaused(ctx context.Context, paused bool) (EmbeddingStatus, error)
	EmbeddingStatus(ctx context.Context) (EmbeddingStatus, error)
}

// embeddingControlProcedureSpec declares apoc.embedding.pause, resume and status. They act
// on all databases of the server, so they are for administrators of all of them and can
// be called in any database.
func embeddingControlProcedureSpec(name, description string) ProcedureSpec {
	return ProcedureSpec{
		Name: name, Signature: name + "()", Returns: embeddingControlColumns, Description: description,
		Mode: ProcedureModeDBMS, Admin: true, WorksOnSystem: true,
	}
}

func (e *StorageExecutor) callEmbeddingControl(ctx context.Context, control func(AutomaticEmbedding) (EmbeddingStatus, error)) (*ExecuteResult, error) {
	if e.queryEmbedder == nil || e.queryEmbedder.automatic == nil {
		return nil, localizedError(localization.NornicDBCoreAutoEmbedNotEnabled(), nil)
	}
	// The statement was admitted for its own database only. bindFineGrainedGraph has
	// asked fine-grained rights for all of them.
	if e.dbManager != nil && auth.FineGrainedRequestFromContext(ctx) == nil {
		var names []string
		for _, database := range e.dbManager.ListDatabases() {
			names = append(names, database.Name())
		}
		if _, all := auth.DatabasePopulationAccess(names, func(name string) bool {
			return authorizeDatabase(ctx, name, "access") == nil
		}); !all {
			return nil, &PermissionDeniedError{Permission: "admin"}
		}
	}
	status, err := control(e.queryEmbedder.automatic)
	if err != nil {
		return nil, err
	}
	return &ExecuteResult{
		Columns: columnNames(embeddingControlColumns),
		Rows:    [][]interface{}{{status.Paused, int64(status.Pending)}},
	}, nil
}
