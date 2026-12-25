package cypher

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type relationshipMergeCreateEngine struct {
	storage.Engine
	createEdge      func(*storage.Edge) error
	getEdge         func(storage.EdgeID) (*storage.Edge, error)
	requests        []storage.AdjacentEdgeRead
	getEdgesBetween func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error)
}

func (e *relationshipMergeCreateEngine) CreateEdge(ctx context.Context, edge *storage.Edge) error {
	return e.createEdge(edge)
}

func (e *relationshipMergeCreateEngine) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	return e.getEdge(id)
}

// MatchEdgesBetween matches the fake's pair content
// by type and pattern, as storage.MatchEdgesBetween does.
func (e *relationshipMergeCreateEngine) MatchEdgesBetween(ctx context.Context,
	startID storage.NodeID,
	endID storage.NodeID,
	relType string,
	_ []string,
	match func(*storage.Edge) bool, policy storage.EdgeMatchReadPolicy,
) ([]*storage.Edge, error) {
	edges, err := e.getEdgesBetween(startID, endID)
	if err != nil {
		return nil, err
	}
	var matched []*storage.Edge
	for _, edge := range edges {
		if edge != nil && edge.Type == relType && match(edge) {
			matched = append(matched, edge)
		}
	}
	return matched, nil
}

func (e *relationshipMergeCreateEngine) ReadAdjacentEdges(ctx context.Context, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	e.requests = append(e.requests, request)
	if request.Direction != storage.AdjacentBetween || request.Headers || len(request.Types) != 0 {
		return nil, errors.New("unexpected relationship merge adjacency request")
	}
	return e.getEdgesBetween(request.Node, request.Other)
}

func TestCreateRelationshipForMergeBareRetriesIDCollisions(t *testing.T) {
	exec := &StorageExecutor{}
	edge := relationshipMergeTestEdge("initial", nil)
	attempts := 0
	store := &relationshipMergeCreateEngine{
		createEdge: func(*storage.Edge) error {
			attempts++
			if attempts < 3 {
				return storage.ErrAlreadyExists
			}
			return nil
		},
		getEdgesBetween: func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) { return nil, nil },
		getEdge:         unexpectedRelationshipMergeEdgeRead(t),
	}

	created, didCreate, err := createRelationshipForMerge(context.Background(), exec, store, edge, nil, false)
	require.NoError(t, err)
	require.True(t, didCreate)
	require.Same(t, edge, created)
	require.Equal(t, 3, attempts)
	require.NotEqual(t, storage.EdgeID("initial"), edge.ID)
}

func TestCreateRelationshipForMergeBareReturnsExistingAndErrors(t *testing.T) {
	existing := relationshipMergeTestEdge("existing", nil)
	t.Run("existing", func(t *testing.T) {
		store := &relationshipMergeCreateEngine{
			createEdge: func(*storage.Edge) error { return storage.ErrAlreadyExists },
			getEdgesBetween: func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
				return []*storage.Edge{existing}, nil
			},
			getEdge: unexpectedRelationshipMergeEdgeRead(t),
		}
		got, created, err := createRelationshipForMerge(context.Background(), &StorageExecutor{}, store, relationshipMergeTestEdge("new", nil), nil, false)
		require.NoError(t, err)
		require.False(t, created)
		require.Same(t, existing, got)
	})

	t.Run("create error", func(t *testing.T) {
		wantErr := errors.New("create failed")
		store := &relationshipMergeCreateEngine{
			createEdge:      func(*storage.Edge) error { return wantErr },
			getEdgesBetween: func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) { return nil, nil },
			getEdge:         unexpectedRelationshipMergeEdgeRead(t),
		}
		got, created, err := createRelationshipForMerge(context.Background(), &StorageExecutor{}, store, relationshipMergeTestEdge("new", nil), nil, false)
		require.Nil(t, got)
		require.False(t, created)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("collision limit", func(t *testing.T) {
		store := &relationshipMergeCreateEngine{
			createEdge:      func(*storage.Edge) error { return storage.ErrAlreadyExists },
			getEdgesBetween: func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) { return nil, nil },
			getEdge:         unexpectedRelationshipMergeEdgeRead(t),
		}
		got, created, err := createRelationshipForMerge(context.Background(), &StorageExecutor{}, store, relationshipMergeTestEdge("new", nil), nil, false)
		require.Nil(t, got)
		require.False(t, created)
		require.ErrorContains(t, err, "after 3 edge ID collisions")
	})
}

func TestCreateRelationshipForMergePropertyRaceReturnsWinner(t *testing.T) {
	matchProps := map[string]interface{}{"scope_id": "scope-a"}
	edge := relationshipMergeTestEdge("candidate", matchProps)
	existing := relationshipMergeTestEdge("candidate", matchProps)
	reads := 0
	store := &relationshipMergeCreateEngine{
		createEdge: func(*storage.Edge) error { return storage.ErrAlreadyExists },
		getEdge: func(storage.EdgeID) (*storage.Edge, error) {
			reads++
			if reads == 1 {
				return nil, storage.ErrNotFound
			}
			return existing, nil
		},
		getEdgesBetween: func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
			return nil, nil
		},
	}

	got, created, err := createRelationshipForMerge(context.Background(), &StorageExecutor{}, store, edge, matchProps, false)
	require.NoError(t, err)
	require.False(t, created)
	require.Same(t, existing, got)
}

func TestCreateRelationshipForMergeHiddenIdentityConflictIsPermanent(t *testing.T) {
	matchProps := map[string]interface{}{"scope_id": "scope-a"}
	attempts := 0
	store := &relationshipMergeCreateEngine{
		createEdge: func(edge *storage.Edge) error {
			attempts++
			return &storage.HiddenEdgeIdentityConflictError{EdgeID: edge.ID}
		},
		getEdge: func(storage.EdgeID) (*storage.Edge, error) {
			return nil, storage.ErrNotFound
		},
		getEdgesBetween: func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
			return nil, nil
		},
	}

	got, created, err := createRelationshipForMerge(context.Background(),
		&StorageExecutor{}, store, relationshipMergeTestEdge("candidate", matchProps), matchProps, false,
	)
	require.Nil(t, got)
	require.False(t, created)
	require.Equal(t, 1, attempts, "a permanent hidden-ID conflict is never retried")
	var conflict *storage.HiddenEdgeIdentityConflictError
	require.ErrorAs(t, err, &conflict)
	require.ErrorIs(t, err, storage.ErrAlreadyExists)
	require.Equal(t, "Neo.ClientError.Schema.ConstraintValidationFailed", conflict.BoltErrorCode())
}

func TestCreateRelationshipForMergePropertyPropagatesLookupErrors(t *testing.T) {
	matchProps := map[string]interface{}{"scope_id": "scope-a"}
	wantErr := errors.New("lookup failed")

	t.Run("pre-create selection", func(t *testing.T) {
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			return nil, wantErr
		}, unexpectedRelationshipMergePairScan(t))
		got, created, err := createRelationshipForMerge(context.Background(),
			&StorageExecutor{},
			store,
			relationshipMergeTestEdge("candidate", matchProps),
			matchProps, false,
		)
		require.Nil(t, got)
		require.False(t, created)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("post-collision scan", func(t *testing.T) {
		store := &relationshipMergeCreateEngine{
			createEdge: func(*storage.Edge) error { return storage.ErrAlreadyExists },
			getEdge: func(storage.EdgeID) (*storage.Edge, error) {
				return nil, storage.ErrNotFound
			},
			getEdgesBetween: func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
				return nil, wantErr
			},
		}
		got, created, err := createRelationshipForMerge(context.Background(),
			&StorageExecutor{},
			store,
			relationshipMergeTestEdge("candidate", matchProps),
			matchProps, false,
		)
		require.Nil(t, got)
		require.False(t, created)
		require.ErrorIs(t, err, wantErr)
	})
}

func TestSelectRelationshipMergeCreateIDBranches(t *testing.T) {
	matchProps := map[string]interface{}{"scope_id": "scope-a"}
	exact := relationshipMergeTestEdge("candidate", matchProps)
	stale := relationshipMergeTestEdge("candidate", map[string]interface{}{"scope_id": "retired"})

	t.Run("bare", func(t *testing.T) {
		got, err := selectRelationshipMergeCreateID(context.Background(), nil, relationshipMergeTestEdge("candidate", nil), nil)
		require.NoError(t, err)
		require.Nil(t, got)
	})

	t.Run("exact candidate", func(t *testing.T) {
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			return exact, nil
		}, unexpectedRelationshipMergePairScan(t))
		got, err := selectRelationshipMergeCreateID(context.Background(), store, relationshipMergeTestEdge("candidate", matchProps), matchProps)
		require.NoError(t, err)
		require.Same(t, exact, got)
	})

	t.Run("point error", func(t *testing.T) {
		wantErr := errors.New("point read failed")
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			return nil, wantErr
		}, unexpectedRelationshipMergePairScan(t))
		got, err := selectRelationshipMergeCreateID(context.Background(), store, relationshipMergeTestEdge("candidate", matchProps), matchProps)
		require.Nil(t, got)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("pair scan error", func(t *testing.T) {
		wantErr := errors.New("pair scan failed")
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			return stale, nil
		}, func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
			return nil, wantErr
		})
		got, err := selectRelationshipMergeCreateID(context.Background(), store, relationshipMergeTestEdge("candidate", matchProps), matchProps)
		require.Nil(t, got)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []storage.AdjacentEdgeRead{{Direction: storage.AdjacentBetween, Node: "source", Other: "target"}}, store.requests)
	})

	t.Run("selects free ordinal", func(t *testing.T) {
		reads := 0
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			reads++
			if reads == 1 {
				return stale, nil
			}
			return nil, storage.ErrNotFound
		}, func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
			return []*storage.Edge{stale}, nil
		})
		edge := relationshipMergeTestEdge("candidate", matchProps)
		got, err := selectRelationshipMergeCreateID(context.Background(), store, edge, matchProps)
		require.NoError(t, err)
		require.Nil(t, got)
		require.Equal(t, deterministicRelationshipMergeEdgeID("source", "target", "ASSERTS", matchProps, 1), edge.ID)
	})

	t.Run("candidate read error", func(t *testing.T) {
		wantErr := errors.New("candidate read failed")
		reads := 0
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			reads++
			if reads == 1 {
				return stale, nil
			}
			return nil, wantErr
		}, func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
			return []*storage.Edge{stale}, nil
		})
		got, err := selectRelationshipMergeCreateID(context.Background(), store, relationshipMergeTestEdge("candidate", matchProps), matchProps)
		require.Nil(t, got)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("finds exact collision ordinal", func(t *testing.T) {
		reads := 0
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			reads++
			if reads == 1 {
				return stale, nil
			}
			return exact, nil
		}, func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
			return []*storage.Edge{stale}, nil
		})
		got, err := selectRelationshipMergeCreateID(context.Background(), store, relationshipMergeTestEdge("candidate", matchProps), matchProps)
		require.NoError(t, err)
		require.Same(t, exact, got)
	})

	t.Run("exhausted", func(t *testing.T) {
		store := relationshipMergeSelectEngine(t, func(storage.EdgeID) (*storage.Edge, error) {
			return stale, nil
		}, func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
			return []*storage.Edge{stale}, nil
		})
		got, err := selectRelationshipMergeCreateID(context.Background(), store, relationshipMergeTestEdge("candidate", matchProps), matchProps)
		require.Nil(t, got)
		require.ErrorContains(t, err, "no free storage key")
	})
}

func relationshipMergeSelectEngine(
	t *testing.T,
	getEdge func(storage.EdgeID) (*storage.Edge, error),
	getEdgesBetween func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error),
) *relationshipMergeCreateEngine {
	t.Helper()
	return &relationshipMergeCreateEngine{
		createEdge:      func(*storage.Edge) error { t.Fatal("unexpected create"); return nil },
		getEdge:         getEdge,
		getEdgesBetween: getEdgesBetween,
	}
}

func relationshipMergeTestEdge(id storage.EdgeID, props map[string]interface{}) *storage.Edge {
	return &storage.Edge{
		ID:         id,
		Type:       "ASSERTS",
		StartNode:  "source",
		EndNode:    "target",
		Properties: props,
	}
}

func unexpectedRelationshipMergeEdgeRead(t *testing.T) func(storage.EdgeID) (*storage.Edge, error) {
	t.Helper()
	return func(storage.EdgeID) (*storage.Edge, error) {
		t.Fatal("unexpected edge read")
		return nil, nil
	}
}

func unexpectedRelationshipMergePairScan(
	t *testing.T,
) func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
	t.Helper()
	return func(storage.NodeID, storage.NodeID) ([]*storage.Edge, error) {
		t.Fatal("unexpected pair scan")
		return nil, nil
	}
}
