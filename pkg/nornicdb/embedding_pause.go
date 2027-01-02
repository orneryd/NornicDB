package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txphase"
)

// The pause of automatic embedding is kept in this node of the server's own system
// database, so that a server which was paused starts paused.
const (
	embeddingControlNodeID = storage.NodeID("embedding_control:automatic")
	embeddingControlLabel  = "_EmbeddingControl"
)

// embeddingPause is the one state of the pause.
type embeddingPause struct {
	change sync.Mutex  // one change at a time, so what is stored is what is in effect
	paused atomic.Bool // written by loadEmbeddingPause and putEmbeddingPause only
}

func (db *DB) embeddingControlStorage() storage.Engine {
	return storage.NewNamespacedEngine(db.baseStorage, "system")
}

// loadEmbeddingPause takes over the stored state, before anything can embed. A state
// that can't be read counts as paused: a start must not begin the work that an
// administrator has stopped.
func (db *DB) loadEmbeddingPause(ctx context.Context) {
	paused, err := db.storedEmbeddingPause(ctx)
	switch {
	case err != nil:
		log.Printf("⚠️  Automatic embedding starts paused, because its stored state could not be read: %v", err)
	case paused:
		log.Printf("⏸️  Automatic embedding is paused; apoc.embedding.resume() resumes it")
	}
	db.embeddingPause.paused.Store(paused || err != nil)
}

func (db *DB) storedEmbeddingPause(ctx context.Context) (bool, error) {
	node, err := db.embeddingControlStorage().GetNode(ctx, embeddingControlNodeID)
	if errors.Is(err, storage.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	paused, ok := node.Properties["paused"].(bool)
	if !ok {
		return false, fmt.Errorf("%s holds no state", embeddingControlNodeID)
	}
	return paused, nil
}

func (db *DB) storeEmbeddingPause(ctx context.Context, paused bool) error {
	// UpdateNode creates the node if it is missing.
	return db.embeddingControlStorage().UpdateNode(ctx, storage.NodeUpdateRequest{After: &storage.Node{
		ID:         embeddingControlNodeID,
		Labels:     []string{embeddingControlLabel, "_System"},
		Properties: map[string]any{"paused": paused},
	}})
}

// keepEmbeddingPauseLocked stores the state in effect in a database that a restore has just
// replaced: the backup can hold another one, and the next start would take that over. The
// restore holds change from before the replacement, and is not finished before this is done.
func (db *DB) keepEmbeddingPauseLocked(ctx context.Context) error {
	paused := db.embeddingPause.paused.Load()
	if stored, err := db.storedEmbeddingPause(ctx); err == nil && stored == paused {
		return nil
	}
	if err := db.storeEmbeddingPause(ctx, paused); err != nil {
		return fmt.Errorf("store the pause of automatic embedding after the restore: %w", err)
	}
	return nil
}

// SetEmbeddingPaused pauses or resumes automatic embedding in all databases of this
// server and returns the state in effect. The state is stored and holds for later
// starts, providers and queues. When a pause returns, no request with the text of a node
// or relationship leaves the server any more, also not for one that it was working on. A
// request that is with the provider already is finished, and its vectors are saved. All
// others stay pending until the resume. For example, stop the cost of a provider and go
// on later:
//
//	status, err := db.SetEmbeddingPaused(ctx, true)  // status.Pending nodes wait
//	status, err = db.SetEmbeddingPaused(ctx, false)
func (db *DB) SetEmbeddingPaused(ctx context.Context, paused bool) (cypher.EmbeddingStatus, error) {
	if err := db.changeEmbeddingPause(ctx, paused); err != nil {
		return cypher.EmbeddingStatus{}, err
	}
	return db.EmbeddingStatus(ctx)
}

func (db *DB) changeEmbeddingPause(ctx context.Context, paused bool) error {
	changed, err := db.putEmbeddingPause(ctx, paused)
	if changed {
		// An observer can ask the database something, and a restore keeps the database locked
		// while it waits for change. So change must be free before anyone is told.
		txphase.Administered(ctx)
	}
	return err
}

func (db *DB) putEmbeddingPause(ctx context.Context, paused bool) (changed bool, err error) {
	db.embeddingPause.change.Lock()
	defer db.embeddingPause.change.Unlock()
	if db.embeddingPause.paused.Load() == paused {
		return false, nil
	}
	if err := db.storeEmbeddingPause(ctx, paused); err != nil {
		return false, err
	}
	db.embeddingPause.paused.Store(paused)
	if queue := db.GetEmbedQueue(); queue != nil {
		queue.pauseChanged()
	}
	if paused {
		log.Printf("⏸️  Automatic embedding paused")
		return true, nil
	}
	db.wakeRelationshipEmbedding()
	log.Printf("▶️  Automatic embedding resumed")
	return true, nil
}

// EmbeddingStatus reports whether automatic embedding is paused and how many nodes
// wait for it, those included that are being embedded.
func (db *DB) EmbeddingStatus(ctx context.Context) (cypher.EmbeddingStatus, error) {
	pending, err := db.ReadPendingEmbeddingsCount(ctx)
	if err != nil {
		return cypher.EmbeddingStatus{}, err
	}
	return cypher.EmbeddingStatus{Paused: db.embeddingPause.paused.Load(), Pending: pending}, nil
}
