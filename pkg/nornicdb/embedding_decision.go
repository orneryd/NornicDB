package nornicdb

import "github.com/orneryd/nornicdb/pkg/storage"

// embeddingDecision is what automatic embedding does with a node or relationship now.
type embeddingDecision uint8

const (
	embeddingSend    embeddingDecision = iota // its text goes to the provider
	embeddingPaused                           // it waits for the resume
	embeddingStopped                          // it waits for its database, which is stopped or does not exist
	embeddingOff                              // it waits until its database is switched on
	embeddingLeftOut                          // it is not embedded
)

// pending reports whether such a node counts as waiting: a server that is not paused
// embeds it without a further step.
func (d embeddingDecision) pending() bool { return d == embeddingSend || d == embeddingPaused }

// passedOver reports whether the search for work goes past the whole database of such a
// node, without looking at its nodes.
func (d embeddingDecision) passedOver() bool { return d == embeddingStopped || d == embeddingOff }

// decideEmbedding is the one decision about automatic embedding. Everything that selects,
// counts or sends a node or relationship asks it: the embed queue (EmbedWorker.decide) and
// relationship search. What is embedded at all is the storage's rule, by which it also
// keeps the pending index (storage.BadgerEngine.AdmitsEmbedding), so the two can't differ.
// Without a node the answer is for the database as a whole, and for its relationships.
//
// Whether a node could be read is judged before (nodeGone). Questions and writes WITH
// EMBEDDING are requests of a caller and do not ask.
func (db *DB) decideEmbedding(database string, node *storage.Node) embeddingDecision {
	admission := storage.EmbeddingAdmitted
	if policies := db.embeddingPolicies(); policies != nil {
		admission = policies.AdmitsEmbedding(database, node)
	} else if node != nil && !storage.NodeNeedsEmbedding(node) {
		admission = storage.EmbeddingExcluded
	}
	var unusable error
	if catalog := db.embedStoreCatalog.Load(); catalog != nil {
		_, unusable = catalog.BackgroundGraphStore(database)
	}
	switch {
	case admission == storage.EmbeddingExcluded:
		return embeddingLeftOut
	case unusable != nil:
		// Also if there is no such database. The nodes of a dropped one are gone, which the
		// queue is told (nodesGone); those of an offline import wait here for the database to
		// be created over them.
		return embeddingStopped
	case admission == storage.EmbeddingSwitchedOff:
		return embeddingOff
	case db.embeddingPause.paused.Load():
		return embeddingPaused
	}
	return embeddingSend
}

func (db *DB) decideNodeEmbedding(id storage.NodeID, node *storage.Node) embeddingDecision {
	database, ok := db.EmbeddingDatabaseOfNodeID(id)
	if !ok {
		return embeddingLeftOut
	}
	return db.decideEmbedding(database, node)
}

// searchAnew has the search for work look again for nodes that it has passed over.
func searchAnew(engine storage.Engine) {
	if store := unwrapToBadgerEngine(engine); store != nil {
		store.InvalidatePendingEmbeddingsIndex()
	}
}

// databaseStatusChanged is told by the catalog (multidb.DatabaseManager.OnStatusChange).
// For a database that can't be used any more it returns when no request can leave for it.
// One that can be used from now on has its waiting nodes and relationships taken up.
func (db *DB) databaseStatusChanged(database string, online bool) {
	queue := db.GetEmbedQueue()
	if !online {
		if queue != nil {
			queue.awaitQuestions()
		}
		return
	}
	// The search for work has passed over them and looks at its other candidates first.
	if catalog := db.embedStoreCatalog.Load(); catalog != nil {
		if engine, err := catalog.OpenGraphStore(database); err == nil {
			searchAnew(engine)
		}
	}
	if queue != nil {
		queue.turns.ask()
		queue.signalAllWorkers()
	}
	db.wakeRelationshipEmbedding()
}

// decide is the decision for a node of this queue; node is nil if only its ID is at hand.
// A queue without a database asks its own settings.
func (ew *EmbedWorker) decide(id storage.NodeID, node *storage.Node) embeddingDecision {
	if decision := ew.embeddingAdmission.Load(); decision != nil {
		return (*decision)(id, node)
	}
	switch {
	case node != nil && !storage.NodeNeedsEmbedding(node):
		return embeddingLeftOut
	case ew.pausedByAdministrator():
		return embeddingPaused
	}
	return embeddingSend
}

func (ew *EmbedWorker) setEmbeddingDecision(decision func(storage.NodeID, *storage.Node) embeddingDecision) {
	ew.embeddingAdmission.Store(&decision)
}
