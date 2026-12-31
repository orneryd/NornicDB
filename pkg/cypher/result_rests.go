package cypher

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/fabric"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// resultRests is what the result of a statement rests on besides its key: the other databases
// that a part of it reads, and the states of full-text indexes that it shows. The text of the
// statement cannot tell, because a statement can be a parameter of another one. So it is noted
// where it is fetched (noteDatabase, noteFulltextStates), for the statement that fetches it and
// for all that run it, in the state before it is used.
//
// The result is kept with its notes, and holds as long as each of them is the present state
// (restsHold): first of all when the statement ends, and at every look-up.
type resultRests struct {
	databases      []usedDatabase
	fulltextStates []usedFulltextStates
}

// none reports a result that rests on its key alone.
func (r resultRests) none() bool { return len(r.databases)+len(r.fulltextStates) == 0 }

// usedFulltextStates says that a part of a statement has shown whether full-text indexes of a
// database are ready. It is no part of databaseState: nothing but a list of indexes shows it, and
// every other answer holds when it changes, that of the search for which a copy is prepared too.
type usedFulltextStates struct {
	database           string // whose search it is (searchOf)
	instance, revision uint64
}

func fulltextStatesOf(database string, searched *search.Service) usedFulltextStates {
	return usedFulltextStates{database: database, instance: searched.Instance(), revision: searched.FulltextStateRevision()}
}

// noteFulltextStates is to be called before the state of a full-text index is read from searched,
// the search of this executor.
func (e *StorageExecutor) noteFulltextStates(ctx context.Context, searched *search.Service) {
	keptStatements(ctx, func(notes *resultNotes) {
		notes.take(resultRests{fulltextStates: []usedFulltextStates{fulltextStatesOf(e.searchDatabase, searched)}})
	})
}

// databaseState is what an answer computed from a database rests on: the revisions of its graph
// and of its schema, its search service, and the revision of that service's index, which follows the graph a moment
// later. The instance tells a replacement service (a reset or restore of the database's search)
// from the one it replaced, whose revisions it would otherwise repeat.
type databaseState struct {
	graph, schema, search, searchIndex uint64
}

// databaseStateOf reads the state of the database that has graph and is searched by searched
// (nil: no search). known is false when nothing tells its changes: the graph has no revision, as
// on another server, or a part of it cannot be read. Its results are not kept then, nor given.
func databaseStateOf(graph any, searched *search.Service) (state databaseState, known bool) {
	state = databaseState{search: searched.Instance(), searchIndex: searched.IndexRevision()}
	var schemaErr, graphErr error
	state.schema, schemaErr = storage.ReadSchemaRevision(graph)
	state.graph, known, graphErr = storage.ReadGraphMutationVersion(graph)
	return state, known && schemaErr == nil && graphErr == nil
}

// key is the state as a part of the key of a kept result.
func (s databaseState) key() string {
	return ":graph:" + strconv.FormatUint(s.graph, 10) + ":schema:" + strconv.FormatUint(s.schema, 10) + ":search:" + strconv.FormatUint(s.search, 10) + ":" + strconv.FormatUint(s.searchIndex, 10)
}

// selectedStateOf is databaseStateOf of a database that a statement selects, with the search
// that its executor gets there (cloneWithStorage).
func (e *StorageExecutor) selectedStateOf(selected any) (databaseState, bool) {
	graph, ok := selected.(storage.Engine)
	if !ok {
		return databaseState{}, false
	}
	if isCompositeRoot(graph) {
		return databaseStateOf(graph, nil) // each part has its own
	}
	return databaseStateOf(graph, e.searchOf(storageDatabaseName(graph)))
}

// usedDatabase is a database as a part of a statement has read it.
type usedDatabase struct {
	name, statement string // what the part has selected, and with which text
	scope           *multidb.StatementCacheScope
	database        string // that the name stood for
	state           databaseState
}

// resultNotes is where the notes of a statement are taken while it runs.
type resultNotes struct {
	mu    sync.Mutex
	once  atomic.Bool // and cannot be, so nothing more is noted
	rests resultRests
}

// keptStatements calls visit with the notes of the statement of ctx and of those that run it, as
// far as their results are to be kept.
func keptStatements(ctx context.Context, visit func(*resultNotes)) {
	statement, _ := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	for statement != nil {
		if notes := statement.notes.Load(); notes != nil && !notes.once.Load() {
			visit(notes)
		}
		statement, _ = statement.Context.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	}
}

// noteDatabase notes graph, which a part of the statement of ctx has selected by name and is
// about to read; database is what the name stands for. It is to be called before a transaction
// is opened there: what the part reads is that version or a later one, never an older.
func (e *StorageExecutor) noteDatabase(ctx context.Context, name, statement, database string, graph storage.Engine) {
	var rests resultRests
	keptStatements(ctx, func(notes *resultNotes) {
		if rests.databases == nil {
			used := usedDatabase{name: name, statement: statement, database: database}
			if physical := storage.DatabaseOf(graph); physical != "" {
				used.database = physical // a part of a composite database
			}
			var known bool
			var err error
			if used.state, known = e.selectedStateOf(graph); !known {
				notes.cannotKeep()
				return
			}
			// The scope ends when the name gets another database. Without a manager there is one
			// store, whose versions go on when a database in it is dropped and made again.
			if e.dbManager != nil {
				resolver, ok := e.dbManager.(statementCacheScopeResolver)
				if ok {
					used.scope, err = resolver.StatementCacheScope(name)
				}
				if used.scope == nil || err != nil {
					notes.cannotKeep()
					return
				}
			}
			if badger := unwrapBadgerEngine(graph); badger != nil && badger.IsDecayEnabled() {
				notes.cannotKeep() // it depends on the time
				return
			}
			rests.databases = []usedDatabase{used}
		}
		notes.take(rests)
	})
}

func (n *resultNotes) cannotKeep() { n.once.Store(true) }

// remoteStatementPolicy is readRemoteStatementPolicy for a part of the statement of ctx that is
// about to run on another server. Nothing here can tell when the data there change, so no result
// that rests on them is kept. A dynamic USE is resolved by now.
func remoteStatementPolicy(ctx context.Context, query string) (fabric.RemoteStatementPolicy, error) {
	keptStatements(ctx, (*resultNotes).cannotKeep)
	return readRemoteStatementPolicy(ctx, query)
}

// take adds what is not noted yet. What is noted already in another state has changed while the
// statement runs, so its result cannot be kept. The notes of a long statement beside a writer
// would grow with every part of it otherwise.
func (n *resultNotes) take(rests resultRests) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, used := range rests.databases {
		if slices.ContainsFunc(n.rests.databases, func(noted usedDatabase) bool {
			return noted.database == used.database && noted.state != used.state
		}) {
			n.cannotKeep()
			return
		}
		if !slices.Contains(n.rests.databases, used) {
			n.rests.databases = append(n.rests.databases, used)
		}
	}
	for _, used := range rests.fulltextStates {
		if slices.Contains(n.rests.fulltextStates, used) {
			continue
		}
		if slices.ContainsFunc(n.rests.fulltextStates, func(noted usedFulltextStates) bool { return noted.database == used.database }) {
			n.cannotKeep()
			return
		}
		n.rests.fulltextStates = append(n.rests.fulltextStates, used)
	}
}

// taken returns the notes, and whether the result can be kept with them.
func (n *resultNotes) taken() (rests resultRests, keeps bool) {
	if n == nil {
		return resultRests{}, false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return resultRests{databases: slices.Clip(n.rests.databases), fulltextStates: slices.Clip(n.rests.fulltextStates)}, !n.once.Load()
}

// restsHold reports whether everything in rests is in the same state now, and can be asked now
// by the statement of ctx as by a new one.
func (e *StorageExecutor) restsHold(ctx context.Context, rests resultRests) bool {
	for _, used := range rests.databases {
		if !used.scope.Valid() || e.authorizeSelectedDatabase(ctx, used.name, used.statement) != nil {
			return false
		}
		if state, known := e.stateOfDatabase(ctx, used.database); !known || state != used.state {
			return false
		}
	}
	for _, used := range rests.fulltextStates {
		if searched := e.searchOf(used.database); searched == nil || fulltextStatesOf(used.database, searched) != used {
			return false
		}
	}
	return true
}

// stateOfDatabase is the state of a database that this executor can select.
func (e *StorageExecutor) stateOfDatabase(ctx context.Context, database string) (databaseState, bool) {
	var graph any
	if e.dbManager != nil {
		selected, err := e.dbManager.GetStorageForUse(database, GetAuthTokenFromContext(ctx))
		if err != nil {
			return databaseState{}, false
		}
		graph = selected
	} else if scoped, ok := e.storage.(*storage.NamespacedEngine); ok {
		graph = storage.NewNamespacedEngine(scoped.GetInnerEngine(), database)
	} else {
		return databaseState{}, false
	}
	return e.selectedStateOf(graph)
}
