package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// watchedEmbedder notes how often each text is sent. It can be told which texts may come at
// the moment; it notes every other one, also a piece of one, as a breach.
type watchedEmbedder struct {
	fixedSearchEmbedder
	guard    sync.Mutex
	texts    map[string]int
	allowed  []string // a text must hold one of these; nil allows all
	breaches []string
	refuses  string
}

func (e *watchedEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	e.guard.Lock()
	defer e.guard.Unlock()
	for _, text := range texts {
		e.texts[text]++
		if e.allowed != nil && !slices.ContainsFunc(e.allowed, func(allowed string) bool { return strings.Contains(text, allowed) }) {
			e.breaches = append(e.breaches, text)
		}
		if e.refuses != "" && strings.Contains(text, e.refuses) {
			return nil, errors.New("refused")
		}
	}
	return e.fixedSearchEmbedder.EmbedBatch(ctx, texts)
}

func (e *watchedEmbedder) set(refuses string, allowed ...string) {
	e.guard.Lock()
	defer e.guard.Unlock()
	e.allowed, e.refuses = allowed, refuses
}

func (e *watchedEmbedder) sent(what string) (count int) {
	e.guard.Lock()
	defer e.guard.Unlock()
	for text, times := range e.texts {
		if strings.Contains(text, what) {
			count += times
		}
	}
	return count
}

func (e *watchedEmbedder) breached() []string {
	e.guard.Lock()
	defer e.guard.Unlock()
	return slices.Clone(e.breaches)
}

type permittedCaller struct{}

func (permittedCaller) RevalidateEmbeddingJob(context.Context, []*storage.Node) error { return nil }

// waysServer is a server as New makes it, on a store that it can be started on again. The
// ways use the databases "data" and "caller", which the reason concerns. "last" is not.
type waysServer struct {
	*testing.T
	dir, layout string
	excluded    []string
	db          *nornicdb.DB
	server      *Server
	provider    *watchedEmbedder
	controls    int
	refused     bool // the way that runs is
}

var waysDatabases = []string{"data", "caller"}

func (s *waysServer) open() {
	config := serverTestDatabaseConfig()
	config.Database.DataDir = s.dir
	config.Database.AsyncWritesEnabled = false
	config.Memory.DecayEnabled = false
	config.Memory.AutoLinksEnabled = false
	config.Memory.EmbeddingEnabled = true
	config.Memory.EmbeddingDimensions = s.provider.Dimensions()
	config.Memory.SearchRelationshipsEnabled = true
	config.EmbeddingWorker.BatchDelay = 0
	config.EmbeddingWorker.TriggerDebounceDelay = 0
	config.EmbeddingWorker.ExcludedLabels = s.excluded
	db, err := nornicdb.Open(s.dir, config)
	require.NoError(s, err)
	settings := DefaultConfig()
	settings.EmbeddingEnabled = false
	settings.Port = 0
	server, err := New(db, nil, settings)
	require.NoError(s, err)
	s.db, s.server = db, server
	db.SetEmbedConfigForDB(nil)
	if s.controls == 0 {
		layout := multidb.StorageShared
		if s.layout == "own store" {
			layout = multidb.StorageIsolated
		}
		for name, layout := range map[string]string{"data": layout, "caller": layout, "last": multidb.StorageShared} {
			require.NoError(s, server.dbManager.CreateDatabase(s.Context(), multidb.DatabaseCreateRequest{Name: name, Options: map[string]string{multidb.OptionStorageLayout: layout}}))
			s.setting(name, "db.nornic.embedding.enabled", "true")
		}
	}
	require.True(s, db.SetEmbedder(s.provider))
}

func (s *waysServer) close() {
	stopTestServer(s.T, s.server)
	require.NoError(s, s.db.Close())
}

// setting goes by the route, so it is kept in the server's store.
func (s *waysServer) setting(database, name, value string) {
	response := makeRequest(s.T, s.server, http.MethodPatch, "/admin/databases/"+database+"/config", map[string]any{"overrides": map[string]string{name: value}}, "")
	require.Equal(s, http.StatusOK, response.Code, response.Body.String())
}

func (s *waysServer) view(database string) storage.Engine {
	view, err := s.server.dbManager.GetStorage(database)
	require.NoError(s, err)
	return view
}

func (s *waysServer) run(statement string) {
	response := makeRequest(s.T, s.server, http.MethodPost, "/db/data/tx/commit", map[string]any{"statements": []map[string]any{{"statement": statement}}}, "")
	require.Contains(s, response.Body.String(), `"errors":[]`, statement)
}

func (s *waysServer) paused(paused bool) {
	_, err := s.db.SetEmbeddingPaused(s.Context(), paused)
	require.NoError(s, err)
}

func (s *waysServer) status(status string) {
	for _, database := range waysDatabases {
		require.NoError(s, s.server.dbManager.SetDatabaseStatus(s.Context(), database, status))
	}
}

func (s *waysServer) create(database, id, text string, labels []string, vectors ...[]float32) {
	_, err := s.view(database).CreateNode(s.Context(), &storage.Node{ID: storage.NodeID(id), Labels: labels, Properties: map[string]any{"content": text}, ChunkEmbeddings: vectors})
	require.NoError(s, err)
}

// createEmbedded has the server make the vector. With an excluded label it comes with the node.
func (s *waysServer) createEmbedded(database, id, text string, labels []string) {
	if slices.Contains(labels, "Secret") {
		s.create(database, id, text, labels, make([]float32, s.provider.Dimensions()))
		return
	}
	s.create(database, id, text, labels)
	s.db.GetEmbedQueue().TriggerImmediate()
	require.Eventually(s, func() bool { return hasEmbedding(s.T, s.view(database), id) }, 20*time.Second, 5*time.Millisecond)
}

func (s *waysServer) goesOn() {
	s.controls++
	control := fmt.Sprintf("control %d.", s.controls)
	s.create("last", fmt.Sprintf("n%d", s.controls), control, []string{"Doc"})
	s.db.GetEmbedQueue().TriggerImmediate()
	require.Eventually(s, func() bool { return s.provider.sent(control) == 1 && s.db.GetEmbedQueue().Stats().InFlight == 0 }, 20*time.Second, 5*time.Millisecond)
}

// waysReasons are what can hold a text back. A label holds it back for good.
var waysReasons = map[string]struct {
	labels   []string
	excluded []string // for the server
	begin    func(*waysServer)
	hold     func(*waysServer) // after the ways of a running database are gone
	end      func(*waysServer)
}{
	"label excluded server-wide": {labels: []string{"Doc", "Secret"}, excluded: []string{"Secret"}},
	"label excluded in the database": {labels: []string{"Doc", "Secret"}, begin: func(s *waysServer) {
		for _, database := range waysDatabases {
			s.setting(database, "db.nornic.embedding.labels.exclude", "Secret")
			if s.dir == "" {
				s.db.SetEmbeddingLabelPolicy(database, nil, []string{"Secret"})
			}
		}
		if s.dir != "" { // it takes effect at the next start
			s.close()
			s.controls++
			s.open()
		}
	}},
	"database off": {
		begin: func(s *waysServer) {
			for _, database := range waysDatabases {
				s.setting(database, "db.nornic.embedding.enabled", "false")
			}
		},
		end: func(s *waysServer) {
			for _, database := range waysDatabases {
				s.setting(database, "db.nornic.embedding.enabled", "true")
			}
		},
	},
	// No statement reaches a stopped database, so those come before, during a pause.
	"database stopped": {
		begin: func(s *waysServer) { s.paused(true) },
		hold: func(s *waysServer) {
			s.status("offline")
			s.paused(false)
		},
		end: func(s *waysServer) { s.status("online") },
	},
	"server paused": {
		begin: func(s *waysServer) { s.paused(true) },
		end:   func(s *waysServer) { s.paused(false) },
	},
}

// embeddingWay is one of embeddingWays. before runs while nothing is held back, run while
// the reason holds. stored runs last: it writes into the store itself, as a replicated
// write does, also of a stopped database.
type embeddingWay struct {
	name           string
	before, run    func(s *waysServer, labels []string, text string)
	stored         func(s *waysServer, store map[string]storage.Engine, labels []string, text string)
	relationship   bool // it has no labels, so no label holds it back: the only cells that are left out
	callerIsNeeded bool // a caller has asked for it, which does not outlive the server
	onDiskOnly     bool // the server does not do it in memory and in a cluster
}

// refused reports whether the server does not take the request, and leaves the node as it
// is. Then its text is not sent when the reason has ended either.
func (way embeddingWay) refused(layout, reason string) bool {
	return way.callerIsNeeded && reason == "database off" || way.onDiskOnly && (layout == "memory" || layout == "cluster")
}

// embeddingWays are the ways by which a text comes to the queue or to relationship search.
var embeddingWays = []embeddingWay{
	{name: "regenerated by a caller", callerIsNeeded: true,
		before: func(s *waysServer, labels []string, text string) {
			s.createEmbedded("caller", "a", text, labels)
		},
		run: func(s *waysServer, _ []string, _ string) {
			_, err := s.db.RegenerateDatabaseEmbeddingsForCaller(s.Context(), "caller", permittedCaller{})
			require.NoError(s, err)
			if s.refused {
				require.True(s, hasEmbedding(s.T, s.view("caller"), "a"))
			}
		}},
	{name: "regenerated", onDiskOnly: true,
		before: func(s *waysServer, labels []string, text string) {
			s.createEmbedded("data", "regenerated", text, labels)
		},
		run: func(s *waysServer, _ []string, _ string) {
			response := makeRequest(s.T, s.server, http.MethodPost, "/nornicdb/embed/trigger?regenerate=true&database=data", nil, "")
			require.Equal(s, http.StatusAccepted, response.Code, response.Body.String())
			if s.refused { // it answers before it tries
				time.Sleep(time.Second)
				require.True(s, hasEmbedding(s.T, s.view("data"), "regenerated"))
				return
			}
			require.Eventually(s, func() bool { return !hasEmbedding(s.T, s.view("data"), "regenerated") }, 20*time.Second, 5*time.Millisecond)
		}},
	{name: "created", run: func(s *waysServer, labels []string, text string) { s.create("data", "create", text, labels) }},
	{name: "created by a statement", run: func(s *waysServer, labels []string, text string) {
		s.run(fmt.Sprintf("CREATE (:%s {content: '%s'})", strings.Join(labels, ":"), text))
	}},
	{name: "copied",
		before: func(s *waysServer, labels []string, _ string) {
			s.createEmbedded("data", "original", "original", labels)
		},
		run: func(s *waysServer, labels []string, text string) {
			s.run(fmt.Sprintf("MATCH (a {content: 'original'}) CREATE (b:%s) SET b = properties(a), b.content = '%s'", strings.Join(labels, ":"), text))
		}},
	{name: "imported", run: func(s *waysServer, labels []string, text string) {
		require.NoError(s, s.view("data").BulkCreateNodes(s.Context(), []*storage.Node{{ID: "import", Labels: labels, Properties: map[string]any{"content": text}}}))
	}},
	{name: "updated",
		before: func(s *waysServer, labels []string, _ string) {
			s.createEmbedded("data", "update", "old", labels)
		},
		run: func(s *waysServer, labels []string, text string) {
			require.NoError(s, s.view("data").UpdateNode(s.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: "update", Labels: labels, Properties: map[string]any{"content": text}}}))
		}},
	{name: "labeled",
		before: func(s *waysServer, _ []string, _ string) {
			s.createEmbedded("data", "labeled", "to be labeled", []string{"Doc"})
		},
		run: func(s *waysServer, labels []string, text string) {
			s.run(fmt.Sprintf("MATCH (n:Doc {content: 'to be labeled'}) SET n:%s, n.content = '%s'", strings.Join(labels, ":"), text))
		}},
	{name: "written into the store", stored: func(s *waysServer, store map[string]storage.Engine, labels []string, text string) {
		_, err := store["data"].CreateNode(s.Context(), &storage.Node{ID: "data:stored", Labels: labels, Properties: map[string]any{"content": text}})
		require.NoError(s, err)
	}},
	{name: "found by a scan", stored: func(s *waysServer, store map[string]storage.Engine, labels []string, text string) {
		_, err := store["data"].CreateNode(s.Context(), &storage.Node{ID: "data:scan", Labels: labels, Properties: map[string]any{"content": text}})
		require.NoError(s, err)
		engine := storage.UnwrapEngine(store["data"]).(*storage.BadgerEngine)
		// Its marker is lost. Those of the other ways stay. A node that is held back by its
		// database or its label has none.
		var others []storage.NodeID
		for {
			found, err := storage.FindEmbeddingCandidate(s.Context(), engine)
			require.NoError(s, err)
			if found == nil {
				break
			}
			require.True(s, engine.MarkNodeEmbedded(found.EmbeddingMark()))
			if found.ID == "data:scan" {
				break
			}
			others = append(others, found.ID)
		}
		for _, id := range others {
			engine.AddToPendingEmbeddings(id)
		}
		if s.layout == "memory" {
			// No start looks for it. The queue does so every 15 minutes, by this.
			_, err := storage.RefreshPendingEmbeddings(s.Context(), store["data"])
			require.NoError(s, err)
		}
	}},
	{name: "written as a relationship", relationship: true, run: func(s *waysServer, _ []string, text string) {
		s.run(fmt.Sprintf("CREATE (:A {embedding_skipped: true})-[:CITES {content: '%s'}]->(:B {embedding_skipped: true})", text))
	}},
}

// Every way by which a text can come to the provider, against every reason to hold it
// back, on every kind of server. While the reason holds, the provider gets no other text
// than those of the database "last", also after a start and after a restore. (A server in
// memory has neither: its data ends with it, and its backup holds the default database
// only.) When it ends,
// each text is sent once, and nothing has to wake the server for that: the test does not
// search, does not trigger and does not repeat. A node that has failed before waits all the
// while; finding it again must open no other way.
func TestNoTextPassesTheDecision(t *testing.T) {
	for _, layout := range []string{"shared store", "own store", "memory", "cluster"} {
		for _, name := range slices.Sorted(maps.Keys(waysReasons)) {
			t.Run(layout+"/"+name, func(t *testing.T) {
				reason := waysReasons[name]
				s := &waysServer{T: t, layout: layout, excluded: reason.excluded, provider: &watchedEmbedder{texts: map[string]int{}}}
				if layout != "memory" {
					s.dir = t.TempDir()
				}
				t.Setenv("NORNICDB_EMBEDDING_LABELS_EXCLUDE", strings.Join(reason.excluded, ","))
				if layout == "cluster" {
					for key, value := range map[string]string{
						"MODE": "ha_standby", "HA_ROLE": "primary", "HA_PEER_ADDR": "127.0.0.1:1", "HA_SYNC_MODE": "async", "HA_AUTO_FAILOVER": "false",
						"NODE_ID": "ways", "BIND_ADDR": "127.0.0.1:0", "ADVERTISE_ADDR": "127.0.0.1:0", "DATA_DIR": filepath.Join(s.dir, "replication"),
						"REPLICATION_SECRET": "", "TLS_ENABLED": "false", "RAFT_BOOTSTRAP": "true", "RAFT_PEERS": "", "REGION_ID": "ways",
					} {
						t.Setenv("NORNICDB_CLUSTER_"+key, value)
					}
				}
				s.open()
				t.Cleanup(func() { stopTestServer(t, s.server); _ = s.db.Close() })
				labels := reason.labels
				if labels == nil {
					labels = []string{"Doc"}
				}
				ways := slices.DeleteFunc(slices.Clone(embeddingWays), func(way embeddingWay) bool { return way.relationship && reason.labels != nil })
				text := func(way string) string { return "secret, " + way + "." }
				for _, way := range ways {
					if way.before != nil {
						way.before(s, labels, text(way.name))
					}
				}
				s.provider.set("fails")
				s.create("data", "0failed", "fails", []string{"Doc"})
				s.db.GetEmbedQueue().TriggerImmediate()
				require.Eventually(t, func() bool { return s.provider.sent("fails") > 0 && s.db.GetEmbedQueue().Stats().InFlight == 0 }, 20*time.Second, 5*time.Millisecond)

				already := map[string]int{} // what is regenerated was sent before
				for _, way := range ways {
					already[way.name] = s.provider.sent(text(way.name))
				}
				before := s.provider.sent("secret")
				if reason.begin != nil {
					reason.begin(s)
				}
				store := map[string]storage.Engine{}
				for _, database := range waysDatabases {
					engine, err := s.server.dbManager.OpenGraphStore(database)
					require.NoError(t, err)
					store[database] = engine
				}
				allowed := []string{"control"}
				if reason.labels != nil { // the failed node has none that is excluded
					allowed = append(allowed, "fails")
				}
				s.provider.set("fails", allowed...)
				for _, way := range ways {
					if way.run != nil {
						s.refused = way.refused(layout, name)
						way.run(s, labels, text(way.name))
					}
				}
				time.Sleep(600 * time.Millisecond) // relationship search takes the write up
				if reason.hold != nil {
					reason.hold(s)
				}
				for _, way := range ways {
					if way.stored != nil {
						way.stored(s, store, labels, text(way.name))
					}
				}
				held := func(when string) {
					if name != "server paused" {
						s.goesOn()
					}
					time.Sleep(2500 * time.Millisecond) // the failed node is due, and the server looks at the search of its databases
					require.Empty(t, s.provider.breached(), when)
					require.Equal(t, before, s.provider.sent("secret"), when)
				}
				held("while it holds")
				if layout != "memory" {
					s.controls++
					s.close()
					s.open()
					held("after a start")
					backup := filepath.Join(t.TempDir(), "backup")
					require.NoError(t, s.db.Backup(t.Context(), backup))
					require.NoError(t, s.db.Restore(t.Context(), backup))
					held("after a restore")
				}
				if reason.end == nil {
					return
				}
				s.provider.set("")
				reason.end(s)
				want := func(way embeddingWay) int {
					if way.refused(layout, name) {
						return already[way.name]
					}
					return already[way.name] + 1
				}
				missing := func() (missing []string) {
					for _, way := range ways {
						if s.provider.sent(text(way.name)) < want(way) && !(way.callerIsNeeded && layout != "memory") {
							missing = append(missing, way.name)
						}
					}
					return missing
				}
				for began := time.Now(); len(missing()) != 0 && time.Since(began) < 20*time.Second; {
					time.Sleep(20 * time.Millisecond)
				}
				require.Empty(t, missing(), "not sent when it had ended")
				if layout != "memory" && name != "database off" { // what a caller has asked for is listed as failed until it is asked for again
					require.Eventually(t, func() bool {
						failures, err := s.db.EmbeddingFailures(t.Context(), 0)
						return err == nil && len(failures) == 1 && failures[0].NodeID == "caller:a"
					}, 20*time.Second, 10*time.Millisecond)
					retried, err := s.db.RetryEmbeddingFailures(t.Context(), nil)
					require.NoError(t, err)
					require.Equal(t, 1, retried)
				}
				require.Eventually(t, func() bool { return s.db.PendingEmbeddingsCount() == 0 }, 20*time.Second, 10*time.Millisecond)
				time.Sleep(300 * time.Millisecond)
				for _, way := range ways {
					require.Equal(t, want(way), s.provider.sent(text(way.name)), way.name)
				}
			})
		}
	}
}
