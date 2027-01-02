package storage

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// embeddingOwners is an inventory of names: the functions that use those by which a mark is
// written, a rule is published, or a scan begins, and how often ("what file function"). A new
// place fails the test. Let it go through the owner: writeMark by way of stageMark,
// correctPendingMarkers or MarkNodeEmbedded for a mark, updateEmbeddingLabelPolicy for a rule,
// embeddingTurns for a scan. The inventory proves no behavior: a second writer inside a listed
// function, or one without these names, is for the tests of the marks to catch.
var embeddingOwners = map[string]int{
	// the key of a mark is built
	"pendingEmbedKey embedding_marks.go writeMark":                              1, // the writer
	"pendingEmbedKey embedding_marks.go MarkNodeEmbedded":                       1, // compares the version
	"pendingEmbedKey badger_stats.go findNodeNeedingEmbedding":                  1, // reads the version
	"pendingEmbedKey badger_stats.go wrongPendingMarkers":                       1, // reads
	"pendingEmbedKey badger_stats.go correctPendingMarkers":                     1, // reads
	"pendingEmbedKey embedding_pending.go readPendingEmbeddingCountInScope":     1, // counts
	"prefixPendingEmbed badger.go":                                              1, // the name
	"prefixPendingEmbed badger_helpers.go pendingEmbedKey":                      1,
	"prefixPendingEmbed badger_pending_candidates.go skip":                      1, // reads
	"prefixPendingEmbed badger_pending_candidates.go load":                      1, // reads
	"prefixPendingEmbed badger_pending_candidates.go recordPendingEmbeddingKey": 1, // recognizes one
	"prefixPendingEmbed badger_stats.go wrongPendingMarkers":                    1, // reads
	"prefixPendingEmbed badger_backup.go deleteByPrefixHeld":                    1, // a database goes with its marks
	"prefixPendingEmbed key_families.go":                                        1,
	"prefixPendingEmbed key_families.go namespaceOwnsBadgerKey":                 1,
	"prefixPendingEmbed physical_cache_projection.go addPhysicalCacheKey":       1,
	// a mark is written
	"writeMark embedding_marks.go stageMark":                1, // a commit that writes the node
	"writeMark embedding_marks.go MarkNodeEmbedded":         1, // the queue has the node
	"writeMark badger_stats.go correctPendingMarkers":       1, // the stored node decides
	"writeMark badger_stats.go findNodeNeedingEmbedding":    1, // the stored node decides
	"writeMark badger_nodes.go removeNodeRecordKeys":        1, // the node goes
	"writeMark badger_node_deletion.go executeNodeDeletion": 1, // it is gone
	// a mark is made for the queue, so that it can take the one that the search has seen
	"embeddingMark node_runtime.go":                          1, // the field
	"embeddingMark embedding_marks.go foundBy":               1, // writes it
	"embeddingMark embedding_marks.go EmbeddingMark":         1, // reads it
	"foundBy badger_stats.go findNodeNeedingEmbedding":       1, // the search
	"foundBy badger_stats.go findNodeAndReadIt":              1, // hands it on with the node
	"foundBy namespaced.go findEmbeddingCandidate":           1, // hands on that of the store below
	"EmbeddingMark embedding_marks.go":                       1, // the type
	"EmbeddingMark embedding_marks.go NodeID":                1,
	"EmbeddingMark embedding_marks.go HasVersion":            1,
	"EmbeddingMark embedding_marks.go EmbeddingMark":         2, // makes one without a version, which takes nothing
	"EmbeddingMark embedding_marks.go foundBy":               1,
	"EmbeddingMark embedding_marks.go MarkNodeEmbedded":      1,
	"EmbeddingMark node_runtime.go":                          1,
	"EmbeddingMark badger_stats.go findNodeNeedingEmbedding": 1, // makes one with the version that it has read
	"EmbeddingMark badger_stats.go findNodeAndReadIt":        3, // hands it on, or has it taken
	"EmbeddingMark namespaced.go findEmbeddingCandidate":     1, // hands it on
	"EmbeddingMark namespaced.go MarkNodeEmbedded":           2, // hands it on
	"EmbeddingMark wal_engine.go MarkNodeEmbedded":           2, // hands it on
	// a rule is published
	"embeddingRules badger.go":                                                     1, // the pointer
	"embeddingRules badger_embed_gate.go embeddingPolicies":                        1, // reads
	"embeddingRules badger_embed_gate.go updateEmbeddingLabelPolicy":               1, // the publisher
	"updateEmbeddingLabelPolicy badger_embed_gate.go SetEmbeddingLabelPolicy":      1,
	"updateEmbeddingLabelPolicy badger_embed_gate.go SetDatabaseEmbeddingsEnabled": 1,
	// a scan begins or ends, a restore holds the workers
	"beginScan embed_queue_scan.go scanStores":    1,
	"endScan embed_queue_scan.go scanStores":      1,
	"turns embed_queue_scan.go beginScan":         1, // the state itself, under its lock
	"turns.holds embed_queue_scan.go turnLocked":  1, // reads
	"turns.running embed_queue_scan.go rest":      1, // reads
	"turns.hold embed_queue.go holdForRestore":    1,
	"turns.release embed_queue.go holdForRestore": 1,
	"turns.reset embed_queue.go Reset":            1,
}

func TestEachEmbeddingDecisionHasOneOwner(t *testing.T) {
	names := map[string]map[string]bool{
		"../storage":  {"pendingEmbedKey": true, "prefixPendingEmbed": true, "writeMark": true, "embeddingMark": true, "EmbeddingMark": true, "foundBy": true, "embeddingRules": true, "updateEmbeddingLabelPolicy": true},
		"../nornicdb": {"beginScan": true, "endScan": true},
	}
	state := map[string]bool{"hold": true, "release": true, "reset": true, "holds": true, "asked": true, "wanted": true, "running": true, "forAll": true, "ended": true, "failed": true}
	found := map[string]int{}
	for dir, watched := range names {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		require.NoError(t, err)
		require.NotEmpty(t, files)
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			source, err := os.ReadFile(path)
			require.NoError(t, err)
			file, err := parser.ParseFile(token.NewFileSet(), path, source, parser.SkipObjectResolution)
			require.NoError(t, err)
			for _, declaration := range file.Decls {
				where := filepath.Base(path)
				function, isFunction := declaration.(*ast.FuncDecl)
				if isFunction {
					where += " " + function.Name.Name
				}
				direct := map[ast.Expr]bool{}
				ast.Inspect(declaration, func(node ast.Node) bool {
					switch node := node.(type) {
					case *ast.SelectorExpr:
						if base, ok := node.X.(*ast.SelectorExpr); ok && base.Sel.Name == "turns" {
							direct[base] = true
							if state[node.Sel.Name] {
								found["turns."+node.Sel.Name+" "+where]++
							}
						}
						if node.Sel.Name == "turns" && !direct[node] {
							found["turns "+where]++
						}
					case *ast.Ident:
						if watched[node.Name] && (!isFunction || function.Name != node) {
							found[node.Name+" "+where]++
						}
					}
					return true
				})
			}
		}
	}
	var wrong []string
	for place := range maps.Keys(found) {
		if found[place] != embeddingOwners[place] {
			wrong = append(wrong, fmt.Sprintf("%s: %d, not %d", place, found[place], embeddingOwners[place]))
		}
	}
	for place := range embeddingOwners {
		if found[place] == 0 {
			wrong = append(wrong, place+": gone")
		}
	}
	slices.Sort(wrong)
	require.Empty(t, wrong, "%s", strings.Join(wrong, "\n"))
}
