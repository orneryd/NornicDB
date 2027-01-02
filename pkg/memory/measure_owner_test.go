package memory_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// memoryReaders is every function of the product that reads how much memory the process or
// its container uses, or what its limit is, and the question it answers with that. Whether
// memory is short, and how much room there is, has one owner: RuntimeBudget and
// Policy.retainedBudget in retained.go. A new function here is a second measure, unless it
// answers another question.
var memoryReaders = map[string]string{
	"pkg/memory/retained.go:runtimeBudget":                         "OWNER: the runtime's limit, and what is needed of it",
	"pkg/memory/retained.go:readMemory":                            "OWNER: what a collection cannot give back",
	"pkg/memory/policy.go:CgroupSample":                            "OWNER: the reading of the application's limit",
	"pkg/memory/policy_recovery.go:releaseHeapPages":               "gives pages back, reads nothing",
	"pkg/config/cgroup_memory.go:MemoryConfig.ResolveRuntimeLimit": "how high the limit is set at the start",
	"pkg/config/cgroup_memory.go:environmentMemoryLimit":           "how high the limit is set at the start",
	"pkg/config/config.go:MemoryConfig.ApplyRuntimeMemory":         "sets the limit",
	"pkg/storage/node_selection_workers.go:collectionDue":          "when the next collection begins, so that helpers end before it; not whether memory is short",
	"pkg/cypher/antlr/prediction.go:parserDFAStateLimit":           "how large the parser's tables may grow: a share of the limit, whatever is in use",
	"pkg/heimdall/metrics.go:MetricsCollector.Collect":             "shown only",
	"pkg/heimdall/metrics.go:MetricsCollector.Runtime":             "shown only",
	"pkg/heimdall/metrics.go:RealMetricsReader.Runtime":            "shown only",
	"pkg/server/server_heimdall.go:heimdallMetricsReader.Runtime":  "shown only",
	"pkg/server/server_helpers.go:getMemoryUsageMB":                "shown only",
	"plugins/heimdall/plugin.go:WatcherPlugin.Metrics":             "shown only",
	"plugins/heimdall/plugin.go:WatcherPlugin.PrePrompt":           "shown only",
	"apoc/log/log.go:Memory":                                       "shown only",
}

// roomAskers is every function outside this package that asks its owner for room, or how
// much is left, and what it decides by the answer.
var roomAskers = map[string]string{
	"pkg/cypher/range_semantics.go:rangeCeiling RuntimeLiveHeapHeadroom":               "how large a list range() may build",
	"pkg/cypher/range_semantics.go:rangeCeiling RuntimeBudget":                         "the same: no more than half of the limit",
	"pkg/search/build_write_queue.go:Service.beginBuildWrites RuntimeLiveHeapHeadroom": "how much an index build may queue",
	"pkg/search/fulltext_retention.go:Service.documentOwner RegisterRetainedCache":     "names the full-text copies that can go",
}

func TestMemoryIsMeasuredInOnePlace(t *testing.T) {
	reads := map[string][]string{
		"runtime":                                {"ReadMemStats"},
		"runtime/metrics":                        {"Read"},
		"runtime/debug":                          {"SetMemoryLimit", "ReadGCStats", "FreeOSMemory"},
		"github.com/orneryd/nornicdb/pkg/config": {"DetectCgroupMemoryUsage", "DetectCgroupMemoryHeadroom", "DetectCgroupMemoryLimit", "DetectCgroupFileCache"},
		"github.com/orneryd/nornicdb/pkg/memory": {"RuntimeBudget", "RuntimeLiveHeapHeadroom", "RegisterRetainedCache", "ReleaseRetainedCaches"},
	}
	root, err := filepath.Abs("../..")
	require.NoError(t, err)
	found, asked := map[string]bool{}, map[string]bool{}
	require.NoError(t, testfixture.WalkRepositoryTree(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		if entry.IsDir() {
			if name := entry.Name(); path != root && (strings.HasPrefix(name, ".") || name == "node_modules" || name == "testdata") || relative == "experiments" || relative == "internal/testutil" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		names := map[string][]string{} // what the package is called here
		for _, spec := range file.Imports {
			imported, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if functions := reads[imported]; functions != nil {
				name := imported[strings.LastIndex(imported, "/")+1:]
				if spec.Name != nil {
					name = spec.Name.Name
				}
				names[name] = functions
			}
		}
		for _, declaration := range file.Decls {
			ast.Inspect(declaration, func(node ast.Node) bool {
				hit := false
				switch node := node.(type) {
				case *ast.SelectorExpr:
					if name, ok := node.X.(*ast.Ident); ok {
						for _, function := range names[name.Name] {
							if function != node.Sel.Name {
								continue
							}
							if slices.Contains(reads["github.com/orneryd/nornicdb/pkg/memory"], function) {
								asked[relative+":"+declaredName(declaration)+" "+function] = true
							} else {
								hit = true
							}
						}
					}
				case *ast.CallExpr: // within pkg/config itself
					if name, ok := node.Fun.(*ast.Ident); ok && strings.HasPrefix(relative, "pkg/config/") {
						for _, function := range reads["github.com/orneryd/nornicdb/pkg/config"] {
							hit = hit || function == name.Name
						}
					}
				case *ast.BasicLit:
					// The files of the process and of its container. pkg/config reads the latter.
					for _, name := range []string{"/proc/self/", "/proc/meminfo", "sys/fs/cgroup", "memory.current", "memory.stat", "memory.max", "memory.high", "memory.usage_in_bytes", "memory.limit_in_bytes"} {
						hit = hit || node.Kind == token.STRING && strings.Contains(node.Value, name) && !strings.HasPrefix(relative, "pkg/config/")
					}
				}
				if hit {
					found[relative+":"+declaredName(declaration)] = true
				}
				return true
			})
		}
		return nil
	}))
	for place := range found {
		assert.Contains(t, memoryReaders, place, "a second measure of memory: ask memory.RuntimeBudget or a RetainedCache, or say here which other question it answers")
	}
	for place := range asked {
		assert.Contains(t, roomAskers, place, "another decision by the room that is left: say here which, or ask the one that makes it")
	}
	for place := range roomAskers {
		assert.Contains(t, asked, place, "gone: take it out of the list")
	}
	for place := range memoryReaders {
		assert.Contains(t, found, place, "gone: take it out of the list")
	}
}

func declaredName(declaration ast.Decl) string {
	function, ok := declaration.(*ast.FuncDecl)
	if !ok {
		return "(declaration)"
	}
	if function.Recv == nil {
		return function.Name.Name
	}
	receiver := function.Recv.List[0].Type
	if pointer, ok := receiver.(*ast.StarExpr); ok {
		receiver = pointer.X
	}
	if name, ok := receiver.(*ast.Ident); ok {
		return name.Name + "." + function.Name.Name
	}
	return function.Name.Name
}
