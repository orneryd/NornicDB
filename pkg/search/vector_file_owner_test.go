package search

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What happens to the files of a vector store, and to the codes that go with them, has one
// owner each. The codes file itself is closed (internal/rowcodes): the compiler refuses who
// would set its states. For what is left this guard reads the source with its types: a field
// is found whatever its store is called, and a function whoever calls it. A new place fails:
// it has to go through the owner, or be reviewed and listed here.

// storeFieldWriters are the functions that set a field of VectorFileStore.
var storeFieldWriters = map[string][]string{
	"codes":     {"VectorFileStore.useCodesLocked"},
	"committed": {"VectorFileStore.noteContentLocked"},
	"layout":    {"VectorFileStore.installCheckpointLocked"},
}

// storeFieldUsers are the functions that use a field of VectorFileStore at all, or the file of
// a save or a lease. Who gets hold of a path or an open file can do everything with it.
var storeFieldUsers = map[string][]string{
	"codes":                        {"VectorFileStore.beginRowCodes", "VectorFileStore.loseRowCodesLocked", "VectorFileStore.missingRowCodes", "VectorFileStore.moveRowCodesLocked", "VectorFileStore.replaceCheckpointLocked", "VectorFileStore.rowCodeStatus", "VectorFileStore.useCodesLocked", "rowPass.block", "vectorCheckpointCapture.publish"},
	"file":                         {"VectorFileStore.Close", "VectorFileStore.CompactIfNeeded", "VectorFileStore.Load", "VectorFileStore.Sync", "VectorFileStore.addNormalized", "VectorFileStore.captureCheckpoint", "VectorFileStore.checkpointHealthLocked", "VectorFileStore.iterateChunked", "VectorFileStore.lockQueryRead", "VectorFileStore.newMappedReadLeaseLocked", "VectorFileStore.newRowFailure", "VectorFileStore.readHeader", "VectorFileStore.readRowsLocked", "VectorFileStore.readVectorAtLocked", "VectorFileStore.refreshQueryReadMapLocked", "VectorFileStore.replaceCheckpointLocked", "VectorFileStore.stageCheckpointPrefixLocked", "VectorFileStore.vectorLocked", "VectorFileStore.visitRows", "VectorFileStore.writeHeader", "codeMaker.read", "newVectorFileStore"},
	"metaPath":                     {"VectorFileStore.Load", "VectorFileStore.nodeTablesLocked", "VectorFileStore.replaceCheckpointLocked"},
	"vecPath":                      {"VectorFileStore.Load", "VectorFileStore.appendFailed", "VectorFileStore.beginReadLease", "VectorFileStore.beginRowCodes", "VectorFileStore.captureCheckpoint", "VectorFileStore.iterateChunked", "VectorFileStore.loadRowCodesLocked", "VectorFileStore.loseRowCodesLocked", "VectorFileStore.moveRowCodesLocked", "VectorFileStore.refreshQueryReadMapLocked", "VectorFileStore.replaceCheckpointLocked", "VectorFileStore.rewriteVecLocked", "rowPass.block"},
	"vectorCheckpointCapture.file": {"vectorCheckpointCapture.publish"},
	"vectorFileReadLease.reader":   {"vectorFileReadLease.Close", "vectorFileReadLease.at"},
	"maker":                        {"VectorFileStore.installCheckpointLocked", "VectorFileStore.loseRowCodesLocked", "VectorFileStore.wantRowCodes"},
}

// changesNoFile are the names of the packages for files that change none, and readingCalls the
// calls that only read by what stands at that place. Whoever uses anything else changes files.
var (
	filePackages  = []string{"os", "syscall", "golang.org/x/sys/unix", "github.com/orneryd/nornicdb/pkg/security"}
	readingCalls  = []string{"security.OpenRootedFile 1 os.O_RDONLY", "unix.Mmap 3 unix.PROT_READ", "unix.Syscall 0 unix.SYS_MINCORE"}
	changesNoFile = strings.Fields("ErrClosed ErrNotExist File FileMode Getenv Getpagesize IsNotExist LookupEnv PathError Open ReadDir Stat O_APPEND O_CREATE O_RDWR O_WRONLY MAP_SHARED Munmap " +
		"AbsCanonicalFilePath EnsureRootedParent MkdirTemp NoSuchPath ReadRootedDir Root RootedFile RootedStat")
)

// fileChangers are the functions of pkg/search that change files.
var fileChangers = []string{
	// Those of vectors and of their codes.
	"VectorFileStore.appendFailed", "VectorFileStore.moveRowCodesLocked", "VectorFileStore.replaceCheckpointLocked", "VectorFileStore.rewriteVecLocked", "VectorFileStore.stageCheckpointPrefixLocked", "newVectorFileStore", "recoverVectorCheckpoint", "removeVectorCheckpoint",
	// Those of other saved search files.
	"Service.cleanupPopulationArtifacts", "Service.clearIndexes", "Service.publishPopulationArtifacts", "Service.removeLeftPopulations",
	"convertFileGobToMsgpack", "pruneIVFHNSWFiles", "removePlaintextSearchFiles", "savedFiles.removeIVFPQBundle", "stageSavedFile", "writeMsgpackSnapshotsAtomic", "writeRelationshipSnapshot",
}

// vectorFileAskers are who calls the owners, in pkg/search.
var vectorFileAskers = map[string][]string{
	// Whether a start takes the saved vector file.
	"Service.vectorStoreSourceAdmitted": {"Service.BuildIndexes", "Service.openVectorStore"},
	// The codes file: named, taken, begun, tied to a content, moved, read, written, given up.
	"rowcodes.File":                      {"<package>", "VectorFileStore.loseRowCodesLocked", "VectorFileStore.publishContent", "VectorFileStore.useCodesLocked"},
	"rowcodes.ContentOf":                 {"VectorFileStoreMeta.content"},
	"rowcodes.Open":                      {"VectorFileStore.loadRowCodesLocked"},
	"rowcodes.Create":                    {"VectorFileStore.beginRowCodes"},
	"File.Follow":                        {"VectorFileStore.publishContent"},
	"File.Move":                          {"VectorFileStore.moveRowCodesLocked"},
	"File.Read":                          {"rowPass.block"},
	"File.Put":                           {"codeMaker.make"},
	"File.Close":                         {"VectorFileStore.Close", "VectorFileStore.loseRowCodesLocked"},
	"File.Remove":                        {"VectorFileStore.installCheckpointLocked", "VectorFileStore.loseRowCodesLocked", "VectorFileStore.moveRowCodesLocked"},
	"VectorFileStore.useCodesLocked":     {"VectorFileStore.Close", "VectorFileStore.beginRowCodes", "VectorFileStore.installCheckpointLocked", "VectorFileStore.loadRowCodesLocked", "VectorFileStore.loseRowCodesLocked", "VectorFileStore.moveRowCodesLocked"},
	"VectorFileStore.loadRowCodesLocked": {"VectorFileStore.Load"},
	"VectorFileStore.moveRowCodesLocked": {"VectorFileStore.relocateCheckpoint"},
	// The vector file: a content committed, put at a place, replaced, moved, deleted.
	"VectorFileStore.publishContent":          {"VectorFileStore.replaceCheckpointLocked", "vectorCheckpointCapture.publish"},
	"VectorFileStore.noteContentLocked":       {"VectorFileStore.installCheckpointLocked", "VectorFileStore.replaceCheckpointLocked", "vectorCheckpointCapture.publish"},
	"publishVectorCheckpoint":                 {"VectorFileStore.publishContent"},
	"recoverVectorCheckpoint":                 {"newVectorFileStore", "publishVectorCheckpoint"},
	"VectorFileStore.installCheckpointLocked": {"VectorFileStore.Load", "VectorFileStore.replaceCheckpointLocked"},
	"VectorFileStore.replaceCheckpointLocked": {"VectorFileStore.Load", "VectorFileStore.relocateCheckpoint", "VectorFileStore.rewriteVecLocked"},
	"VectorFileStore.relocateCheckpoint":      {"Service.preparePopulationArtifacts", "Service.publishPopulationArtifacts"},
	"removeVectorCheckpoint":                  {"Service.BuildIndexes", "Service.clearIndexes", "removePlaintextSearchFiles", "savedPopulation.giveUpVectorsLocked"},
	// Who asks for codes: a pass over the file, and the maker for what came meanwhile.
	"VectorFileStore.wantRowCodes": {"VectorFileStore.wantRowCodes", "sweepRows"},
	// Whether vectors are in memory or are read, and what the readers of all searches hold.
	"pagesOf":                            {"VectorFileStore.inMemoryLocked", "VectorFileStore.rowsInMemoryLocked"},
	"VectorFileStore.inMemoryLocked":     {"rowPass.block"},
	"VectorFileStore.rowsInMemoryLocked": {"VectorFileStore.readRowsLocked"},
	"takePassHelpers":                    {"rowPass.stretch"},
}

// packageVariables are the variables that only their owner uses.
var packageVariables = map[string][]string{
	"pagesInMemory": {"pagesOf"},
	"passHelpers":   {"takePassHelpers"},
	"rowCodeTurn":   {"VectorFileStore.wantRowCodes"},
}

// vectorFilePlaces are the functions of the whole repository that name a vector file or that
// of its codes by a text.
var vectorFilePlaces = map[string][]string{
	"pkg/search/vector_checkpoint.go":  {"recoverVectorCheckpoint", "VectorFileStore.replaceCheckpointLocked", "VectorFileStore.stageCheckpointPrefixLocked", "<package>", "vectorFileHasVectors"},
	"pkg/search/vector_file_store.go":  {"newVectorFileStore", "VectorFileStore.captureCheckpoint", "VectorFileStore.Load", "VectorFileStore.rewriteVecLocked"},
	"pkg/search/search.go":             {"Service.BuildIndexes"},
	"pkg/search/checkpoint_upgrade.go": {"removePlaintextSearchFiles", "savedSearchFile", "DiscardPlaintextSearchCheckpoints"},
	"internal/rowcodes/rowcodes.go":    {"<package>"},
}

const rowCodesPath = "github.com/orneryd/nornicdb/internal/rowcodes"

// ownerSources is pkg/search, without its tests, with its own types and those
// of internal/rowcodes. What else is imported stays unknown.
type ownerSources struct {
	files  []*ast.File
	info   *types.Info
	search *types.Scope
	// refused are the errors of the compiler in what was added.
	refused []string
}

type onlyRowCodes struct{ set *token.FileSet }

func (i onlyRowCodes) Import(path string) (*types.Package, error) {
	if path != rowCodesPath {
		return nil, errors.New("not read")
	}
	file, err := parser.ParseFile(i.set, filepath.Join("..", "..", "internal", "rowcodes", "rowcodes.go"), nil, 0)
	if err != nil {
		return nil, err
	}
	read, _ := (&types.Config{Importer: onlyRowCodes{i.set}, Error: func(error) {}}).Check(path, i.set, []*ast.File{file}, nil)
	return read, nil
}

func readOwnerSources(t *testing.T, added string) *ownerSources {
	t.Helper()
	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	set := token.NewFileSet()
	read := &ownerSources{info: &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Uses: map[*ast.Ident]types.Object{}, Defs: map[*ast.Ident]types.Object{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(set, path, nil, parser.ParseComments)
		require.NoError(t, err)
		read.files = append(read.files, file)
	}
	if added != "" {
		file, err := parser.ParseFile(set, "added.go", "package search\nimport \""+rowCodesPath+"\"; import \"github.com/orneryd/nornicdb/pkg/security\"; import \"os\"; import \"syscall\"\nvar _ rowcodes.Kind; var _ os.FileMode\n"+added, 0)
		require.NoError(t, err)
		read.files = append(read.files, file)
	}
	checked, _ := (&types.Config{Importer: onlyRowCodes{set}, Error: func(err error) {
		if text := err.Error(); strings.HasPrefix(text, "added.go") && !strings.Contains(text, "could not import") {
			read.refused = append(read.refused, text)
		}
	}}).Check("search", set, read.files, read.info)
	read.search = checked.Scope()
	return read
}

func functionName(function *ast.FuncDecl) string {
	if function.Recv == nil {
		return function.Name.Name
	}
	receiver := function.Recv.List[0].Type
	for {
		switch of := receiver.(type) {
		case *ast.StarExpr:
			receiver = of.X
		case *ast.IndexExpr:
			receiver = of.X
		case *ast.Ident:
			return of.Name + "." + function.Name.Name
		default:
			return "?." + function.Name.Name
		}
	}
}

// objectName is Type.name for a method or a field, rowcodes.name for a function of that
// package, and the name alone for one of this package.
func objectName(object types.Object) string {
	if function, ok := object.(*types.Func); ok {
		if receiver := function.Signature().Recv(); receiver != nil {
			of := receiver.Type()
			if pointer, ok := of.(*types.Pointer); ok {
				of = pointer.Elem()
			}
			if named, ok := of.(*types.Named); ok {
				return named.Obj().Name() + "." + function.Name()
			}
			return ""
		}
	}
	if object.Pkg() != nil && object.Pkg().Path() == rowCodesPath {
		return "rowcodes." + object.Name()
	}
	return object.Name()
}

// places returns who does what of that.
func (read *ownerSources) places() (found map[string][]string) {
	found = map[string][]string{}
	note := func(what, who string) {
		if !slices.Contains(found[what], who) {
			found[what] = append(found[what], who)
		}
	}
	fields := map[types.Object]string{}
	for _, owner := range []string{"VectorFileStore", "vectorCheckpointCapture", "vectorFileReadLease"} {
		for of := range read.search.Lookup(owner).Type().Underlying().(*types.Struct).Fields() {
			fields[of] = strings.TrimPrefix(owner+"."+of.Name(), "VectorFileStore.")
		}
	}
	for _, file := range read.files {
		for _, declaration := range file.Decls {
			reads := map[ast.Expr]bool{} // readingCalls, and what says so in them
			who := "<package>"
			if function, ok := declaration.(*ast.FuncDecl); ok {
				who = functionName(function)
			}
			field := func(expression ast.Expr) string { // the object is the same on every way to it
				if selected, ok := ast.Unparen(expression).(*ast.SelectorExpr); ok {
					return fields[read.info.Uses[selected.Sel]]
				}
				return ""
			}
			sets := func(expression ast.Expr) {
				if name := field(expression); storeFieldWriters[name] != nil {
					note("field "+name, who)
				}
			}
			ast.Inspect(declaration, func(node ast.Node) bool {
				switch node := node.(type) {
				case *ast.AssignStmt:
					for _, left := range node.Lhs {
						sets(left)
					}
				case *ast.IncDecStmt:
					sets(node.X)
				case *ast.UnaryExpr:
					if node.Op == token.AND {
						sets(node.X) // who has its address can set it
					}
				case *ast.CallExpr:
					for place, argument := range node.Args {
						if slices.Contains(readingCalls, fmt.Sprint(types.ExprString(node.Fun), " ", place, " ", types.ExprString(argument))) {
							reads[node.Fun], reads[argument] = true, true
						}
					}
				case *ast.SelectorExpr:
					if name := field(node); storeFieldUsers[name] != nil {
						note("uses field "+name, who)
					}
					if of, ok := node.X.(*ast.Ident); ok {
						used, imported := read.info.Uses[of].(*types.PkgName)
						if imported && slices.Contains(filePackages, used.Imported().Path()) && !slices.Contains(changesNoFile, node.Sel.Name) && !reads[node] {
							note("changes files", who)
						}
					}
				case *ast.KeyValueExpr:
					if key, ok := node.Key.(*ast.Ident); ok && storeFieldWriters[fields[read.info.Uses[key]]] != nil {
						note("field "+key.Name, who)
					}
				case *ast.Ident:
					switch object := read.info.Uses[node].(type) {
					case *types.Func, *types.TypeName:
						if name := objectName(object); vectorFileAskers[name] != nil {
							note("asks "+name, who)
						}
					case *types.Var:
						if packageVariables[object.Name()] != nil && object.Parent() == object.Pkg().Scope() {
							note("uses "+object.Name(), who)
						}
					}
				}
				return true
			})
		}
	}
	return found
}

func allowedPlaces() map[string][]string {
	allowed := map[string][]string{"changes files": fileChangers}
	for what, rows := range map[string]map[string][]string{"field ": storeFieldWriters, "uses field ": storeFieldUsers, "asks ": vectorFileAskers, "uses ": packageVariables} {
		for name, who := range rows {
			allowed[what+name] = who
		}
	}
	return allowed
}

func TestVectorFilesAndTheirCodesHaveOneOwner(t *testing.T) {
	found := readOwnerSources(t, "").places()
	for what, allowed := range allowedPlaces() {
		assert.ElementsMatch(t, allowed, found[what], what)
	}
	named, importers := map[string][]string{}, map[string]bool{}
	root := filepath.Join("..", "..")
	for _, top := range []string{"cmd", "pkg", "internal"} {
		require.NoError(t, filepath.WalkDir(filepath.Join(root, top), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			source, err := os.ReadFile(path)
			if err != nil || !strings.Contains(string(source), ".vec") && !strings.Contains(string(source), ".codes") && !strings.Contains(string(source), "rowcodes") {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, source, 0)
			if err != nil {
				return err
			}
			name, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			for _, imported := range file.Imports {
				if at, _ := strconv.Unquote(imported.Path.Value); at == rowCodesPath {
					importers[filepath.ToSlash(filepath.Dir(name))] = true
				}
			}
			for _, declaration := range file.Decls {
				who := "<package>"
				if function, ok := declaration.(*ast.FuncDecl); ok {
					who = functionName(function)
				}
				ast.Inspect(declaration, func(node ast.Node) bool {
					if literal, ok := node.(*ast.BasicLit); ok && literal.Kind == token.STRING {
						text, _ := strconv.Unquote(literal.Value)
						if text == ".vec" || text == ".codes" || strings.HasPrefix(text, ".vec.") || strings.Contains(text, "vectors.vec") {
							if at := filepath.ToSlash(name); !slices.Contains(named[at], who) {
								named[at] = append(named[at], who)
							}
						}
					}
					return true
				})
			}
			return nil
		}))
	}
	assert.ElementsMatch(t, slices.Collect(maps.Keys(vectorFilePlaces)), slices.Collect(maps.Keys(named)), "where a vector file is named")
	for at := range named {
		assert.ElementsMatch(t, vectorFilePlaces[at], named[at], "who names a vector file in %s", at)
	}
	assert.Equal(t, map[string]bool{"pkg/search": true}, importers, "who knows the codes file")
}

// The guard names a second place for each of its rows, however it is written, and the
// compiler refuses who would set a state of the codes file.
func TestASecondOwnerIsFound(t *testing.T) {
	places := map[string]string{
		"field codes":                                  "func second(s *Service) { s.vectorFileStore.codes = nil }",
		"field committed":                              "func second(other *VectorFileStore) { other.committed = rowcodes.Content{} }",
		"field layout":                                 "func second(stores []*VectorFileStore) { for _, one := range stores { (one.layout)++ } }",
		"uses field vecPath":                           "func second(other *VectorFileStore) { at := &other.vecPath; *at = `x` }",
		"uses field file ":                             "func second(s *Service) { mine := struct{ *VectorFileStore }{s.vectorFileStore}; _ = mine.file.Truncate(0) }",
		"field codes ":                                 "func second() { _ = &VectorFileStore{codes: nil} }",
		"uses field metaPath":                          "func second(s *Service) { _ = os.WriteFile(s.vectorFileStore.metaPath, nil, 0o600) }",
		"uses field file":                              "func second(other *VectorFileStore) { _ = other.file.Truncate(0) }",
		"uses field vectorCheckpointCapture.file":      "func second(c *vectorCheckpointCapture) { kept := c.file; _ = kept.Truncate(0) }",
		"uses field vectorFileReadLease.reader":        "func second(l *vectorFileReadLease) { _ = l.reader.Truncate(0) }",
		"uses field codes":                             "func second(other *VectorFileStore) error { var mover interface{ Move(string) error } = other.codes; return mover.Move(`x`) }",
		"uses field maker":                             "func second(c *vectorCheckpointCapture) { c.store.maker.GiveUp() }",
		"changes files":                                "func second(base string) { for _, part := range []string{`vec`, `meta`} { _ = security.RemoveRootedPath(base + `.` + part) } }",
		"changes files ":                               "func second(other *VectorFileStore) { _, _ = security.OpenRootedFile(other.metaPath, os.O_WRONLY|os.O_TRUNC, 0o600) }",
		"changes files  ":                              "func second(path string) { _ = os.WriteFile(path, nil, syscall.O_RDONLY) }",
		"asks rowcodes.File":                           "func second(sidecar *rowcodes.File) { var mover interface{ Move(string) error } = sidecar; _ = mover }",
		"asks rowcodes.ContentOf":                      "func second() { _ = rowcodes.ContentOf(``, 0) }",
		"asks rowcodes.Open":                           "func second(k rowcodes.Kind) { _, _ = rowcodes.Open(``, k, rowcodes.Content{}) }",
		"asks rowcodes.Create":                         "func second(k rowcodes.Kind) { begin := rowcodes.Create; _, _ = begin(``, k, rowcodes.Content{}) }",
		"asks File.Follow":                             "func second(sidecar *rowcodes.File, c rowcodes.Content) error { return sidecar.Follow(c, c) }",
		"asks File.Move":                               "func second(sidecar *rowcodes.File) error { return sidecar.Move(`x`) }",
		"asks File.Read":                               "func second(other *VectorFileStore) ([]byte, error) { return other.codes.Read(0, nil, nil) }",
		"asks File.Put":                                "func second(other *VectorFileStore) error { return other.codes.Put(0, nil) }",
		"asks File.Remove":                             "func second(s *Service) error { return s.vectorFileStore.codes.Remove() }",
		"asks File.Close":                              "func second(s *Service) error { return s.vectorFileStore.codes.Close() }",
		"asks publishVectorCheckpoint":                 "func second(meta *VectorFileStoreMeta) error { return publishVectorCheckpoint(``, meta, true, nil) }",
		"asks recoverVectorCheckpoint":                 "func second() error { return recoverVectorCheckpoint(``, nil) }",
		"asks removeVectorCheckpoint":                  "func second() error { return removeVectorCheckpoint(``) }",
		"asks VectorFileStore.relocateCheckpoint":      "func second(other *VectorFileStore) error { return other.relocateCheckpoint(``) }",
		"asks VectorFileStore.replaceCheckpointLocked": "func second(other *VectorFileStore) error { return other.replaceCheckpointLocked(``, VectorFileStoreMeta{}, true) }",
		"asks Service.vectorStoreSourceAdmitted":       "func second(s *Service) { _, _ = s.vectorStoreSourceAdmitted(nil, ``) }",
		"asks VectorFileStore.wantRowCodes":            "func second(s *Service) { s.vectorFileStore.wantRowCodes() }",
		"uses pagesInMemory":                           "func second(pages []byte) { pagesInMemory(pages, 0) }",
		"uses passHelpers":                             "func second() { passHelpers.count++ }",
		"uses rowCodeTurn":                             "func second() { rowCodeTurn <- struct{}{} }",
	}
	var added strings.Builder
	for i, what := range slices.Sorted(maps.Keys(places)) {
		added.WriteString(strings.Replace(places[what], "second", "second"+strconv.Itoa(i), 1) + "\n")
	}
	read := readOwnerSources(t, added.String())
	require.Empty(t, read.refused)
	found := read.places()
	for i, what := range slices.Sorted(maps.Keys(places)) {
		assert.Contains(t, found[strings.TrimRight(what, " ")], "second"+strconv.Itoa(i), what)
	}
	refused := []string{
		"func wrong1(codes *rowcodes.File) { codes.blocks[0].made = true }",
		"func wrong2(codes *rowcodes.File, c rowcodes.Content) error { return codes.name(c, c) }",
		"func wrong3(codes *rowcodes.File) ([]byte, error) { return codes.read(0, nil, nil) }",
		"func wrong4(other *VectorFileStore) { other.maker.state.Store(0) }",
		"func wrong5(other *VectorFileStore) { other.committed.rows = 0 }",
	}
	read = readOwnerSources(t, strings.Join(refused, "\n"))
	for i := range refused {
		assert.True(t, slices.ContainsFunc(read.refused, func(text string) bool { return strings.HasPrefix(text, "added.go:"+strconv.Itoa(4+i)+":") }), "%s: %v", refused[i], read.refused)
	}
}
