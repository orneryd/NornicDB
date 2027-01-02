package storage

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The functions that remove, rename, create or shorten a file with a call of the os
// package, in the packages that own the journal and the recovery snapshots. A new
// one has to go through removeRecoveryFiles or replaceRecoveryFile if it touches
// such a file. If it does not, it belongs here with its reason.
//
// This guards against new calls of the known kind. It proves no more than that: it
// does not follow a wrapper of another package, and it does not look at what a
// function that is listed already does to which file.
var knownFileChanges = map[string]string{
	"storage.removeRecoveryFiles": "deletes finished journal files and published snapshots, for a confirmed snapshot",
	"storage.replaceRecoveryFile": "puts a rewritten journal file with the same records in the place of the original",

	"storage.WAL.moveToFinishedLocked":             "moves the active file at a roll-over, and back if the roll-over fails",
	"storage.truncateWALFile":                      "cuts the unfinished end of the active file at a start; writes a report",
	"storage.WAL.recoverPoisonedWriterLocked":      "cuts what a failed write has left at the end of the active file",
	"storage.WAL.probeRecoveredWriterLocked":       "cuts its own trial record from the end of the active file",
	"storage.saveSnapshotFile":                     "names a complete, synced snapshot; its own temporary file",
	"storage.saveSnapshot":                         "the same for the older JSON format",
	"storage.accessWALManifest":                    "names a complete, synced manifest; its own temporary file",
	"storage.removeInterruptedSnapshotFiles":       "temporary files of snapshots that were never named",
	"storage.WAL.backupCorruptedWAL":               "its own copy of a damaged journal",
	"storage.WAL.reportCorruption":                 "a report",
	"storage.WAL.clearPropertyEpochUnsealedLocked": "a marker, not a journal file",
	"storage.RecheckSnapshotSource":                "a marker, not a snapshot",
	"storage.walPropertyEpochSealPlan.apply":       "its own temporary copy",
	"storage.convertPlaintextWALFile":              "its own temporary copy",
	"storage.upgradeWALFileV4":                     "its own incomplete converted file",
	"storage.stageV4WALBackup":                     "its own incomplete copy of the originals",
	"storage.UpgradeWALV4":                         "its own staging directories; names the complete copy of the originals",
	"storage.finalizeV4WALBackup":                  "gives the originals their lasting name",
	"storage.SealPreparedDatabase":                 "the seal of an isolated store",
	"storage.stagedNativeBackup.close":             "its own temporary file",
	"storage.SaveToNeo4jExport":                    "an export",
	"storage.GenericSaveToNeo4jExport":             "an export",
	"storage.marshalJSONCompact":                   "a buffer in memory",

	"nornicdb.completeHistoricalRecoveryBaseline": "a marker, after the forced snapshot",
	"nornicdb.migrateEncryptedSnapshotDirectory":  "temporary files of snapshots that were never named",
	"nornicdb.clearRecoveryIntent":                "a marker of the rebuild",
	"nornicdb.preserveCorruptedDataDir":           "a marker of the rebuild",
	"nornicdb.rollbackPreservedChildren":          "an empty directory",
	"nornicdb.recoverBadgerStore":                 "moves the whole damaged store aside, and the isolated stores with their files back",
	"nornicdb.returnAuditLog":                     "the audit log",
	"nornicdb.writeRecoveryManifest":              "the report of the rebuild",
	"nornicdb.persistProviderDEK":                 "the wrapped key of the store",
	"nornicdb.DB.activateHAStage":                 "its private reconstructed HA store",
	"nornicdb.open":                               "writes an ordinary data-retention archive",
	"nornicdb.DB.IsolatedStoreConfig":             "a whole isolated store: DROP DATABASE, or one whose creation failed",

	"multidb.RestoreDatabaseBackupWithOptions": "its own staging directory",
}

// eachProductFunction calls visit for every function of the packages that is not
// part of a test.
func eachProductFunction(t *testing.T, visit func(name string, body *ast.BlockStmt)) {
	t.Helper()
	files := token.NewFileSet()
	for _, pkg := range []string{"storage", "nornicdb", "multidb"} {
		sources, err := filepath.Glob(filepath.Join("..", pkg, "*.go"))
		require.NoError(t, err)
		require.NotEmpty(t, sources)
		for _, source := range sources {
			if strings.HasSuffix(source, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(files, source, nil, 0)
			require.NoError(t, err)
			for _, decl := range file.Decls {
				if function, ok := decl.(*ast.FuncDecl); ok && function.Body != nil {
					name := pkg + "."
					if function.Recv != nil {
						of := function.Recv.List[0].Type
						if pointer, ok := of.(*ast.StarExpr); ok {
							of = pointer.X
						}
						if kind, ok := of.(*ast.Ident); ok {
							name += kind.Name + "."
						}
					}
					visit(name+function.Name.Name, function.Body)
				}
			}
		}
	}
}

func TestRecoveryFilesAreChangedInKnownPlacesOnly(t *testing.T) {
	found := map[string]bool{}
	makers, exported := map[string]bool{}, map[string]bool{}
	eachProductFunction(t, func(name string, body *ast.BlockStmt) {
		ast.Inspect(body, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.SelectorExpr:
				of, _ := node.X.(*ast.Ident)
				change := of != nil && of.Name == "os" && slices.Contains([]string{"Remove", "RemoveAll", "Rename", "Create", "WriteFile", "O_TRUNC"}, node.Sel.Name) || node.Sel.Name == "Truncate"
				if change {
					found[name] = true
				}
				if slices.Contains([]string{"ManageSnapshot", "PruneOldSnapshotFiles"}, node.Sel.Name) {
					exported[name] = true
				}
			case *ast.CompositeLit:
				if kind, ok := node.Type.(*ast.Ident); ok && kind.Name == "confirmedSnapshot" && len(node.Elts) > 0 {
					makers[name] = true
				}
			case *ast.CallExpr:
				if called, ok := node.Fun.(*ast.Ident); ok {
					switch called.Name {
					case "vouchedSnapshot":
						makers[name+" (vouched)"] = true
					case "PruneOldSnapshotFiles":
						exported[name] = true
					}
				}
			}
			return true
		})
	})
	for name := range found {
		assert.Contains(t, knownFileChanges, name, "removes, renames or shortens a file: use removeRecoveryFiles or replaceRecoveryFile for a journal file or a snapshot, or add it with the reason why it is none")
	}
	for name := range knownFileChanges {
		assert.True(t, found[name], "%s changes no file any more: take it from the list", name)
	}
	require.Equal(t, map[string]bool{
		"storage.RecoverySource.published":        true, // this process has written, synced and named it without an error
		"storage.RecoverySource.confirmedPoint":   true, // read to its end and synced
		"storage.vouchedSnapshot":                 true, // for the two exported functions
		"storage.WAL.ManageSnapshot (vouched)":    true,
		"storage.PruneOldSnapshotFiles (vouched)": true,
	}, makers, "only these may say that files can be deleted for a snapshot")
	require.Empty(t, exported, "the product goes through retireBehind and pruneSnapshots; these two are for programs that embed the storage")
}

func TestRecoveryFilesAreDeletedForAConfirmedSnapshotOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	require.NoError(t, saveSnapshotFile(path, func(io.Writer) error { return nil }))
	require.ErrorContains(t, removeRecoveryFiles(confirmedSnapshot{}, []string{path}, nil), "confirmed snapshot only")
	require.FileExists(t, path)
	snapshot := confirmedSnapshot{RecoverySnapshotFile{Path: path, Sequence: 1}}
	require.NoError(t, removeRecoveryFiles(snapshot, []string{path}, nil))
	require.FileExists(t, path, "never the snapshot itself")
	require.NoError(t, removeRecoveryFiles(snapshot, []string{path + "-gone"}, nil), "a file that is not there is no failure")
	other := fmt.Sprintf("%s-older", path)
	require.NoError(t, saveSnapshotFile(other, func(io.Writer) error { return nil }))
	require.NoError(t, removeRecoveryFiles(snapshot, []string{other}, nil))
	require.NoFileExists(t, other)
}
