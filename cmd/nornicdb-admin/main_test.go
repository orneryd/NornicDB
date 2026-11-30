package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"

	"github.com/orneryd/nornicdb/pkg/adminimport"
	"github.com/orneryd/nornicdb/pkg/cli"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"golang.org/x/text/language"
)

func newTestAdminRoot(manager *localization.Manager) *cobra.Command {
	root := cli.NewRoot("nornicdb-admin", manager, localization.AdminCLIRootShort(), localization.Message{})
	registerAdminCommands(root, manager)
	localizeCobraHelp(root, manager)
	return root
}

func TestExitCodeForError_UsesImportExitCode(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "nil", err: nil, want: adminimport.ExitOK},
		{name: "plain error", err: errors.New("boom"), want: 1},
		{name: "csv", err: &adminimport.Error{ExitCode: adminimport.ExitCSV, Message: "csv"}, want: adminimport.ExitCSV},
		{name: "wrapped", err: errors.New((&adminimport.Error{ExitCode: adminimport.ExitDuplicateID, Message: "dup"}).Error()), want: 1},
		{name: "wrapped as", err: wrapErr(&adminimport.Error{ExitCode: adminimport.ExitBadRelationship, Message: "bad"}), want: adminimport.ExitBadRelationship},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := exitCodeForError(tt.err); got != tt.want {
				t.Fatalf("exitCodeForError() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestRenderCommandError_LocalizesImportMessageAndPreservesExitCode(t *testing.T) {
	manager, err := localization.NewManager([]language.Tag{language.EuropeanSpanish}, nil)
	require.NoError(t, err)
	cause := errors.New("permission denied")
	importErr := adminimport.NewLocalizedError(adminimport.ExitCSV, localization.AdminImportOpenCSVFailed(), cause)

	require.Equal(t, "no se pudo abrir el archivo CSV: permission denied", renderCommandError(manager, importErr))
	require.Equal(t, adminimport.ExitCSV, exitCodeForError(importErr))
}

func TestRootHelp_LocalizesCommandAndFlagDescriptions(t *testing.T) {
	manager, err := localization.NewManager([]language.Tag{language.EuropeanSpanish}, nil)
	require.NoError(t, err)

	command := newTestAdminRoot(manager)
	output := new(bytes.Buffer)
	command.SetOut(output)
	command.SetArgs([]string{"--help"})

	require.NoError(t, command.Execute())
	require.Contains(t, output.String(), "Herramientas administrativas para NornicDB")
	require.Contains(t, output.String(), "Comandos disponibles:")
	require.Contains(t, output.String(), "completion  Generar el script de autocompletado para el shell especificado")
	require.Contains(t, output.String(), "help        Ayuda sobre cualquier comando")
	require.Contains(t, output.String(), "Directorio de datos de destino")
	require.Contains(t, output.String(), "ayuda para nornicdb-admin")
	require.Contains(t, output.String(), `Use "nornicdb-admin [command] --help" para obtener más información sobre un comando.`)
}

func TestRootHelp_PreservesExactEnglish(t *testing.T) {
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)

	command := newTestAdminRoot(manager)
	output := new(bytes.Buffer)
	command.SetOut(output)
	command.SetArgs([]string{"--help"})

	require.NoError(t, command.Execute())
	require.Equal(t, `Administrative tools for NornicDB

Usage:
  nornicdb-admin [command]

Available Commands:
  completion  Generate the autocompletion script for the specified shell
  database    Database administration commands
  help        Help about any command
  server      Server commands
  version     Print version

Flags:
      --config string     Path to YAML config file (overrides auto-discovery)
      --data-dir string   Target data directory (default "./data")
  -h, --help              help for nornicdb-admin

Use "nornicdb-admin [command] --help" for more information about a command.
`, output.String())
}

func TestCommandHelp_PreservesMultilineAndFlagAlignment(t *testing.T) {
	pseudoTag := language.MustParse("en-XA")
	manager, err := localization.NewManager([]language.Tag{pseudoTag}, nil)
	require.NoError(t, err)

	command := newTestAdminRoot(manager)
	output := new(bytes.Buffer)
	command.SetOut(output)
	command.SetArgs([]string{"database", "import", "full", "--help"})
	require.NoError(t, command.Execute())

	help := output.String()
	require.Contains(t, help, "[!! Run a full offline import !!]")
	require.Contains(t, help, "nornicdb-admin database import full <db-name> [flags]")
	require.Contains(t, help, "[!! Flags: !!]")
	require.Contains(t, help, "[!! Global Flags: !!]")
	require.Contains(t, help, "[!! Skip relationships that reference missing nodes !!]")

	nodesLine := lineContaining(t, help, "--nodes")
	relationshipsLine := lineContaining(t, help, "--relationships")
	require.Equal(t, strings.Index(nodesLine, "[!!"), strings.Index(relationshipsLine, "[!!"), "translated flag descriptions must remain column-aligned")

	command = newTestAdminRoot(manager)
	output.Reset()
	command.SetOut(output)
	command.SetArgs([]string{"help", "help"})
	require.NoError(t, command.Execute())
	require.Contains(t, output.String(), "[!! Help provides help for any command in the application.\nSimply type nornicdb-admin help [path to command] for full details. !!]")
}

func TestCommandErrors_LocalizeWithoutChangingExitCodes(t *testing.T) {
	manager, err := localization.NewManager([]language.Tag{language.EuropeanSpanish}, nil)
	require.NoError(t, err)

	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "incremental not implemented", args: []string{"database", "import", "incremental", "mydb"}, want: "la importación incremental de bases de datos aún no está implementada"},
		{name: "database info not implemented", args: []string{"database", "info", "mydb"}, want: "la información de la base de datos aún no está implementada"},
		{name: "server status not implemented", args: []string{"server", "status"}, want: "el estado del servidor aún no está implementado"},
		{name: "required export path", args: []string{"database", "export", "neo4j-csv", "mydb"}, want: "se requiere --to-path"},
		{name: "exact arguments", args: []string{"database", "import", "full"}, want: "acepta 1 argumento(s), se recibieron 0"},
		{name: "no arguments", args: []string{"server", "status", "extra"}, want: `comando desconocido "extra" para "nornicdb-admin server status"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			command := newTestAdminRoot(manager)
			command.SilenceErrors = true
			command.SilenceUsage = true
			command.SetArgs(test.args)

			executeErr := command.Execute()
			require.Error(t, executeErr)
			require.Equal(t, test.want, renderCommandError(manager, executeErr))
			require.Equal(t, 1, exitCodeForError(executeErr))
		})
	}
}

func TestCommandErrors_PreserveExactEnglish(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{args: []string{"database", "import", "incremental", "mydb"}, want: "database import incremental is not implemented yet"},
		{args: []string{"database", "import", "full"}, want: "accepts 1 arg(s), received 0"},
		{args: []string{"database", "export", "neo4j-csv", "mydb"}, want: "--to-path is required"},
		{args: []string{"server", "status", "extra"}, want: `unknown command "extra" for "nornicdb-admin server status"`},
	}
	for _, test := range tests {
		command := newTestAdminRoot(nil)
		command.SilenceErrors = true
		command.SilenceUsage = true
		command.SetArgs(test.args)

		executeErr := command.Execute()
		require.Error(t, executeErr)
		require.Equal(t, test.want, renderCommandError(nil, executeErr))
		require.Equal(t, 1, exitCodeForError(executeErr))
	}
}

func TestRootCommand_PreservesUseSyntaxAndFlagNames(t *testing.T) {
	command := newTestAdminRoot(nil)
	require.Equal(t, "nornicdb-admin", command.Use)

	full, _, err := command.Find([]string{"database", "import", "full"})
	require.NoError(t, err)
	require.Equal(t, "full <db-name>", full.Use)
	for _, name := range []string{"nodes", "relationships", "from-path", "report-file", "id-type", "delimiter"} {
		require.NotNil(t, full.Flags().Lookup(name), "flag %s must remain available", name)
	}

	okf, _, err := command.Find([]string{"database", "import", "okf"})
	require.NoError(t, err)
	require.Equal(t, "okf <db-name>", okf.Use)
	for _, name := range []string{"from-path", "profile", "mode", "property-map", "chunk-size"} {
		require.NotNil(t, okf.Flags().Lookup(name), "flag %s must remain available", name)
	}

	export, _, err := command.Find([]string{"database", "export", "neo4j-csv"})
	require.NoError(t, err)
	require.Equal(t, "neo4j-csv <db-name>", export.Use)
	require.NotNil(t, export.Flags().Lookup("to-path"))

	okfExport, _, err := command.Find([]string{"database", "export", "okf"})
	require.NoError(t, err)
	require.Equal(t, "okf <db-name>", okfExport.Use)
	require.NotNil(t, okfExport.Flags().Lookup("to-path"))
	require.NotNil(t, okfExport.Flags().Lookup("property-map"))
}

func TestOKFImportCommandAppliesPropertyMapFile(t *testing.T) {
	dataDir := t.TempDir()
	sourcePath, err := filepath.Abs(filepath.Join("..", "..", "pkg", "adminimport", "testdata", "okf", "nornicdb-docs"))
	require.NoError(t, err)
	propertyMapPath := filepath.Join(sourcePath, "property-map.env")

	command := newTestAdminRoot(nil)
	command.SetArgs([]string{
		"--data-dir", dataDir,
		"database", "import", "okf", "knowledge",
		"--from-path", sourcePath,
		"--property-map", propertyMapPath,
	})
	require.NoError(t, command.ExecuteContext(t.Context()))

	engine, err := storage.NewBadgerEngine(dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	nodes, err := storage.NewNamespacedEngine(engine, "knowledge").AllNodes(t.Context())
	require.NoError(t, err)
	concepts := make([]*storage.Node, 0, len(nodes))
	for _, node := range nodes {
		if _, ok := node.Properties["concept_key"].(string); ok {
			concepts = append(concepts, node)
		}
	}
	require.Len(t, concepts, 3)
	for _, node := range concepts {
		require.Contains(t, node.Properties, "concept_key")
		require.Contains(t, node.Properties, "source_metadata")
		require.NotContains(t, node.Properties, "_okf_concept_id")
		require.NotContains(t, node.Properties, "_okf_frontmatter")
	}
	require.NoError(t, engine.Close())

	exportPath := filepath.Join(dataDir, "exported-bundle")
	exportCommand := newTestAdminRoot(nil)
	exportCommand.SetArgs([]string{
		"--data-dir", dataDir,
		"database", "export", "okf", "knowledge",
		"--to-path", exportPath,
		"--property-map", propertyMapPath,
	})
	require.NoError(t, exportCommand.ExecuteContext(t.Context()))
	_, err = adminimport.ValidateOKF(adminimport.OKFImportOptions{
		DatabaseName: "knowledge",
		FromPath:     exportPath,
		Profile:      adminimport.PGMProfile,
	})
	require.NoError(t, err)
}

func lineContaining(t *testing.T, text, fragment string) string {
	t.Helper()
	for line := range strings.SplitSeq(text, "\n") {
		if strings.Contains(line, fragment) {
			return line
		}
	}
	t.Fatalf("output does not contain line with %q", fragment)
	return ""
}

func wrapErr(err error) error {
	return &wrapped{err: err}
}

type wrapped struct {
	err error
}

func (w *wrapped) Error() string { return "wrapped: " + w.err.Error() }
func (w *wrapped) Unwrap() error { return w.err }

// database check-ids lists the stored entities without an ID-dictionary
// entry; --repair adds what it restored (#907, I29).
func TestCheckIDsCommand(t *testing.T) {
	dir := t.TempDir()
	engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(dir))
	if engine != nil {
		fixtureowner.Own(t, engine)
	}
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "nornic:a", Labels: []string{"Doc"}})
	require.NoError(t, err)
	require.NoError(t, engine.Close())

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--data-dir", dir, "database", "check-ids"}, "0 nodes and 0 relationships have no ID-dictionary entry\n0 nodes and 0 relationships have an ID-dictionary entry their index keys don't use\n"},
		{[]string{"--data-dir", dir, "database", "check-ids", "--repair"}, "0 nodes and 0 relationships have no ID-dictionary entry\n0 nodes and 0 relationships have an ID-dictionary entry their index keys don't use\nrestored 0 nodes and 0 relationships; 0 nodes and 0 relationships could not be identified and are unchanged\n"},
	} {
		command := newTestAdminRoot(nil)
		output := new(bytes.Buffer)
		command.SetOut(output)
		command.SetArgs(tc.args)
		require.NoError(t, command.Execute())
		require.Equal(t, tc.want, output.String())
	}
}

func TestPrintIDDictionaryReport(t *testing.T) {
	out := new(bytes.Buffer)
	text := func(message localization.Message) string { return message.Fallback }
	printIDDictionaryReport(out, text, &storage.IDDictionaryReport{
		Nodes: []storage.NodeID{"nornic:n"}, Edges: []storage.EdgeID{"nornic:e"},
		MismatchedNodes: []storage.NodeID{"nornic:m"}, MismatchedEdges: []storage.EdgeID{"nornic:f"},
		RestoredNodes: []storage.NodeID{"nornic:m"}, RestoredEdges: []storage.EdgeID{"nornic:e", "nornic:f"}, UnresolvedNodes: []storage.NodeID{"nornic:n"},
	}, true)
	require.Equal(t, strings.Join([]string{
		"1 nodes and 1 relationships have no ID-dictionary entry",
		"  node nornic:n",
		"  relationship nornic:e",
		"1 nodes and 1 relationships have an ID-dictionary entry their index keys don't use",
		"  node nornic:m",
		"  relationship nornic:f",
		"restored 1 nodes and 2 relationships; 1 nodes and 0 relationships could not be identified and are unchanged",
		"",
	}, "\n"), out.String())

	// A data directory that can't be opened is the command's error.
	file := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
	command := newTestAdminRoot(nil)
	command.SetOut(new(bytes.Buffer))
	command.SetErr(new(bytes.Buffer))
	command.SetArgs([]string{"--data-dir", file, "database", "check-ids"})
	require.Error(t, command.Execute())
}
