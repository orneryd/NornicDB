package cypher

// N152-374: apoc.export.csv.all declares and publishes the data column of its
// streamed export, matching apoc.export.csv.query for the same option. The
// non-stream file export keeps its counts and filesystem guard.

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestAPOCExportCSVAllStreamDataColumn runs the reported public statement on
// both parsers, with local file access disabled because a streamed export
// performs no file I/O, and compares it with the csv.query control.
func TestAPOCExportCSVAllStreamDataColumn(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "csv-stream"))
		ctx := context.Background()
		_, err := exec.storage.CreateNode(ctx, &storage.Node{
			ID:         "n1",
			Labels:     []string{"Person"},
			Properties: map[string]interface{}{"name": "Alice"},
		})
		require.NoError(t, err)
		_, err = exec.storage.CreateNode(ctx, &storage.Node{
			ID:         "n2",
			Labels:     []string{"Person"},
			Properties: map[string]interface{}{"name": "Bob"},
		})
		require.NoError(t, err)
		require.NoError(t, exec.storage.CreateEdge(ctx, &storage.Edge{
			ID:         "e1",
			Type:       "KNOWS",
			StartNode:  "n1",
			EndNode:    "n2",
			Properties: map[string]interface{}{"since": int64(2020)},
		}))

		static, err := exec.StatementResultColumns("CALL apoc.export.csv.all(null, {stream: true}) YIELD data RETURN data", RawSource)
		require.NoError(t, err)
		require.Equal(t, []string{"data"}, static)

		result, err := exec.Execute(ctx, "CALL apoc.export.csv.all(null, {stream: true}) YIELD data RETURN data", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"data"}, result.Columns)
		require.Len(t, result.Rows, 1)
		data, ok := result.Rows[0][0].(string)
		require.True(t, ok, "streamed csv.all data is a STRING")
		require.Equal(t,
			"# Nodes\n"+
				"_id,_labels,properties\n"+
				"n1,\"Person\",\"{\"\"name\"\":\"\"Alice\"\"}\"\n"+
				"n2,\"Person\",\"{\"\"name\"\":\"\"Bob\"\"}\"\n"+
				"\n"+
				"# Relationships\n"+
				"_id,_type,_start,_end,properties\n"+
				"e1,KNOWS,n1,n2,\"{\"\"since\"\":2020}\"\n",
			data)

		control, err := exec.Execute(ctx, "CALL apoc.export.csv.query('MATCH (p:Person) RETURN p.name AS name ORDER BY name', null, {stream: true}) YIELD data RETURN data", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"data"}, control.Columns)
		require.Len(t, control.Rows, 1)
		require.Equal(t, "name\n\"Alice\"\n\"Bob\"\n", control.Rows[0][0])
	})
}

// TestAPOCExportCSVAllNonStreamShape preserves the file export's public row
// and content and proves the destination guard still refuses an unadmitted
// path before writing anything.
func TestAPOCExportCSVAllNonStreamShape(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "csv-file"))
		root := t.TempDir()
		exec.SetAPOCLocalFileAccessRoot(root)
		exec.SetAllowLocalAPOCExportFileAccess(true)
		ctx := context.Background()
		_, err := exec.storage.CreateNode(ctx, &storage.Node{
			ID:         "n1",
			Labels:     []string{"Person"},
			Properties: map[string]interface{}{"name": "Alice"},
		})
		require.NoError(t, err)

		result, err := exec.Execute(ctx, "CALL apoc.export.csv.all('nested/graph.csv', {}) YIELD file, nodes, relationships, rows, data RETURN file, nodes, relationships, rows, data", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"file", "nodes", "relationships", "rows", "data"}, result.Columns)
		require.Len(t, result.Rows, 1)
		require.Equal(t, "nested/graph.csv", result.Rows[0][0])
		require.EqualValues(t, 1, result.Rows[0][1])
		require.EqualValues(t, 0, result.Rows[0][2])
		require.EqualValues(t, 1, result.Rows[0][3])
		raw, readErr := os.ReadFile(filepath.Join(root, "nested", "graph.csv"))
		require.NoError(t, readErr)
		require.Nil(t, result.Rows[0][4])
		require.Equal(t, "# Nodes\n_id,_labels,properties\nn1,\"Person\",\"{\"\"name\"\":\"\"Alice\"\"}\"\n\n# Relationships\n_id,_type,_start,_end,properties\n", string(raw))

		exec.SetAllowLocalAPOCExportFileAccess(false)
		denied, err := exec.Execute(ctx, "CALL apoc.export.csv.all('denied/graph.csv', {}) YIELD data RETURN data", nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "local APOC export file access is disabled")
		require.Nil(t, denied)
		_, statErr := os.Stat(filepath.Join(root, "denied"))
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})
}
