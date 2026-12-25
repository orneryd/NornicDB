package cypher

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAPOCPolicyBeforeExecution(t *testing.T) {
	t.Setenv("NORNICDB_APOC_COLL_ENABLED", "false")
	t.Setenv("NORNICDB_APOC_TEXT_ENABLED", "false")
	t.Setenv("NORNICDB_APOC_ALGO_ENABLED", "false")
	exec, _ := newTestExecutor(t)
	for _, q := range []string{
		"RETURN apoc.coll.sum([1,2])",
		"RETURN APOC.TEXT.JOIN(['a','b'], ',')",
		"WITH 1 AS x WHERE apoc.coll.sum([x])=1 RETURN x",
		"RETURN `apoc`.`coll`.`sum`([1])",
		"CALL apoc.algo.pageRank()",
		"CALL apoc.algo.pageRank",
		"CALL /* gap */ apoc.algo.pageRank()",
		"CALL apoc.cypher.run('RETURN apoc.coll.sum([1]) AS n', {}) YIELD value RETURN value",
		"CREATE (:NoSideEffects) RETURN apoc.coll.sum([1])",
	} {
		_, err := exec.Execute(t.Context(), q, nil)
		require.ErrorContains(t, err, "disabled", q)
	}
	r, err := exec.Execute(t.Context(), "MATCH (n:NoSideEffects) RETURN count(n)", nil)
	require.NoError(t, err)
	require.EqualValues(t, 0, r.Rows[0][0])
	r, err = exec.Execute(t.Context(), "RETURN 'apoc.coll.sum([1])' AS s /* CALL apoc.algo.pageRank() */", nil)
	require.NoError(t, err)
	require.Equal(t, "apoc.coll.sum([1])", r.Rows[0][0])
}

func TestDisabledAPOCProcedureInInterpolatedString(t *testing.T) {
	t.Setenv("NORNICDB_APOC_ALGO_ENABLED", "false")
	t.Setenv("NORNICDB_APOC_LOAD_ENABLED", "false")
	t.Setenv("NORNICDB_APOC_EXPORT_ENABLED", "false")
	exec, _ := newTestExecutor(t)
	for _, query := range []string{
		`RETURN s"{COLLECT { CALL apoc.algo.pageRank() YIELD node RETURN node }[0]}" AS result`,
		`CYPHER 25 RETURN s"{COLLECT { CALL apoc.algo.pageRank() YIELD node RETURN node }[0]}" AS result`,
		`RETURN s"{COLLECT { CALL apoc.load.json('file:///private.json') YIELD value RETURN value }[0]}" AS result`,
		`RETURN s"{COLLECT { CALL apoc.export.json.query('RETURN 1', 'private.json', {}) YIELD file RETURN file }[0]}" AS result`,
	} {
		_, err := exec.Execute(t.Context(), query, nil)
		require.ErrorContains(t, err, "disabled", query)
	}
}

func TestAPOCPolicyFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "apoc.yaml")
	for _, env := range []string{"SECURITY_ALLOW_FILE_ACCESS", "SECURITY_ALLOW_IMPORT_FILE_ACCESS", "SECURITY_FILE_ACCESS_ROOT", "COLL_ENABLED"} {
		t.Setenv("NORNICDB_APOC_"+env, "")
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "sample.json"), []byte(`{"a":1}`), 0600))
	require.NoError(t, os.WriteFile(path, []byte(`categories:
  coll: false
functions:
  "apoc.text.*": false
  "apoc.coll.sum": true
security:
  allow_import_file_access: true
  file_access_root: `+dir+"\n"), 0600))
	exec, _ := newTestExecutor(t)
	exec.configureAPOC(path)
	load := "CALL apoc.load.json('file:///sample.json') YIELD value RETURN value"
	_, err := exec.Execute(t.Context(), load, nil)
	require.NoError(t, err)
	r, err := exec.Execute(t.Context(), "RETURN apoc.coll.sum([1,2,3])", nil)
	require.NoError(t, err)
	require.EqualValues(t, 6, r.Rows[0][0])
	for _, q := range []string{"RETURN apoc.coll.max([1,2])", "RETURN apoc.text.join(['x'], ',')"} {
		_, err = exec.Execute(t.Context(), q, nil)
		require.ErrorContains(t, err, "disabled")
	}
	t.Setenv("NORNICDB_APOC_SECURITY_ALLOW_IMPORT_FILE_ACCESS", "false")
	other, _ := newTestExecutor(t)
	other.configureAPOC(path)
	_, err = other.Execute(t.Context(), load, nil)
	require.Error(t, err)
	require.NoError(t, os.WriteFile(path, []byte("categories: ["), 0600))
	other.configureAPOC(path)
	_, err = other.Execute(t.Context(), "RETURN apoc.coll.sum([1])", nil)
	require.ErrorContains(t, err, "disabled")
	_, err = other.Execute(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
}
