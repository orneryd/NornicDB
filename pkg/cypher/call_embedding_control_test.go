package cypher

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	apoccfg "github.com/orneryd/nornicdb/apoc"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

type fakeAutomaticEmbedding struct {
	status EmbeddingStatus
	err    error
	calls  []bool
}

func (f *fakeAutomaticEmbedding) SetEmbeddingPaused(_ context.Context, paused bool) (EmbeddingStatus, error) {
	f.calls = append(f.calls, paused)
	if f.err != nil {
		return EmbeddingStatus{}, f.err
	}
	f.status.Paused = paused
	return f.status, nil
}

func (f *fakeAutomaticEmbedding) EmbeddingStatus(context.Context) (EmbeddingStatus, error) {
	return f.status, f.err
}

// apoc.embedding.pause, resume and status return the state in effect, one (paused, pending)
// row, need administrator rights and reach executors that share the base executor's
// embedder. No answer comes from a cache.
func TestEmbeddingControlProcedures(t *testing.T) {
	ctx := t.Context()
	automatic := &fakeAutomaticEmbedding{status: EmbeddingStatus{Pending: 7}}
	store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	base := NewStorageExecutor(storage.NewNamespacedEngine(store, "nornic"))
	base.QueryEmbedderBinding().SetAutomaticEmbedding(automatic)
	scoped := NewStorageExecutor(storage.NewNamespacedEngine(store, "other"))
	scoped.ShareEmbedderFrom(base)

	row := func(executor *StorageExecutor, query string) []interface{} {
		t.Helper()
		result, err := executor.Execute(ctx, query, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"paused", "pending"}, result.Columns)
		require.Len(t, result.Rows, 1)
		return result.Rows[0]
	}
	const status = "CALL apoc.embedding.status() YIELD paused, pending RETURN paused, pending"
	require.Equal(t, []interface{}{false, int64(7)}, row(scoped, status))
	require.Equal(t, []interface{}{true, int64(7)}, row(scoped, "CALL apoc.embedding.pause()"))
	require.Equal(t, []interface{}{true, int64(7)}, row(base, "CALL apoc.embedding.pause() YIELD paused, pending RETURN paused, pending"))
	automatic.status.Pending = 8
	require.Equal(t, []interface{}{true, int64(8)}, row(base, status))
	require.Equal(t, []interface{}{true, int64(8)}, row(scoped, status))
	require.Equal(t, []interface{}{false, int64(8)}, row(base, "CALL apoc.embedding.resume()"))
	require.Equal(t, []interface{}{false, int64(8)}, row(base, status))
	require.Equal(t, []bool{true, true, false}, automatic.calls)
	_, err := base.Execute(ctx, "EXPLAIN CALL apoc.embedding.pause()", nil)
	require.NoError(t, err)
	require.Len(t, automatic.calls, 3, "EXPLAIN runs nothing")

	for _, name := range []string{"apoc.embedding.pause", "apoc.embedding.resume", "apoc.embedding.status"} {
		procedure, ok := globalProcedureRegistry.Get(name)
		require.True(t, ok, name)
		require.True(t, procedure.Spec.Admin, name)
		require.Equal(t, ProcedureModeDBMS, procedure.Spec.Mode, name)
		require.True(t, procedure.Spec.WorksOnSystem, name)
		require.Equal(t, name+"() :: (paused :: BOOLEAN, pending :: INTEGER)", procedure.Spec.Signature)
		require.NotEmpty(t, procedure.Spec.Description, name)
		require.Empty(t, procedure.Spec.DescriptionMessage.ID, "as for every apoc.* procedure")
		require.True(t, QueryPermissionRequirements(ctx, "CALL "+name+"()", RawSource).Admin, name)
	}

	writer := WithPermissionChecker(ctx, func(permission string) bool { return permission == "read" || permission == "write" })
	for _, query := range []string{"CALL apoc.embedding.pause()", "CALL apoc.embedding.resume()", "CALL apoc.embedding.status()"} {
		_, err := base.Execute(writer, query, nil)
		var denied *PermissionDeniedError
		require.ErrorAs(t, err, &denied, query)
		require.Equal(t, "admin", denied.Permission)
	}
	require.Len(t, automatic.calls, 3, "a refused call changes nothing")

	automatic.err = errors.New("system database unavailable")
	for _, query := range []string{"CALL apoc.embedding.pause()", status} {
		_, err = base.Execute(ctx, query, nil)
		require.ErrorContains(t, err, "system database unavailable")
	}
	_, err = NewStorageExecutor(storage.NewNamespacedEngine(store, "alone")).Execute(ctx, status, nil)
	require.ErrorContains(t, err, "auto-embed not enabled", "an executor without a server has no embedding to control")
}

// The three are found under their exact name only, with backticks or without, and the
// operator's APOC configuration switches them off as it does every apoc.* call.
func TestEmbeddingControlNamesAndAPOCConfiguration(t *testing.T) {
	automatic := &fakeAutomaticEmbedding{}
	executor := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "nornic"))
	executor.QueryEmbedderBinding().SetAutomaticEmbedding(automatic)
	call := func(query string) error {
		_, err := executor.Execute(t.Context(), query, nil)
		return err
	}
	for _, query := range []string{"CALL apoc.embedding.status()", "call `apoc`.`embedding`.`status`()", "CALL apoc . embedding . status ()"} {
		require.NoError(t, call(query), query)
	}
	for _, query := range []string{"CALL apoc.Embedding.status()", "CALL APOC.EMBEDDING.PAUSE()", "CALL db.embedding.status()", "CALL db.embedding.pause()"} {
		var classified interface{ BoltErrorCode() string }
		require.ErrorAs(t, call(query), &classified, query)
		require.Equal(t, "Neo.ClientError.Procedure.ProcedureNotFound", classified.BoltErrorCode(), query)
	}
	result, err := executor.Execute(t.Context(), "SHOW PROCEDURES YIELD name, mode, admin WHERE name STARTS WITH 'apoc.embedding.' RETURN name, mode, admin ORDER BY name", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"apoc.embedding.pause", "DBMS", true}, {"apoc.embedding.resume", "DBMS", true}, {"apoc.embedding.status", "DBMS", true}}, result.Rows)

	for _, rule := range []string{"apoc.embedding.*", "apoc.*", "apoc.embedding.pause"} {
		executor.apocRestrictions = apoccfg.DefaultConfig()
		executor.apocRestrictions.Functions = map[string]bool{rule: false}
		require.ErrorContains(t, call("CALL `apoc`.embedding.pause()"), "is disabled by APOC configuration", rule)
		executor.apocRestrictions.Functions["apoc.embedding.pause"] = true
		require.NoError(t, call("CALL apoc.embedding.pause()"), rule)
	}
	require.Equal(t, []bool{true, true, true}, automatic.calls)
}

// A user-defined or plugin procedure replaces a built-in one of its name, with a mode of
// its own. It can't take these names, in any letter case, so their check for an
// administrator can't be avoided that way.
func TestEmbeddingControlCannotBeReplaced(t *testing.T) {
	ClearUserProcedures()
	t.Cleanup(ClearUserProcedures)
	ctx := t.Context()
	automatic := &fakeAutomaticEmbedding{}
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "nornic")
	executor := NewStorageExecutor(store)
	executor.QueryEmbedderBinding().SetAutomaticEmbedding(automatic)
	reader := WithPermissionChecker(ctx, func(permission string) bool { return permission == "read" })
	replaced := func(context.Context, *StorageExecutor, string, []interface{}) (*ExecuteResult, error) {
		t.Error("the replacement ran")
		return &ExecuteResult{}, nil
	}
	stored := func(name string) {
		blob, err := msgpack.Marshal(persistedProcedureRecord{Name: name, Mode: "READ", Body: "RETURN 1 AS value", Signature: buildProcedureSignature(name, nil)})
		require.NoError(t, err)
		_, err = store.CreateNode(ctx, &storage.Node{ID: procedureCatalogNodeID(name), Labels: []string{procedureCatalogLabel},
			Properties: map[string]interface{}{"record": base64.StdEncoding.EncodeToString(blob)}})
		require.NoError(t, err)
	}
	const refused = "is built in and cannot be replaced"
	for _, name := range []string{"apoc.embedding.pause", "apoc.embedding.resume", "apoc.embedding.status", "APOC.Embedding.Pause"} {
		require.ErrorContains(t, RegisterUserProcedure(ProcedureSpec{Name: name, Mode: ProcedureModeRead}, replaced), refused)
		for _, create := range []string{"CREATE PROCEDURE ", "CREATE OR REPLACE PROCEDURE "} {
			_, err := executor.Execute(ctx, create+name+"() MODE READ AS RETURN 1 AS value", nil)
			require.ErrorContains(t, err, refused)
		}
	}
	nodes, err := readProcedureCatalogNodes(ctx, store)
	require.NoError(t, err)
	require.Empty(t, nodes, "nothing is stored")

	// One that an earlier version has stored under such a name is not loaded; the others are.
	stored("apoc.embedding.pause")
	stored("nornic.other")
	require.NoError(t, executor.loadPersistedProcedures(ctx))
	_, err = executor.Execute(reader, "CALL nornic.other()", nil)
	require.NoError(t, err)

	var denied *PermissionDeniedError
	_, err = executor.Execute(reader, "CALL apoc.embedding.pause()", nil)
	require.ErrorAs(t, err, &denied)
	require.Empty(t, automatic.calls)
	_, err = executor.Execute(ctx, "CALL apoc.embedding.pause()", nil)
	require.NoError(t, err)
	require.Equal(t, []bool{true}, automatic.calls)
}
