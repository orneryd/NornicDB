package storage

// Shared loader extraction author: Claude (storage-format-owners lane), 30 October 2026.

import (
	"go/ast"
	"go/types"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

// Every mutation is type-checked separately with the complete production
// package. SSA erases declaration spelling and follows actual values/aliases.
func TestBufferedWALBindingOwner(t *testing.T) {
	population := loadStorageSSAPopulation(t)
	check := func(t *testing.T, source string) map[string]bool {
		built := population.build(t, "wal_binding_guard_mutation.go", source)
		pkg, info, prog, ssaPkg := built.pkg, built.info, built.prog, built.ssa
		var functions []*ssa.Function
		owners := map[*ssa.Function]bool{}
		method := func(receiver, name string) *types.Func {
			selection := types.NewMethodSet(types.NewPointer(pkg.Scope().Lookup(receiver).Type())).Lookup(pkg, name)
			require.NotNil(t, selection)
			return selection.Obj().(*types.Func)
		}
		writerObject := method("WAL", "AppendBufferedCommit")
		writer := prog.FuncValue(writerObject)
		worker := prog.FuncValue(method("WAL", "appendBufferedRecordLocked"))
		recordCalls := map[*ssa.Function]map[*ssa.Function]bool{
			writer: {prog.FuncValue(method("WAL", "appendWithDatabaseForcedFlush")): true},
			// The worker receives the already encoded payload. It owns these
			// record operations, but it cannot produce or mutate body maps.
			worker: {
				prog.FuncValue(method("WAL", "encodeNextRecordLocked")):        true,
				prog.FuncValue(method("WAL", "prepareUnboundWALRecordLocked")): true,
			},
		}
		recordDelegates := map[*ssa.Function]*ssa.Function{
			worker: prog.FuncValue(method("WAL", "ackAppendBatches")),
		}
		ownerObjects := map[*types.Func]bool{
			method("BadgerTransaction", "commitBufferedLocked"): true,
			method("BadgerEngine", "importBufferedWALRecord"):   true,
			method("BadgerEngine", "rebindWALNamedProperties"):  true,
			writerObject: true,
			pkg.Scope().Lookup("rewriteWALPropertyBodies").(*types.Func):   true,
			pkg.Scope().Lookup("rewriteWALPropertyPayloads").(*types.Func): true,
			// The reviewed upgrade owner copies entity bodies verbatim and changes
			// only derived physical keys proved by the record's surviving facts.
			pkg.Scope().Lookup("repairV4BufferedCommitPhysicalKeys").(*types.Func): true,
		}
		var add func(*ssa.Function, bool)
		add = func(fn *ssa.Function, owner bool) {
			if fn == nil {
				return
			}
			functions = append(functions, fn)
			if owner {
				owners[fn] = true
			}
			for _, nested := range fn.AnonFuncs {
				add(nested, owner)
			}
		}
		for _, file := range built.files {
			for _, declaration := range file.Decls {
				if fn, ok := declaration.(*ast.FuncDecl); ok {
					owner := ownerObjects[info.Defs[fn.Name].(*types.Func)]
					add(prog.FuncValue(info.Defs[fn.Name].(*types.Func)), owner)
				}
			}
		}
		add(ssaPkg.Func("init"), false)
		return bufferedBodySSAProducers(functions, pkg.Scope().Lookup("bufferedCommit").Type(), []types.Type{pkg.Scope().Lookup("WALBufferedCommitData").Type(), pkg.Scope().Lookup("walBufferedCommitPayload").Type()}, pkg.Scope().Lookup("OpBufferedCommit").(*types.Const), recordCalls, recordDelegates, owners)
	}
	t.Run("production", func(t *testing.T) { require.Empty(t, check(t, "")) })
	mutations := map[string]string{
		"empty":                `func bypass(d *WALBufferedCommitData) bufferedCommit { c := bufferedCommit{}; c.writes = d.Writes; return c }`,
		"zero":                 `type guardAlias = bufferedCommit; func bypass(d *WALBufferedCommitData) bufferedCommit { var c guardAlias; c.writes = d.Writes; return c }`,
		"pointer":              `func bypass(c *bufferedCommit, d *WALBufferedCommitData) { c.writes = d.Writes }`,
		"map_alias":            `func bypass(c *bufferedCommit, d *WALBufferedCommitData) { writes := c.writes; for k,v := range d.Writes { writes[k] = v } }`,
		"var_alias":            `func bypass(c *bufferedCommit, d *WALBufferedCommitData) { var writes = c.writes; for k,v := range d.Writes { writes[k] = v } }`,
		"chained_alias":        `func bypass(c *bufferedCommit, d *WALBufferedCommitData) { first := c.writes; second := first; for k,v := range d.Writes { second[k] = v } }`,
		"phi_alias":            `func bypass(c *bufferedCommit, d *WALBufferedCommitData, choose bool) { w := map[string][]byte{}; if choose { w = c.writes }; for k,v := range d.Writes { w[k] = v } }`,
		"helper_alias":         `func mutate(w map[string][]byte) { w["x"] = nil }; func bypass(c *bufferedCommit) { mutate(c.writes) }`,
		"closure_alias":        `func bypass(c *bufferedCommit) { w := c.writes; func(){ w["x"] = nil }() }`,
		"transport_field":      `func bypass(d *WALBufferedCommitData, writes map[string][]byte) { d.Writes = writes }`,
		"wire_var_alias":       `func bypass(d *walBufferedCommitPayload) { var writes = d.Writes; writes["x"] = nil }`,
		"transport_var_alias":  `func bypass(d *WALBufferedCommitData) { var writes = d.Writes; writes["x"] = nil }`,
		"raw_transport_apply":  `import "github.com/dgraph-io/badger/v4"; func bypass(b *BadgerEngine, d *WALBufferedCommitData) error { return b.db.Update(func(tx *badger.Txn) error { return tx.Set([]byte("x"), d.Writes["x"]) }) }`,
		"alternate_wal_writer": `func bypass(w *WAL, d *WALBufferedCommitData) error { return w.Append(OpBufferedCommit, d) }`,
		"other_wal_prepare":    `func bypass(w *WAL) error { return w.prepareUnboundWALRecordLocked(OpBufferedCommit) }`,
		"other_wal_encoder":    `import ("bytes"; "time"); func bypass(w *WAL, b *bytes.Buffer) { w.encodeNextRecordLocked(b, OpBufferedCommit, nil, 0, time.Time{}, "test") }`,
		"other_wal_worker":     `import "bytes"; func bypass(w *WAL, b *bytes.Buffer, pending *walBufferedAppend) { w.appendBufferedRecordLocked(b, pending) }`,
		"aggregate_escape":     `type holder struct { m map[string][]byte }; func bypass(c *bufferedCommit) holder { return holder{m:c.writes} }`,
		"range_body":           `func bypass(c *bufferedCommit) { for _, body := range c.writes { body[0] = 1 } }`,
		"returned_alias":       `func alias(w map[string][]byte) map[string][]byte { return w }; func bypass(c *bufferedCommit) { alias(c.writes)["x"] = nil }`,
		"opaque_alias":         `func bypass(c *bufferedCommit, f func(map[string][]byte)) { f(c.writes) }`,
		"body_alias":           `func bypass(c *bufferedCommit) { body := c.writes["x"]; body[0] = 1 }`,
		"new":                  `type guardAlias = bufferedCommit; func bypass() *bufferedCommit { return new(guardAlias) }`,
		"promoted":             `type guardEmbedded struct { bufferedCommit }; func bypass(c *guardEmbedded, d *WALBufferedCommitData) { c.writes = d.Writes }`,
		"conversion":           `type guardCopy bufferedCommit; func bypass(c guardCopy) bufferedCommit { return bufferedCommit(c) }`,
		"clear":                `func bypass(c *bufferedCommit) { clear(c.writes) }`,
	}
	for name, source := range mutations {
		t.Run(name, func(t *testing.T) {
			require.NotEmpty(t, check(t, source), "SSA must reject the physical producer/mutation")
		})
	}
	for name, source := range map[string]string{
		"captured_reader": `func allowed(c *bufferedCommit) int { w := c.writes; return func() int { return len(w) }() }`,
		"delegate":        `func delegate(b *BadgerEngine, d *WALBufferedCommitData) (bufferedCommit,error) { return b.importBufferedWALRecord(b.work.Context(), d, walForeignImport) }`,
		"unrelated":       `type unrelated struct { writes map[string][]byte }; func allowed(c *unrelated) { c.writes = nil }`,
	} {
		t.Run(name, func(t *testing.T) {
			require.Empty(t, check(t, source), "the owner call and unrelated field remain allowed")
		})
	}
}
