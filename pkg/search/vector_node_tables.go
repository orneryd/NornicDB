package search

import (
	"encoding/binary"
	"errors"
	"hash/maphash"
	"os"

	"github.com/orneryd/nornicdb/pkg/security"
)

// vectorNodeTables is what a vector file says of the nodes that the service indexes: the
// values that filter hits, and which vectors belong to which node. The service owns these
// tables, and its vector file keeps none of them: a save takes one copy to write, a start
// gives them to the service, and in between their digest tells whether they have changed.
// A store without a service keeps those that were set or loaded.
type vectorNodeTables struct {
	Labels     map[string][]string          `msgpack:"node_labels,omitempty"`
	Types      map[string]string            `msgpack:"node_types,omitempty"`
	Named      map[string]map[string]string `msgpack:"node_named_vectors,omitempty"`
	Properties map[string]map[string]string `msgpack:"node_property_vectors,omitempty"`
	Chunks     map[string][]string          `msgpack:"node_chunk_vectors,omitempty"`
}

func (t vectorNodeTables) clone() vectorNodeTables {
	types := make(map[string]string, len(t.Types)) // no table of a clone is nil: its owner writes to it
	for id, nodeType := range t.Types {
		types[id] = nodeType
	}
	return vectorNodeTables{Labels: cloneStringSlices(t.Labels), Types: types, Named: cloneNestedStringMaps(t.Named), Properties: cloneNestedStringMaps(t.Properties), Chunks: cloneStringSlices(t.Chunks)}
}

func (meta *VectorFileStoreMeta) nodeTables() vectorNodeTables {
	return vectorNodeTables{Labels: meta.NodeLabels, Types: meta.NodeTypes, Named: meta.NodeNamedVectors, Properties: meta.NodePropertyVectors, Chunks: meta.NodeChunkVectors}
}

func (meta *VectorFileStoreMeta) setNodeTables(t vectorNodeTables) {
	meta.NodeLabels, meta.NodeTypes, meta.NodeNamedVectors, meta.NodePropertyVectors, meta.NodeChunkVectors = t.Labels, t.Types, t.Named, t.Properties, t.Chunks
}

// vectorNodeTablesDigest names the content of the tables within this process. Equal
// tables have equal digests: the order of a map does not count, that of a list does, and
// an empty table, map or list equals one that is not there.
type vectorNodeTablesDigest [2]uint64

var vectorNodeTablesSeeds = [2]maphash.Seed{maphash.MakeSeed(), maphash.MakeSeed()}

func (t vectorNodeTables) digest() (sum vectorNodeTablesDigest) {
	var entry []byte
	begin := func(table byte, parts ...string) {
		entry = append(entry[:0], table)
		for _, part := range parts {
			entry = append(binary.AppendUvarint(entry, uint64(len(part))), part...)
		}
	}
	add := func() { // the sum does not depend on the order of the entries
		for i, seed := range vectorNodeTablesSeeds {
			sum[i] += maphash.Bytes(seed, entry)
		}
	}
	lists := func(table byte, lists map[string][]string) {
		for id, list := range lists {
			begin(table, id)
			for _, value := range list {
				entry = append(binary.AppendUvarint(entry, uint64(len(value))), value...)
			}
			add()
		}
	}
	nested := func(table byte, maps map[string]map[string]string) {
		for id, values := range maps {
			begin(table, id)
			add()
			for name, value := range values {
				begin(table, id, name, value)
				add()
			}
		}
	}
	lists('l', t.Labels)
	for id, nodeType := range t.Types {
		begin('t', id, nodeType)
		add()
	}
	nested('n', t.Named)
	nested('p', t.Properties)
	lists('c', t.Chunks)
	return sum
}

// noteNodeTables tells the store which tables its next save has. The number that names
// the state of the file changes if they are others than those of the last save or load,
// and only then: a saved graph refers to it. keep are the tables that the store has to
// have itself, nil for a service, which hands its own to each save. All of it changes in
// one turn of the lock, so that no save has the number of one state and the tables of
// another.
func (v *VectorFileStore) noteNodeTables(tables vectorNodeTables, typesPersisted bool, keep *vectorNodeTables) {
	digest := tables.digest()
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.tablesDigest != digest || !v.nodeMetadataPersisted || v.nodeTypesPersisted != typesPersisted {
		v.generation.advance()
	}
	v.tables, v.tablesDigest = keep, digest
	v.nodeMetadataPersisted, v.nodeTypesPersisted = true, typesPersisted
}

// nodeTablesLocked returns the tables that the store has, or, when a service has taken
// them, those of its last save, which only the published file has. A file with other
// tables is not the one that this store has written. The caller holds checkpointMu and mu.
func (v *VectorFileStore) nodeTablesLocked() (tables vectorNodeTables, err error) {
	if v.tables != nil {
		return *v.tables, nil
	}
	if !v.checkpointLoaded {
		return tables, nil // nothing was saved yet
	}
	f, err := security.OpenRootedFile(v.metaPath, os.O_RDONLY, 0)
	if err != nil {
		return tables, err
	}
	err = decodeSearchCheckpoint(f.File, &tables, v.metadataCipher)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil && tables.digest() != v.tablesDigest {
		err = rejectVectorCheckpoint(errors.New("the saved vector metadata is not that of the open file"))
	}
	return tables, err
}

// giveNodeTables hands the loaded tables over: the caller owns them, and the store has
// them no longer. complete is false when the file does not say everything.
func (v *VectorFileStore) giveNodeTables() (tables vectorNodeTables, complete bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.tables != nil {
		tables = *v.tables
	}
	v.tables = nil
	if tables.Labels == nil {
		tables.Labels = make(map[string][]string)
	}
	if tables.Types == nil {
		tables.Types = make(map[string]string)
	}
	if tables.Named == nil {
		tables.Named = make(map[string]map[string]string)
	}
	if tables.Properties == nil {
		tables.Properties = make(map[string]map[string]string)
	}
	if tables.Chunks == nil {
		tables.Chunks = make(map[string][]string)
	}
	return tables, v.hasNodeMetadataLocked()
}
