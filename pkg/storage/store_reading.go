package storage

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/orneryd/hbdb"
)

// storeReading reads what a store holds once, when it is opened or restored, for
// everything the engine keeps of it in memory: how many nodes and relationships each
// database has, the newest version of each database, the values of its node indexes and
// uniqueness rules, and those of its relationship indexes. Each of these used to read the
// store for itself, one after the other.
//
// Several readers share the keys out among them (readInOrder). The entries of the indexes
// are put in in the order of the keys, and everything that is counted does not depend on it.
// So the result is the same however many readers there are. Of a
// record only the properties that an index names are decoded, but a record that the
// decoder of whole records refuses ends the reading with the same error (the checked mode
// of projectedNodeDecoder).
//
// After a kill the same reading also finds out which of the stored counts, label entries
// and version heads are wrong (storeChecks).
type storeReading struct {
	b       *BadgerEngine
	readers *storeReaderPool
	checks  storeChecks
	readTs  uint64
	tables  []badger.TableInfo

	nodeIndexes   []*nodeIndexReading // in the order of the stored definitions
	relationships relationshipIndexReading

	names ownedNames

	// What does not depend on the order: the readers add it up themselves, under mu.
	mu           sync.Mutex
	nodes, edges storedCounts
	versions     map[string]*namespaceVersions
	damage       *relationshipDamage
	labels       labelRecount
	types        *edgeTypeCountSnapshot

	// What the checks need and find.
	labelSets *labelSets
	heads     *headFindings

	// How far the reading is, for the log.
	reads       atomic.Pointer[string]
	parts, done atomic.Int64
}

type loadedSchema struct {
	namespace  string
	schema     *SchemaManager
	definition *SchemaDefinition
}

// storedCounts is the number of records of one kind: all, and those of each database,
// whose name includes the colon (namespacePrefixFromID).
type storedCounts struct {
	total      int64
	namespaces map[string]int64
}

// ownedNames has each name of a database, a label or a relationship type once, as a copy of
// its own. Everything that a reading counts by a name has it from here. A name that was cut
// out of a record or an ID would keep all of this in memory.
type ownedNames struct {
	mu sync.RWMutex
	of map[string]string
}

func (n *ownedNames) own(name string) string {
	n.mu.RLock()
	owned, known := n.of[name]
	n.mu.RUnlock()
	if known {
		return owned
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if owned, known = n.of[name]; known {
		return owned
	}
	if n.of == nil {
		n.of = make(map[string]string)
	}
	owned = strings.Clone(name)
	n.of[owned] = owned
	return owned
}

// countedEntries is how many different things one reader counts before it adds them to the
// result. An entry has only numbers and names that the reading owns, so all are of one size.
const countedEntries = 4096

// storedKeyCounter counts the keys of one part. The keys of a database lie together.
type storedKeyCounter struct {
	r         *storeReading
	into      *storedCounts
	total     int64
	namespace string // of the key at hand, with its colon; empty without a database
	run       int64
}

func (c *storedKeyCounter) count(key []byte) {
	c.total++
	id := key[1:]
	if c.namespace != "" && len(id) >= len(c.namespace) && string(id[:len(c.namespace)]) == c.namespace {
		c.run++
		return
	}
	c.settle()
	if colon := bytes.IndexByte(id, ':'); colon > 0 {
		c.namespace, c.run = c.r.names.own(string(id[:colon+1])), 1
	}
}

// database is that of the key at hand, if its ID goes on behind the colon.
func (c *storedKeyCounter) database(key []byte) (string, bool) {
	if c.namespace == "" || len(key)-1 == len(c.namespace) {
		return "", false
	}
	return c.namespace[:len(c.namespace)-1], true
}

func (c *storedKeyCounter) settle() {
	c.r.mu.Lock()
	defer c.r.mu.Unlock()
	c.into.total += c.total
	if c.run > 0 {
		c.into.namespaces[c.namespace] += c.run
	}
	c.total, c.namespace, c.run = 0, "", 0
}

// readStore reads the store for these schemas, whose indexes it fills. It publishes
// nothing else. A loader: it reads past a restore's hold (viewHeld).
func (b *BadgerEngine) readStore(ctx context.Context, schemas []loadedSchema, readers *storeReaderPool, checks storeChecks) (*storeReading, error) {
	r := &storeReading{b: b, readers: readers, checks: checks}
	for _, loaded := range schemas {
		if reading := newNodeIndexReading(loaded); reading != nil {
			r.nodeIndexes = append(r.nodeIndexes, reading)
		}
		r.relationships.declare(loaded)
	}
	if err := r.read(ctx, b.db.viewHeld); err != nil {
		return nil, err
	}
	for _, reading := range r.nodeIndexes {
		for _, idx := range reading.indexes {
			idx.markFilled()
		}
	}
	return r, nil
}

func (r *storeReading) read(ctx context.Context, view func(func(txn *badger.Txn) error) error) error {
	b := r.b
	stepLog := b.log
	if b.inMemory {
		stepLog = nil
	}
	name := "reading the stored nodes and relationships"
	if r.checks.any() {
		name = "reading the stored nodes and relationships, and comparing counts and versions with them"
	}
	step := BeginStartStep(stepLog, name, r.progress, "store", b.dataDir, "readers", r.readers.mostReaders())
	defer step.End()
	return view(func(txn *badger.Txn) error {
		r.readTs, r.tables = txn.ReadTs(), b.db.Tables()
		r.nodes.namespaces, r.edges.namespaces = make(map[string]int64), make(map[string]int64)
		r.versions = make(map[string]*namespaceVersions)
		if r.checks.readLabels() {
			highest, _ := b.idDict.numberRanges()
			r.labelSets = newLabelSets(highest, &r.names)
			r.labels.counts = make(map[string]int64)
			r.types = newEdgeTypeCountSnapshot()
		}
		if r.checks.heads {
			r.heads = newHeadFindings(b.idDict)
		}
		if err := r.readNodes(ctx); err != nil {
			return err
		}
		if r.checks.labelIndex && r.labels.fault == nil {
			if err := r.readLabelIndex(ctx); err != nil {
				return err
			}
		}
		if err := r.readRelationships(ctx); err != nil {
			return err
		}
		return r.readVersions(ctx)
	})
}

func (r *storeReading) progress() []any {
	what := r.reads.Load()
	if what == nil {
		return nil
	}
	return []any{"reading", *what, "parts_done", r.done.Load(), "parts", r.parts.Load()}
}

// publish hands the counts, the versions and the relationship indexes to the engine.
func (r *storeReading) publish() {
	b := r.b
	b.nodeCount.Store(r.nodes.total)
	b.edgeCount.Store(r.edges.total)
	b.namespaceCountsMu.Lock()
	b.namespaceNodeCounts, b.namespaceEdgeCounts = r.nodes.namespaces, r.edges.namespaces
	b.namespaceCountsMu.Unlock()
	b.mvccByNamespaceMu.Lock()
	b.mvccReadVersions = r.versions
	b.mvccByNamespaceMu.Unlock()
	b.installRelationshipUniqueIndexes(r.relationships.indexes)
}

// storedKeyPart is a part of the keys that begin with prefix: from from on, up to to,
// which is not in it. Without to it goes on to the last one.
type storedKeyPart struct {
	prefix, from, to []byte
	nodeIndexes      *nodeIndexReading // the bodies are read for them
}

// storedKeyParts divides the keys of a range by the tables of the store into parts of
// about the same size, several for each reader, so that all of them end at about the
// same time. What is only in memory yet, or in few tables, stays one part.
func (r *storeReading) storedKeyParts(whole storedKeyPart) []storedKeyPart {
	const partBytes = 4 << 20
	most := 4 * r.readers.mostReaders()
	if most == 4 {
		return []storedKeyPart{whole}
	}
	type table struct {
		first []byte
		size  int64
	}
	var within []table
	var total int64
	for _, info := range r.tables {
		// A table names its first and last key with their version behind them.
		if len(info.Left) < 8 || len(info.Right) < 8 {
			continue
		}
		first, last := info.Left[:len(info.Left)-8], info.Right[:len(info.Right)-8]
		if bytes.Compare(last, whole.from) < 0 || whole.to != nil && bytes.Compare(first, whole.to) >= 0 ||
			whole.to == nil && bytes.Compare(first, whole.prefix) > 0 && !bytes.HasPrefix(first, whole.prefix) {
			continue
		}
		within = append(within, table{first, int64(info.UncompressedSize)})
		total += int64(info.UncompressedSize)
	}
	slices.SortFunc(within, func(a, b table) int { return bytes.Compare(a.first, b.first) })
	size := max(partBytes, total/int64(most))
	var parts []storedKeyPart
	var filled int64
	for _, t := range within {
		if filled >= size && bytes.Compare(t.first, whole.from) > 0 {
			part := whole
			part.to = t.first
			parts = append(parts, part)
			whole.from, filled = t.first, 0
		}
		filled += t.size
	}
	return append(parts, whole)
}

// visitStoredKeys calls visit for each key of the part.
func (r *storeReading) visitStoredKeys(ctx context.Context, txn *badger.Txn, part storedKeyPart, visit func(item *badger.Item) error) error {
	it := txn.NewIterator(badgerPrefixIteratorOptions(part.prefix))
	defer it.Close()
	var cancellation bulkReadCancellation
	for it.Seek(part.from); it.ValidForPrefix(part.prefix); it.Next() {
		if err := cancellation.check(ctx); err != nil {
			return err
		}
		item := it.Item()
		if part.to != nil && bytes.Compare(item.Key(), part.to) >= 0 {
			break
		}
		if err := visit(item); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// nodeIndexReading are the node indexes of one database, and with them its uniqueness
// rules, which keep their values in an index of the same label and property.
type nodeIndexReading struct {
	namespace string
	indexes   []*CompositeIndex
	unique    []*UniqueConstraint // of each index, nil without a rule
	shared    []bool              // a pair of nodes with the same value was reported
	byLabel   map[string][]int
	include   map[string]struct{} // the properties of all of them
}

func newNodeIndexReading(loaded loadedSchema) *nodeIndexReading {
	if loaded.namespace == "" || loaded.schema == nil {
		return nil
	}
	r := &nodeIndexReading{namespace: loaded.namespace, byLabel: make(map[string][]int), include: make(map[string]struct{})}
	loaded.schema.mu.RLock()
	defer loaded.schema.mu.RUnlock()
	for _, idx := range loaded.schema.compositeIndexes {
		if idx != nil {
			r.indexes = append(r.indexes, idx)
		}
	}
	if len(r.indexes) == 0 {
		return nil
	}
	slices.SortFunc(r.indexes, func(a, b *CompositeIndex) int { return strings.Compare(a.Name, b.Name) })
	r.unique, r.shared = make([]*UniqueConstraint, len(r.indexes)), make([]bool, len(r.indexes))
	for _, constraint := range loaded.schema.uniqueConstraints {
		if i := slices.Index(r.indexes, constraint.index); i >= 0 {
			r.unique[i] = constraint
		}
	}
	for i, idx := range r.indexes {
		idx.resetForReading()
		r.byLabel[idx.Label] = append(r.byLabel[idx.Label], i)
		for _, property := range idx.Properties {
			r.include[property] = struct{}{}
		}
	}
	return r
}

// chunkPostings are the entries that a chunk has for one index, in the order of the keys.
type chunkPostings struct {
	ids  []NodeID
	keys []indexPostingKeys
}

// indexPostingKeys is the value of an index of one property, or the prepared keys of one
// of several.
type indexPostingKeys struct {
	value     any
	composite *preparedCompositeNodeKeys
}

// indexChunk is what a reader hands over: entries for indexes, for these depend on the order
// of the keys. It has nothing else, and shares no memory with the records: every text in it
// is a copy of its own and was measured when it was added. So bytes is what it holds.
type indexChunk struct {
	postings []chunkPostings // by index
	texts    int64           // bytes of the IDs, the values and the prepared keys
	entries  int
}

const (
	chunkIndexBytes = int64(unsafe.Sizeof(chunkPostings{}))
	postingIDBytes  = int64(unsafe.Sizeof(NodeID("")))
	postingKeyBytes = int64(unsafe.Sizeof(indexPostingKeys{}))
	// queuedChunkBytes is a place in a queue. It has room for twice as many when it grows.
	queuedChunkBytes = 2 * int64(unsafe.Sizeof(orderedChunk[indexChunk]{}))
)

func newIndexChunk(indexes int) indexChunk {
	return indexChunk{postings: make([]chunkPostings, indexes)}
}

// bytes is what the chunk holds: the lists with all the room they have, and the texts.
func (c *indexChunk) bytes() int64 {
	size := queuedChunkBytes + int64(cap(c.postings))*chunkIndexBytes + c.texts
	for i := range c.postings {
		size += int64(cap(c.postings[i].ids))*postingIDBytes + int64(cap(c.postings[i].keys))*postingKeyBytes
	}
	return size
}

// full: it is time to hand it over.
func (c *indexChunk) full() bool {
	return c.texts+int64(c.entries)*(postingIDBytes+postingKeyBytes) >= storeReadingChunk
}

// add files the keys for one index, if there are any.
func (c *indexChunk) add(index int, id NodeID, keys *preparedCompositeNodeKeys) {
	p := &c.postings[index]
	switch {
	case keys.hasValue:
		value, size := ownedValue(keys.value)
		p.keys = append(p.keys, indexPostingKeys{value: value})
		c.texts += size
	case keys.prefixCount > 0:
		owned := *keys
		p.keys = append(p.keys, indexPostingKeys{composite: &owned})
		c.texts += int64(unsafe.Sizeof(owned)) + int64(cap(owned.prefixOverflow))*int64(unsafe.Sizeof(""))
		for i := range owned.prefixCount {
			c.texts += textBytes(len(preparedPrefixHash(&owned, i)))
		}
	default:
		return
	}
	p.ids = append(p.ids, id)
	c.texts += textBytes(len(id))
	c.entries++
}

// textBytes is what Go gives out for a text or a small value.
func textBytes(length int) int64 { return int64(length+15) &^ 15 }

// ownedValue is the value for a chunk to keep, and what it takes in memory beside its place
// in the list.
func ownedValue(value any) (any, int64) {
	const header = 16 // of a text that a list refers to
	switch value := value.(type) {
	case bool, int64, float64:
		return value, 16
	case string: // the decoder has made it for this record alone
		return value, header + textBytes(len(value))
	case compositeIndexKey: // was built with room to spare
		return compositeIndexKey(strings.Clone(string(value))), header + textBytes(len(value))
	}
	of := reflect.ValueOf(value)
	size := textBytes(int(of.Type().Size()))
	if of.Kind() == reflect.Pointer && !of.IsNil() {
		of = of.Elem()
		size = textBytes(int(of.Type().Size()))
	}
	if of.Kind() == reflect.Struct {
		for i := range of.NumField() {
			if field := of.Field(i); field.Kind() == reflect.String {
				size += textBytes(field.Len())
			}
		}
	}
	return value, size
}

// file puts the entry into the index, whose lock the caller holds.
func (k *indexPostingKeys) file(idx *CompositeIndex, id NodeID) {
	if k.composite != nil {
		idx.applyNodeKeysLocked(id, k.composite)
		return
	}
	idx.fileValueLocked(id, k.value)
}

func (r *storeReading) readNodes(ctx context.Context) error {
	parts := r.nodeParts()
	return readInOrderOf(ctx, r, "nodes", parts, r.readNodePart, func(part int, chunk indexChunk) error {
		return r.fileNodes(parts[part].nodeIndexes, chunk)
	})
}

// nodeParts begins with the databases that have an index, in the order of their
// definitions. Of all other nodes only the keys are read.
func (r *storeReading) nodeParts() []storedKeyPart {
	var parts, indexed []storedKeyPart
	for _, reading := range r.nodeIndexes {
		prefix := append([]byte{prefixNode}, reading.namespace...)
		whole := storedKeyPart{prefix: append(slices.Clone(prefix), ':'), nodeIndexes: reading}
		whole.from = whole.prefix
		whole.to = append(prefix, ':'+1)
		indexed = append(indexed, whole)
		parts = append(parts, r.storedKeyParts(whole)...)
	}
	slices.SortFunc(indexed, func(a, b storedKeyPart) int { return bytes.Compare(a.from, b.from) })
	rest := storedKeyPart{prefix: []byte{prefixNode}, from: []byte{prefixNode}}
	for _, own := range indexed {
		between := rest
		between.to = own.from
		parts = append(parts, r.storedKeyParts(between)...)
		rest.from = own.to
	}
	return append(parts, r.storedKeyParts(rest)...)
}

func (r *storeReading) readNodePart(ctx context.Context, txn *badger.Txn, part storedKeyPart, out *partOutput[indexChunk]) error {
	counter := storedKeyCounter{r: r, into: &r.nodes}
	var decoder *projectedNodeDecoder
	var check *nodeCheck
	indexes, readLabels := part.nodeIndexes, r.checks.readLabels()
	if indexes != nil {
		decoder = &projectedNodeDecoder{b: r.b, txn: txn, include: indexes.include, checked: true,
			namespace: indexes.namespace, bindings: make(map[uint64]projectedProperty)}
	}
	if r.checks.any() {
		check = r.newNodeCheck()
	}
	var chunk indexChunk
	if indexes != nil {
		chunk = newIndexChunk(len(indexes.indexes))
	}
	if err := r.visitStoredKeys(ctx, txn, part, func(item *badger.Item) error {
		key := item.Key()
		counter.count(key)
		if check != nil {
			check.begin(key)
		}
		if indexes == nil && !readLabels {
			return nil
		}
		database, named := counter.database(key)
		if body := item.ValueSize(); body >= storeReadingLargeBody {
			if err := out.hold(body); err != nil {
				return err
			}
		}
		if err := item.Value(func(body []byte) error {
			if indexes == nil {
				if named {
					labels, err := decodeStoredNodeLabels(body)
					check.labelled(database, labels, err)
				}
				return nil
			}
			node, err := r.b.decodeStoredNodeProjection(txn, indexes.namespace, body, indexes.include, nil, nil, decoder)
			if err != nil {
				return fmt.Errorf("schema: rebuild unique values: decode node: %w", err)
			}
			if readLabels && named {
				check.labelled(database, node.Labels, nil)
			}
			for _, label := range node.Labels {
				for _, i := range indexes.byLabel[label] {
					var keys preparedCompositeNodeKeys
					if err := indexes.indexes[i].prepareNodeKeys(ctx, node.Properties, &keys); err != nil {
						return fmt.Errorf("schema: rebuild composite indexes: namespace=%q index=%q: %w", indexes.namespace, indexes.indexes[i].Name, err)
					}
					chunk.add(i, node.ID, &keys)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if chunk.full() {
			full := chunk
			chunk = newIndexChunk(len(indexes.indexes))
			return out.send(full, full.bytes())
		}
		out.release() // a large record is only decoded; what is kept of it is counted
		return nil
	}); err != nil {
		return err
	}
	counter.settle()
	if readLabels {
		check.settle()
	}
	if chunk.entries == 0 {
		return nil
	}
	return out.send(chunk, chunk.bytes())
}

func (r *storeReading) fileNodes(indexes *nodeIndexReading, chunk indexChunk) error {
	for i := range chunk.postings {
		postings, idx, constraint := &chunk.postings[i], indexes.indexes[i], indexes.unique[i]
		idx.mu.Lock()
		for n, id := range postings.ids {
			key := &postings.keys[n]
			if constraint != nil && !indexes.shared[i] {
				if holder, held := otherHolder(idx, key.value, id); held {
					// Both nodes and the constraint were accepted when they were written, so
					// they do not keep the store closed. Both are filed as holders of the
					// value below: any other write of it is refused until none is left.
					indexes.shared[i] = true
					r.b.log.Warn("stored nodes share a value under a UNIQUE constraint; the constraint applies to new writes. This is the first such pair",
						"namespace", indexes.namespace, "label", constraint.Label, "property", constraint.Property, "node", holder, "other_node", id)
				}
			}
			key.file(idx, id)
		}
		idx.mu.Unlock()
	}
	return nil
}

// otherHolder is another node that has the value, as a uniqueness rule compares it.
func otherHolder(idx *CompositeIndex, value any, id NodeID) (NodeID, bool) {
	switch value.(type) {
	case nanIndexKey, nonNilUnorderedIndexKey:
		return "", false // equal to nothing
	}
	for _, holder := range idx.values[value] {
		if holder != id {
			return holder, true
		}
	}
	return "", false
}

// resetForReading empties the index, before the stored nodes are put into it.
func (idx *CompositeIndex) resetForReading() {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.values = make(map[interface{}][]NodeID)
	idx.uniqueValuesComplete.Store(false)
	idx.unfilled.Store(true)
	idx.incompleteValues = nil
	idx.sharedValues, idx.sharedFull, idx.sharedPrefixes = nil, nil, nil
	idx.sortedNonNilKeys = nil
	idx.keysDirty = true
	idx.keyChanges, idx.keyBuild = sortedKeyChanges{}, nil // a running build holds old keys
	idx.releaseCompositeOrderLocked()
	idx.orderedRevision++
	idx.fullIndex = make(map[string][]NodeID)
	idx.prefixIndex = make(map[string][]NodeID)
}

// relationshipIndexReading are the declared value indexes of relationships, of all
// databases, up to relationshipUniqueIndexLimit.
type relationshipIndexReading struct {
	namespaces []string // of each index
	indexes    []*relationshipUniqueIndex
	byType     map[string][]int
	include    map[string]struct{}
}

func (r *relationshipIndexReading) declare(loaded loadedSchema) {
	for _, declaration := range declaredRelationshipEqualityIndexes(loaded.namespace, loaded.definition) {
		if len(r.indexes) == relationshipUniqueIndexLimit {
			return
		}
		if r.byType == nil {
			r.byType, r.include = make(map[string][]int), make(map[string]struct{})
		}
		r.byType[declaration.key.relType] = append(r.byType[declaration.key.relType], len(r.indexes))
		r.indexes = append(r.indexes, newRelationshipUniqueIndex(declaration.key, declaration.properties))
		r.namespaces = append(r.namespaces, loaded.namespace)
		for _, property := range declaration.properties {
			r.include[property] = struct{}{}
		}
	}
}

// relationshipDamage is a relationship that cannot be decoded. The first one is that
// which the reading of one type after the other, by the numbers of the relationships,
// would come to first.
type relationshipDamage struct {
	index  int
	number uint64
	err    error
}

func (r *storeReading) readRelationships(ctx context.Context) error {
	whole := storedKeyPart{prefix: []byte{prefixEdge}, from: []byte{prefixEdge}}
	if err := readInOrderOf(ctx, r, "relationships", r.storedKeyParts(whole), r.readRelationshipPart, r.fileRelationships); err != nil {
		return err
	}
	if damage := r.damage; damage != nil {
		return fmt.Errorf("schema: rebuild relationship equality index %q in %q: %w", r.relationships.indexes[damage.index].key.relType, r.relationships.namespaces[damage.index], damage.err)
	}
	for _, idx := range r.relationships.indexes {
		if err := idx.orderByNumber(ctx, r.b.idDict); err != nil {
			return err
		}
	}
	return nil
}

func earlierDamage(a, b *relationshipDamage) *relationshipDamage {
	if a == nil || b != nil && cmp.Or(cmp.Compare(b.index, a.index), cmp.Compare(b.number, a.number)) < 0 {
		return b
	}
	return a
}

func (r *storeReading) readRelationshipPart(ctx context.Context, txn *badger.Txn, part storedKeyPart, out *partOutput[indexChunk]) error {
	declared, types := &r.relationships, r.checks.types
	counter := storedKeyCounter{r: r, into: &r.edges}
	var check *relationshipCheck
	if r.checks.any() {
		check = r.newRelationshipCheck(txn)
	}
	include := declared.include
	if include == nil {
		include = map[string]struct{}{}
	}
	selection := compactEdgeProjection{AnyEndpoints: true, Include: include,
		scan: &projectedNodeDecoder{b: r.b, txn: txn, include: include, checked: true}}
	chunk := newIndexChunk(len(declared.indexes))
	if err := r.visitStoredKeys(ctx, txn, part, func(item *badger.Item) error {
		key := item.Key()
		counter.count(key)
		if check != nil {
			check.begin(key)
		}
		if len(declared.indexes) == 0 && !types {
			return nil
		}
		if body := item.ValueSize(); body >= storeReadingLargeBody {
			if err := out.hold(body); err != nil {
				return err
			}
		}
		if err := item.Value(func(body []byte) error {
			relType, readable := adjacencyEntryTypeBytes(body)
			indexes := declared.byType[string(relType)]
			indexed := len(declared.indexes) > 0 && (!readable || len(indexes) > 0)
			if !indexed && !types {
				return nil
			}
			id := EdgeID(key[1:])
			selection.scan.useNamespace(key[1:])
			edge, err := r.b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(id), body, id, selection)
			if err != nil && !indexed {
				return nil // not counted, as it cannot be read
			}
			if err != nil {
				damage, damageErr := r.relationshipDamage(txn, id, err)
				r.mu.Lock()
				defer r.mu.Unlock()
				r.damage = earlierDamage(r.damage, damage)
				return damageErr
			}
			if database, named := counter.database(key); types && named {
				if err := check.count(database, edge, body); err != nil {
					return err
				}
			}
			for _, i := range indexes {
				idx := declared.indexes[i]
				if !strings.HasPrefix(string(id), idx.key.namespace+":") {
					continue
				}
				var keys preparedCompositeNodeKeys
				if err := idx.prepareEdgeKeys(ctx, edge, &keys); err != nil {
					return err
				}
				chunk.add(i, NodeID(id), &keys)
			}
			return nil
		}); err != nil {
			return err
		}
		if chunk.full() {
			full := chunk
			chunk = newIndexChunk(len(declared.indexes))
			return out.send(full, full.bytes())
		}
		out.release() // a large record is only decoded; what is kept of it is counted
		return nil
	}); err != nil {
		return err
	}
	counter.settle()
	if types {
		check.settle()
	}
	if chunk.entries == 0 {
		return nil
	}
	return out.send(chunk, chunk.bytes())
}

// relationshipDamage says for which index a relationship that cannot be decoded is
// missing: the first whose type lists it. One that no indexed type lists is no reason to
// refuse the store here; whoever reads it is told.
func (r *storeReading) relationshipDamage(txn *badger.Txn, id EdgeID, cause error) (*relationshipDamage, error) {
	number, known := r.b.idDict.lookupEdgeNumID(id)
	if !known {
		return nil, nil
	}
	for i, idx := range r.relationships.indexes {
		_, err := txn.Get(edgeTypeIndexKey(idx.key.relType, number))
		if errors.Is(err, badger.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return &relationshipDamage{index: i, number: number, err: cause}, nil
	}
	return nil, nil
}

func (r *storeReading) fileRelationships(_ int, chunk indexChunk) error {
	for i := range chunk.postings {
		postings, idx := &chunk.postings[i], r.relationships.indexes[i].index
		for n, id := range postings.ids {
			postings.keys[n].file(idx, id)
		}
	}
	return nil
}

func newRelationshipUniqueIndex(key relationshipUniqueIndexKey, properties []string) *relationshipUniqueIndex {
	owned := slices.Clone(properties)
	return &relationshipUniqueIndex{key: key, properties: owned, index: &CompositeIndex{Properties: slices.Clone(owned),
		values: make(map[interface{}][]NodeID), fullIndex: make(map[string][]NodeID), prefixIndex: make(map[string][]NodeID)}}
}

// orderByNumber puts the relationships of each value into the order of their numbers,
// in which the index of their type lists them and new ones are added.
func (idx *relationshipUniqueIndex) orderByNumber(ctx context.Context, ids *idDictionary) error {
	var cancellation bulkReadCancellation
	var numbered []numberedEdge
	order := func(posting []NodeID) error {
		if len(posting) < 2 {
			return cancellation.check(ctx)
		}
		numbered = numbered[:0]
		for _, id := range posting {
			if err := cancellation.check(ctx); err != nil {
				return err
			}
			number, _ := ids.lookupEdgeNumID(EdgeID(id))
			numbered = append(numbered, numberedEdge{number, id})
		}
		slices.SortStableFunc(numbered, func(a, b numberedEdge) int { return cmp.Compare(a.number, b.number) })
		for i := range numbered {
			posting[i] = numbered[i].id
		}
		return nil
	}
	for _, posting := range idx.index.values {
		if err := order(posting); err != nil {
			return err
		}
	}
	for _, postings := range []map[string][]NodeID{idx.index.fullIndex, idx.index.prefixIndex} {
		for _, posting := range postings {
			if err := order(posting); err != nil {
				return err
			}
		}
	}
	return nil
}

type numberedEdge struct {
	number uint64
	id     NodeID
}

// namespaceVersions is the newest version that is stored in a database.
type namespaceVersions struct {
	sequence uint64
	nanos    int64
	err      error  // of the first record that cannot be read
	errAt    string // the key of that record
}

func (v *namespaceVersions) track(head MVCCHead) {
	for _, version := range [...]MVCCVersion{head.Version, head.FloorVersion} {
		v.sequence = max(v.sequence, version.CommitSequence)
		v.nanos = max(v.nanos, version.CommitTimestamp.UTC().UnixNano())
	}
}

func (v *namespaceVersions) fail(key string, err error) {
	if err != nil && (v.err == nil || key < v.errAt) {
		v.err, v.errAt = err, key
	}
}

// addVersions adds what one reader has found in its part.
func (r *storeReading) addVersions(part map[string]*namespaceVersions) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for namespace, found := range part {
		versions := r.versions[namespace]
		if versions == nil {
			r.versions[namespace] = found
			continue
		}
		versions.sequence, versions.nanos = max(versions.sequence, found.sequence), max(versions.nanos, found.nanos)
		versions.fail(found.errAt, found.err)
	}
}

// readVersions reads the version records of all nodes and relationships, one after the
// other as they are stored, instead of looking up the one of each stored record. So the
// records of deleted ones are among them until the clean-up takes them away: a deletion
// is a version as well, and the next commit must not be older. A record that cannot be
// read keeps its database closed, not the store, and only if what it belongs to exists.
func (r *storeReading) readVersions(ctx context.Context) error {
	var parts []storedKeyPart
	for kind := range headKinds {
		// The version records are read together with the heads, and there can be many more of
		// them. So the parts are divided by the tables of both, each at a whole number.
		keys := []byte{kind.heads()}
		if r.checks.heads {
			keys = append(keys, kind.records())
		}
		var ends []uint64
		for _, prefix := range keys {
			for _, part := range r.storedKeyParts(storedKeyPart{prefix: []byte{prefix}, from: []byte{prefix}}) {
				if part.to != nil {
					var number [8]byte
					copy(number[:], part.to[1:])
					ends = append(ends, binary.BigEndian.Uint64(number[:]))
				}
			}
		}
		slices.Sort(ends)
		rest := storedKeyPart{prefix: keys[:1:1], from: keys[:1:1]}
		for _, end := range slices.Compact(ends) {
			part := rest
			part.to = kind.head(end)
			parts = append(parts, part)
			rest.from = part.to
		}
		parts = append(parts, rest)
	}
	return r.readParts(ctx, "versions", parts, r.readVersionPart)
}

func (r *storeReading) readVersionPart(ctx context.Context, txn *badger.Txn, part storedKeyPart) error {
	b, found := r.b, make(map[string]*namespaceVersions)
	kind := nodeHeads
	if part.prefix[0] == prefixMVCCEdgeHead {
		kind = relationshipHeads
	}
	var compared *headComparison
	if r.checks.heads {
		compared = r.newHeadComparison(txn, kind, part)
		defer compared.close()
	}
	// The database of the record before: neighbours are often of the same.
	var namespace string
	var versions *namespaceVersions
	if err := r.visitStoredKeys(ctx, txn, part, func(item *badger.Item) error {
		key := item.Key()
		if len(key) != 1+8 {
			return nil
		}
		number := binary.BigEndian.Uint64(key[1:])
		id, known := kind.idOf(b.idDict, number)
		if !known {
			return nil
		}
		var head MVCCHead
		err := item.Value(func(value []byte) error {
			var err error
			head, err = decodeMVCCHead(value)
			return err
		})
		if compared != nil {
			state := headRead
			if err != nil {
				state = headUnreadable
				compared.found.cannotRead(number)
			}
			if compareErr := compared.head(ctx, number, head, state); compareErr != nil || state == headUnreadable {
				return compareErr
			}
		}
		prefix, ok := namespacePrefixFromID(id)
		if !ok {
			return nil
		}
		if prefix != namespace {
			namespace = prefix
			name := strings.TrimSuffix(prefix, ":")
			if versions = found[name]; versions == nil {
				if len(found) >= countedEntries {
					r.addVersions(found)
					found = make(map[string]*namespaceVersions)
				}
				versions = &namespaceVersions{}
				found[strings.TrimSuffix(r.names.own(prefix), ":")] = versions
			}
		}
		if err == nil && b.hasMVCCFloor(kind.records(), number) {
			err = b.applyMVCCPruneFloorInTxn(txn, append([]byte{kind.records()}, key[1:]...), &head)
		}
		if err != nil {
			if _, bodyErr := txn.Get(kind.body(id)); bodyErr == nil {
				versions.fail(string(key), err)
			}
			return nil
		}
		versions.track(head)
		return nil
	}); err != nil {
		return err
	}
	if compared != nil {
		if err := compared.rest(ctx); err != nil {
			return err
		}
	}
	r.addVersions(found)
	return nil
}

// storeReadingPartHook lets a test stop the reading of a part before it begins.
var storeReadingPartHook atomic.Pointer[func(what string, part int)]

// readInOrderOf is readInOrder for parts of the store's keys. Every reader has a
// transaction of its own at the time of the reading.
func readInOrderOf[T any](ctx context.Context, r *storeReading, what string, parts []storedKeyPart, read func(ctx context.Context, txn *badger.Txn, part storedKeyPart, out *partOutput[T]) error, apply func(part int, chunk T) error) error {
	r.done.Store(0)
	r.parts.Store(int64(len(parts)))
	r.reads.Store(&what)
	return readInOrder(ctx, r.readers, len(parts), func(ctx context.Context, part int, out *partOutput[T]) error {
		defer r.done.Add(1)
		if hook := storeReadingPartHook.Load(); hook != nil {
			(*hook)(what, part)
		}
		txn := r.b.db.newTxnAt(r.readTs, false)
		defer txn.Discard()
		return read(ctx, txn, parts[part], out)
	}, apply)
}

// readParts is for readers that hand nothing over.
func (r *storeReading) readParts(ctx context.Context, what string, parts []storedKeyPart, read func(ctx context.Context, txn *badger.Txn, part storedKeyPart) error) error {
	return readInOrderOf(ctx, r, what, parts, func(ctx context.Context, txn *badger.Txn, part storedKeyPart, _ *partOutput[struct{}]) error {
		return read(ctx, txn, part)
	}, nil)
}
