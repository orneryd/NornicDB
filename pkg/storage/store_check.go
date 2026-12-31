package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/dgraph-io/badger/v4"
)

// storeChecks says what a reading of the store finds out besides what it fills. After an
// orderly stop the stored counts and the label index are right. After a kill, or when the
// mark of the last stop does not vouch for them, they are compared with the stored nodes and
// relationships, and only what is wrong is written again. The version heads are compared
// always.
type storeChecks struct {
	labels     bool // count the nodes of each label
	labelIndex bool // and see whether the label index has them all, and each node its number
	types      bool // count the relationships of each type, also by the labels of both ends
	heads      bool // find the version heads that are wrong (storedVersions.repair)
}

func (c storeChecks) any() bool        { return c.readLabels() || c.heads }
func (c storeChecks) readLabels() bool { return c.labels || c.labelIndex || c.types }

// checkStore reads the store for the checks alone.
func (b *BadgerEngine) checkStore(ctx context.Context, checks storeChecks) (*storeReading, error) {
	r := &storeReading{b: b, readers: storeReaders(), checks: checks}
	if err := r.read(ctx, b.db.View); err != nil {
		return nil, err
	}
	return r, nil
}

// labelSets are the labels of all nodes: each combination once, and for each node, by its
// number, which one it has. That takes 4 bytes for each number that was ever given out,
// and spares the reading of both ends of every relationship.
type labelSets struct {
	of []atomic.Uint32 // the place in sets, from 1 on; 0 if it is not known

	mu     sync.RWMutex
	keys   []string
	sets   [][]string
	at     map[string]uint32 // by the labels as they are stored
	beyond map[uint64]uint32 // of the few numbers that are far above all others (numberRanges)
	names  *ownedNames
}

func newLabelSets(highest uint64, names *ownedNames) *labelSets {
	return &labelSets{of: make([]atomic.Uint32, highest+1), at: make(map[string]uint32), beyond: make(map[uint64]uint32), names: names}
}

func (s *labelSets) put(number uint64, set uint32) {
	if number < uint64(len(s.of)) {
		s.of[number].Store(set)
		return
	}
	s.mu.Lock()
	s.beyond[number] = set
	s.mu.Unlock()
}

func (s *labelSets) get(number uint64) uint32 {
	if number < uint64(len(s.of)) {
		return s.of[number].Load()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.beyond[number]
}

func (s *labelSets) labels(set uint32) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sets[set-1]
}

// labelSetReader is what one reader knows of the sets already, at most countedEntries.
type labelSetReader struct {
	sets  *labelSets
	known map[string]uint32 // by the keys that sets has
	key   []byte
}

func (r *labelSetReader) set(labels []string) uint32 {
	r.key = r.key[:0]
	for _, label := range labels {
		r.key = binary.AppendUvarint(r.key, uint64(len(label)))
		r.key = append(r.key, label...)
	}
	if set := r.known[string(r.key)]; set != 0 {
		return set
	}
	key, set := r.sets.own(r.key, labels)
	if r.known == nil || len(r.known) >= countedEntries {
		r.known = make(map[string]uint32)
	}
	r.known[key] = set
	return set
}

// own is the combination with this key, and the one copy of the key.
func (s *labelSets) own(key []byte, labels []string) (string, uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if set := s.at[string(key)]; set != 0 {
		return s.keys[set-1], set
	}
	unique := uniqueLabels(labels)
	for i, label := range unique {
		unique[i] = s.names.own(label)
	}
	s.keys, s.sets = append(s.keys, string(key)), append(s.sets, unique)
	set := uint32(len(s.sets))
	s.at[s.keys[set-1]] = set
	return s.keys[set-1], set
}

// labelFault is a node whose labels cannot be counted.
type labelFault struct {
	id  NodeID
	err error
}

func earlierFault(a, b *labelFault) *labelFault {
	if a == nil || b != nil && b.id < a.id {
		return b
	}
	return a
}

// labelRecount is what the bodies of the nodes say about the stored label counts.
type labelRecount struct {
	counts map[string]int64 // of database, zero byte and label
	fault  *labelFault      // of the first node that cannot be counted; the counts are useless then
	// Each label of each node has one entry in the label index.
	labels, entries int64
}

type labelledNodes struct {
	namespace string
	set       uint32
}

// nodeCheck is what one reader finds out about the nodes of a part.
type nodeCheck struct {
	r      *storeReading
	labels labelSetReader

	id     NodeID // of the node at hand
	number uint64
	known  bool // both ways, if labels are read

	counts map[labelledNodes]int64 // at most countedEntries
}

func (r *storeReading) newNodeCheck() *nodeCheck {
	return &nodeCheck{r: r, labels: labelSetReader{sets: r.labelSets}, counts: make(map[labelledNodes]int64)}
}

// begin is called for each key.
func (c *nodeCheck) begin(key []byte) {
	if len(key) <= 1 {
		c.id = ""
		return
	}
	ids := c.r.b.idDict
	c.id = NodeID(key[1:])
	c.number, c.known = ids.lookupNodeNumID(c.id)
	if c.r.checks.heads {
		c.r.heads.of[nodeHeads].exists(c.number, c.known)
	}
	if c.known && c.r.checks.readLabels() {
		reverse, ok := ids.lookupNodeIDByNum(c.number)
		c.known = ok && reverse == c.id
	}
}

// labelled takes the labels of the node at hand, or why they cannot be read. The name of the
// database is one that the reading owns.
func (c *nodeCheck) labelled(namespace string, labels []string, err error) {
	if err != nil {
		c.r.failLabels(&labelFault{c.id, &labelRecountDecodeError{nodeID: c.id, cause: err}})
		return
	}
	set := c.labels.set(labels)
	if c.known {
		c.r.labelSets.put(c.number, set)
	} else if c.r.checks.labelIndex {
		c.r.failLabels(&labelFault{c.id, fmt.Errorf("corrupt node ID dictionary for %q: restore a verified snapshot and journal", c.id)})
	}
	c.counts[labelledNodes{namespace, set}]++
	if len(c.counts) >= countedEntries {
		c.settle()
	}
}

func (r *storeReading) failLabels(fault *labelFault) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.labels.fault = earlierFault(r.labels.fault, fault)
}

// settle adds the counts to the result.
func (c *nodeCheck) settle() {
	c.r.mu.Lock()
	defer c.r.mu.Unlock()
	result := &c.r.labels
	for nodes, count := range c.counts {
		labels := c.r.labelSets.labels(nodes.set)
		result.labels += int64(len(labels)) * count
		for _, label := range labels {
			result.counts[nodes.namespace+"\x00"+label] += count
		}
	}
	clear(c.counts)
}

// readLabelIndex counts the entries of the label index that belong to a label of a stored
// node. There is one for each at most, so none is missing when there are as many entries
// as labels.
func (r *storeReading) readLabelIndex(ctx context.Context) error {
	whole := storedKeyPart{prefix: []byte{prefixLabelIndex}, from: []byte{prefixLabelIndex}}
	return r.readParts(ctx, "label index", r.storedKeyParts(whole), func(ctx context.Context, txn *badger.Txn, part storedKeyPart) error {
		var entries int64
		var label []byte
		has := make(map[uint32]bool) // whether a set has the label
		if err := r.visitStoredKeys(ctx, txn, part, func(item *badger.Item) error {
			key := item.Key()
			end := len(key) - 1 - 8
			if end < 1 || key[end] != 0 {
				return nil
			}
			if !bytes.Equal(key[1:end], label) {
				label = append(label[:0], key[1:end]...)
				clear(has)
			}
			set := r.labelSets.get(binary.BigEndian.Uint64(key[end+1:]))
			if set == 0 {
				return nil
			}
			listed, known := has[set]
			if !known {
				listed = slices.Contains(r.labelSets.labels(set), string(label))
				has[set] = listed
			}
			if listed {
				entries++
			}
			return nil
		}); err != nil {
			return err
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.labels.entries += entries
		return nil
	})
}

// countedRelationships are those of one type, or those of one type with one combination of
// labels at one end.
type countedRelationships struct {
	namespace, edgeType string
	set                 uint32 // 0 for all of the type
	atEnd               bool
}

// relationshipCheck is what one reader finds out about the relationships of a part.
type relationshipCheck struct {
	r      *storeReading
	txn    *badger.Txn
	labels labelSetReader
	types  map[string]string              // what it knows of the owned names already, at most countedEntries
	counts map[countedRelationships]int64 // at most countedEntries, and two
}

func (r *storeReading) newRelationshipCheck(txn *badger.Txn) *relationshipCheck {
	return &relationshipCheck{r: r, txn: txn, labels: labelSetReader{sets: r.labelSets}, types: make(map[string]string), counts: make(map[countedRelationships]int64)}
}

func (c *relationshipCheck) begin(key []byte) {
	if c.r.checks.heads && len(key) > 1 {
		c.r.heads.of[relationshipHeads].exists(c.r.b.idDict.lookupEdgeNumID(EdgeID(key[1:])))
	}
}

// count counts a relationship that could be decoded. The name of the database is one that
// the reading owns.
func (c *relationshipCheck) count(namespace string, edge *Edge, body []byte) error {
	if edge.Type == "" {
		return nil
	}
	edgeType, known := c.types[edge.Type]
	if !known {
		if len(c.types) >= countedEntries {
			clear(c.types)
		}
		edgeType = c.r.names.own(edge.Type)
		c.types[edgeType] = edgeType
	}
	c.counts[countedRelationships{namespace: namespace, edgeType: edgeType}]++
	start, end := compactEdgeEndpoints(body)
	for _, node := range [...]struct {
		number uint64
		id     NodeID
		atEnd  bool
	}{{start, edge.StartNode, false}, {end, edge.EndNode, true}} {
		set := c.r.labelSets.get(node.number)
		if set == 0 {
			labels, err := c.r.b.readNodeLabelsIfPresentInTxn(c.txn, node.id)
			if err != nil {
				return err
			}
			set = c.labels.set(labels)
		}
		c.counts[countedRelationships{namespace, edgeType, set, node.atEnd}]++
	}
	if len(c.counts) >= countedEntries {
		c.settle()
	}
	return nil
}

// settle adds the counts to the result.
func (c *relationshipCheck) settle() {
	c.r.mu.Lock()
	defer c.r.mu.Unlock()
	result := c.r.types
	for counted, count := range c.counts {
		if counted.set == 0 {
			result.types[namespaceEdgeType{namespace: counted.namespace, edgeType: counted.edgeType}] += count
			continue
		}
		byLabel := result.startLabels
		if counted.atEnd {
			byLabel = result.endLabels
		}
		for _, label := range c.r.labelSets.labels(counted.set) {
			byLabel[namespaceEdgeTypeLabel{namespace: counted.namespace, label: label, edgeType: counted.edgeType}] += count
		}
	}
	clear(c.counts)
}

const anyNumber = ^uint64(0) // as a limit: up to the last one

// numberSet has a place for every number, and each number once: a bit up to the highest one
// for which the dictionary has room in a list (numberRanges), and an entry for each of the
// few that are far above all others.
type numberSet struct {
	bits []atomic.Uint64

	mu     sync.Mutex
	beyond map[uint64]struct{}
	order  []uint64 // of those beyond, made when somebody asks for the next
}

func newNumberSet(highest uint64) *numberSet {
	return &numberSet{bits: make([]atomic.Uint64, highest/64+1)}
}

// add is false if the set has the number already.
func (s *numberSet) add(number uint64) bool {
	if number/64 < uint64(len(s.bits)) {
		bit := uint64(1) << (number % 64)
		return s.bits[number/64].Or(bit)&bit == 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, has := s.beyond[number]; has {
		return false
	}
	if s.beyond == nil {
		s.beyond = make(map[uint64]struct{})
	}
	s.beyond[number] = struct{}{}
	s.order = nil
	return true
}

func (s *numberSet) has(number uint64) bool {
	if number/64 < uint64(len(s.bits)) {
		return s.bits[number/64].Load()&(1<<(number%64)) != 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, has := s.beyond[number]
	return has
}

// from is the first number of the set that is not below the given one, but below the limit.
// It looks no farther than there: whoever asks for one interval after the other goes through
// the set once in all.
func (s *numberSet) from(number, limit uint64) (uint64, bool) {
	for i := number / 64; i < uint64(len(s.bits)) && i*64 < limit; i++ {
		word := s.bits[i].Load()
		if i == number/64 {
			word &= ^uint64(0) << (number % 64)
		}
		if word != 0 {
			first := i*64 + uint64(bits.TrailingZeros64(word))
			return first, first < limit
		}
	}
	if limit <= uint64(len(s.bits))*64 {
		return 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.order == nil {
		s.order = slices.Sorted(maps.Keys(s.beyond))
	}
	if i, _ := slices.BinarySearch(s.order, number); i < len(s.order) {
		return s.order[i], s.order[i] < limit
	}
	return 0, false
}
