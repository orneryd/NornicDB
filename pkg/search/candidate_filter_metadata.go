package search

import (
	"encoding/binary"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// wantedTypesLower is the one construction of the search API's wanted-type
// membership set. It is computed once per request or scan, never per
// candidate, and holds exactly strings.ToLower of each requested type: the
// canonical loaded-node predicate (nodeMatchesType) compares lower
// forms, not EqualFold forms.
// An empty types list yields nil, which no predicate matches.
func wantedTypesLower(types []string) map[string]struct{} {
	if len(types) == 0 {
		return nil
	}
	wanted := make(map[string]struct{}, len(types))
	for _, wantedType := range types {
		wanted[strings.ToLower(wantedType)] = struct{}{}
	}
	return wanted
}

// filterByIndexedType applies the search API's label-or-type-property semantics
// from compact metadata maintained alongside the search indexes. It deliberately
// avoids loading nodes: document properties can be orders of magnitude larger
// than the labels needed by this predicate.
func (s *Service) filterByIndexedType(results []indexResult, types []string) ([]indexResult, bool) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	undecided := false
	for _, result := range results {
		if result.typed {
			continue
		}
		undecided = true
		if _, known := s.nodeLabels[result.ID]; !known {
			return nil, false
		}
	}
	if !undecided {
		return results, true
	}

	// Candidate slices are pipeline-owned and discarded after filtering. Reuse
	// their backing array to keep this metadata-only path allocation-free.
	admit := s.indexedTypeAdmitter(types)
	filtered := results[:0]
	for _, result := range results {
		if result.typed || admit(result.ID) {
			filtered = append(filtered, result)
		}
	}
	return filtered, true
}

// indexedTypeAdmitter returns the search API's label-or-type-property test
// for one node ID against types, from the compact metadata filterByIndexedType
// uses. A node with no metadata is admitted, and left to the full filter.
// The returned function reads s.nodeLabels and s.nodeTypes without locking:
// call it with s.indexMu held.
func (s *Service) indexedTypeAdmitter(types []string) func(id string) bool {
	return func(id string) bool {
		labels, known := s.nodeLabels[id]
		if !known {
			return true
		}
		for _, label := range labels {
			for _, nodeType := range types {
				if strings.EqualFold(label, nodeType) {
					return true
				}
			}
		}
		if indexedType, hasType := s.nodeTypes[id]; hasType {
			for _, nodeType := range types {
				if strings.EqualFold(indexedType, nodeType) {
					return true
				}
			}
		}
		return false
	}
}

// nodeFilterValues is what the indexes keep of a node to filter hits by: its
// labels and, if its property "type" is a string, that in small letters.
// Indexing stores these values, and a start from saved indexes compares them.
func nodeFilterValues(node *storage.Node) (labels []string, nodeType string, typed bool) {
	value, typed := node.Properties["type"].(string)
	return node.Labels, strings.ToLower(value), typed
}

// nodeIndexedLocked reports whether node id has a text or a vector in the
// indexes. No other node can be a hit. Caller holds indexMu.
func (s *Service) nodeIndexedLocked(id string) bool {
	if s.holdsNodeVectorsLocked(id) {
		return true
	}
	index := s.fulltext()
	if v2, ok := index.(*FulltextIndexV2); ok {
		_, found := v2.documentSlot(id)
		return found
	}
	if index == nil {
		return false
	}
	_, found := index.document(id)
	return found
}

// keepHitValuesLocked is the one decision what the service keeps of a node beside
// its entries in the indexes: the values that filter its hits and the places of its
// chunks for a node that can be a hit, and nothing for any other. It is called
// when the node's entries are what they are to be. Caller holds indexMu.
func (s *Service) keepHitValuesLocked(id string, node *storage.Node) {
	if !s.nodeIndexedLocked(id) {
		s.forgetHitValuesLocked(id)
		return
	}
	labels, nodeType, typed := nodeFilterValues(node)
	kept := s.labelLists.take(labels) // before its own list goes, which is mostly the same
	s.forgetHitValuesLocked(id)
	s.nodeLabels[id] = kept
	if typed {
		s.nodeTypes[id] = nodeType
	}
	s.rememberChunkSpansLocked(id, node)
}

// forgetHitValuesLocked gives up what keepHitValuesLocked kept. Caller holds indexMu.
func (s *Service) forgetHitValuesLocked(id string) {
	if labels, kept := s.nodeLabels[id]; kept {
		s.labelLists.giveBack(labels)
		delete(s.nodeLabels, id)
	}
	delete(s.nodeTypes, id)
	delete(s.nodeChunkSpans, id)
	s.documentKinds.forget(id)
}

// forgetUnindexedHitValuesLocked keeps, once one of the indexes was emptied, what is kept
// only of the nodes that the other still has. Their chunks are gone with the vectors.
func (s *Service) forgetUnindexedHitValuesLocked() {
	clear(s.nodeChunkSpans)
	for id := range s.nodeLabels {
		if !s.nodeIndexedLocked(id) {
			s.forgetHitValuesLocked(id)
		}
	}
}

// forgetAllHitValuesLocked is forgetHitValuesLocked for every node.
func (s *Service) forgetAllHitValuesLocked() {
	clear(s.nodeLabels)
	s.labelLists = labelLists{}
	clear(s.nodeTypes)
	clear(s.nodeChunkSpans)
	s.documentKinds.reset()
}

// takeSavedNodesLocked takes what a loaded vector file says of the nodes, as far as
// it has all of it. Of a node without an entry, which a file of an earlier version
// has too, nothing is kept (keepHitValuesLocked). The text index is loaded before.
// Caller holds indexMu and mu.
func (s *Service) takeSavedNodesLocked(vectors *VectorFileStore) {
	tables, complete := vectors.giveNodeTables()
	if !complete {
		return
	}
	s.forgetAllHitValuesLocked()
	s.forgetNodeVectorCountsLocked()
	s.nodeNamedVector, s.nodePropVector, s.nodeChunkVectors = tables.Named, tables.Properties, tables.Chunks
	for id, values := range tables.Labels {
		if !s.nodeIndexedLocked(id) {
			continue
		}
		s.nodeLabels[id] = s.labelLists.take(values)
		if nodeType, typed := tables.Types[id]; typed {
			s.nodeTypes[id] = nodeType
		}
		s.countVectorsLocked(id, 1)
	}
	s.rebuildNodeMembersLocked()
}

// labelLists has each list of labels once for all nodes that have it, and as long as
// one has it. The lists it gives out are never written to. Service.indexMu guards it.
type labelLists struct {
	lists map[string]*labelList
	key   []byte
}

type labelList struct {
	labels []string
	users  int
}

func (l *labelLists) find(labels []string) *labelList {
	l.key = l.key[:0]
	for _, label := range labels {
		l.key = append(binary.AppendUvarint(l.key, uint64(len(label))), label...)
	}
	return l.lists[string(l.key)]
}

// take returns the list with these labels for one more node.
func (l *labelLists) take(labels []string) []string {
	list := l.find(labels)
	if list == nil {
		list = &labelList{labels: make([]string, len(labels))}
		for i, label := range labels {
			list.labels[i] = strings.Clone(label)
		}
		if l.lists == nil {
			l.lists = make(map[string]*labelList)
		}
		l.lists[string(l.key)] = list
	}
	list.users++
	return list.labels
}

// giveBack ends the use of a list by one node, and the list with its last one.
func (l *labelLists) giveBack(labels []string) {
	if list := l.find(labels); list != nil {
		if list.users--; list.users == 0 {
			delete(l.lists, string(l.key))
		}
	}
}

// nodeMatchesType is the label-or-type-property predicate shared by batch
// candidate filtering and complete continuation scans. wanted must be
// wantedTypesLower(types); a nil or empty set matches nothing, which callers
// avoid by testing len(types) first.
func nodeMatchesType(node *storage.Node, wanted map[string]struct{}) bool {
	labels, nodeType, typed := nodeFilterValues(node)
	for _, label := range labels {
		if _, ok := wanted[strings.ToLower(label)]; ok {
			return true
		}
	}
	if !typed {
		return false
	}
	_, ok := wanted[nodeType]
	return ok
}
