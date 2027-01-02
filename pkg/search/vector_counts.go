package search

import (
	"maps"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// countVectorsLocked adds by to how many nodes have a vector for a property and a label,
// for each label and property of node id, and countEdgeVectorsLocked the same for a
// relationship and its type. Whoever changes the labels or the property vectors of one
// takes it out before (-1) and puts it in again after (1); nobody else writes the numbers.
// Vectors that are kept beside the properties do not count. Caller holds indexMu.
func (s *Service) countVectorsLocked(id string, by int) {
	for property := range s.nodePropVector[id] {
		for _, label := range s.nodeLabels[id] {
			s.addVectorCountLocked(VectorIndexTarget{Label: label, Property: property}, by)
		}
	}
}

func (s *Service) countEdgeVectorsLocked(id string, by int) {
	for property := range s.edgePropVector[id] {
		s.addVectorCountLocked(VectorIndexTarget{Label: s.edgeTypes[id], Property: property, Relationship: true}, by)
	}
}

func (s *Service) addVectorCountLocked(of VectorIndexTarget, by int) {
	if s.vectorCounts == nil {
		s.vectorCounts = make(map[VectorIndexTarget]int)
	}
	if s.vectorCounts[of] += by; s.vectorCounts[of] == 0 {
		delete(s.vectorCounts, of)
	}
}

// forgetNodeVectorCountsLocked is for when the property vectors of all nodes go at once.
func (s *Service) forgetNodeVectorCountsLocked() {
	maps.DeleteFunc(s.vectorCounts, func(of VectorIndexTarget, _ int) bool { return !of.Relationship })
}

// CountVectors returns how many nodes with the label, or relationships of the type, have a
// vector in the property here, and false while that is not known.
func (s *Service) CountVectors(of VectorIndexTarget) (int, bool) {
	if s.savedUncompared() {
		return 0, false
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	return s.vectorCounts[of], true
}

// WithoutVector returns those of ids, nodes with the label, that CountVectors does not count.
func (s *Service) WithoutVector(of VectorIndexTarget, ids []storage.NodeID) (without []storage.NodeID) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	for _, id := range ids {
		if _, held := s.nodePropVector[string(id)][of.Property]; !held || !slices.Contains(s.nodeLabels[string(id)], of.Label) {
			without = append(without, id)
		}
	}
	return without
}
