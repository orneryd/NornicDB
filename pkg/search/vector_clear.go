package search

import (
	"github.com/orneryd/nornicdb/pkg/security"
	"os"
)

// ClearVectorIndex removes all embeddings from the vector index.
// This is used when regenerating all embeddings to reset the index count.
// It also removes persisted vector/ANN artifacts and returns any removal error.
// Live mutations and derived builds finish before the source is cleared.
//
// Example:
//
//	if err := svc.ClearVectorIndex(); err != nil { return err }
func (s *Service) ClearVectorIndex() error {
	return s.clearIndexes(false)
}

// ClearIndexes retires all collection-owned search data and capacity accounting.
// Use after dropping a database when its provider may reuse this service.
// Example: after dropping storage, call svc.ClearIndexes() before recreation.
func (s *Service) ClearIndexes() error {
	return s.clearIndexes(true)
}

// emptyIndexesLocked empties the indexes of nodes: the vectors, and with texts the texts
// too. It is the one place that knows every field of the service that holds something
// about a node, so nothing of one is left when all is emptied; a field that is missing
// here fails TestEveryFieldAboutNodesIsEmptied. Caller holds indexMu and mu.
func (s *Service) emptyIndexesLocked(texts bool) {
	s.closeVectorFileStoreLocked()
	if s.vectorIndex != nil {
		s.vectorIndex.Clear()
	}
	clear(s.nodeNamedVector)
	clear(s.nodePropVector)
	clear(s.nodeChunkVectors)
	s.vectorMembers.clear()
	clear(s.edgeTypes)
	clear(s.edgePropVector)
	clear(s.vectorCounts)
	s.leftOut = leftOutNodes{}
	s.chargeNothingLocked(texts)
	if texts {
		if index := s.fulltext(); index != nil {
			index.Clear()
		}
		s.forgetAllHitValuesLocked()
		s.hitPresence.reset()
		s.visibleCorpora.reset()
	} else {
		s.forgetUnindexedHitValuesLocked()
	}
	s.vectorVisibility.reset()
	if s.resultCache != nil {
		s.resultCache.Invalidate()
	}
}

func (s *Service) clearIndexes(all bool) error {
	s.lockBuildInOrder()
	defer s.unlockBuild()
	resume := s.pauseHNSWBuild()
	defer resume()
	// Persistence and clearing own the same file resources. Retire on-disk
	// coordinates too, so a reused service cannot reopen the dropped population.
	s.persistRunMu.Lock()
	defer s.persistRunMu.Unlock()
	defer s.indexChanged()
	s.retirePopulationProof()
	// Lock order: pipelineMu -> indexMu -> clusterStateMu -> mu -> leaf locks.
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	s.cacheDerivedVectorPipelineLocked(nil)

	s.indexMu.Lock()
	// Clearing the cluster generation is one cluster-state change.
	s.clusterStateMu.Lock()
	s.mu.Lock()
	s.emptyIndexesLocked(all)
	if s.servingGPUIndex() != nil {
		s.servingGPUIndex().Clear()
	}
	s.retireClusterGeneration(emptyClusterIndex)
	if all {
		s.endSavedLoad() // nothing is left of what a failed build had loaded
		s.hnswQuantizationOverride = nil
	}
	s.mu.Unlock()
	s.clusterStateMu.Unlock()
	s.indexMu.Unlock()

	// pipelineMu is held: the pipeline was dropped above, and no query can
	// cache another before this publication.
	s.publishVectorServing(func() {
		s.ivfpqMu.Lock()
		s.ivfpqIndex = nil
		s.ivfpqOverlay.Reset()
		s.ivfpqMu.Unlock()

		// Also clear HNSW index if it exists (frees memory from tombstones).
		// HNSW uses tombstones for deletes which never free memory, so explicit Clear() is required.
		s.hnswMu.Lock()
		if s.servingHNSW() != nil {
			s.servingHNSW().Clear()
			s.hnswIndex = nil // Reset to nil so it can be recreated lazily
		}
		s.hnswMu.Unlock()
	}, false)
	paths := []string{}
	if all && s.fulltextIndexPath != "" {
		paths = append(paths, s.fulltextIndexPath)
	}
	if s.vectorIndexPath != "" {
		// The tuple owner retires every file of the publication protocol.
		if err := removeVectorCheckpoint(s.vectorIndexPath); err != nil {
			return err
		}
	}
	if s.hnswIndexPath != "" {
		paths = append(paths, s.hnswIndexPath)
		if err := security.RemoveAllRootedPath(ivfHNSWDir(s.hnswIndexPath)); err != nil {
			return err
		}
	}
	for _, path := range paths {
		if err := security.RemoveRootedPath(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if s.hnswIndexPath != "" {
		paths = append(paths, ivfHNSWDir(s.hnswIndexPath))
	}
	if dir := ivfpqBundleDir(s.ivfpqPersistenceBasePath(s.vectorIndexPath, s.hnswIndexPath)); dir != "" {
		if err := security.RemoveAllRootedPath(dir); err != nil && !os.IsNotExist(err) {
			return err
		}
		paths = append(paths, dir)
	}
	return s.savedFiles.drop(paths...)
}
