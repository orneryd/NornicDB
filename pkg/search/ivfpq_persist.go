package search

import (
	"context"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/security"
)

type ivfpqMetaSnapshot struct {
	FormatVersion   int          `msgpack:"format_version"`
	Profile         IVFPQProfile `msgpack:"profile"`
	BuiltAtUnixNano int64        `msgpack:"built_at_unix_nano"`
	// MaxResidual bounds PQ scores (IVFPQIndex.scoreBound); a bundle saved
	// before it loads with no bound.
	MaxResidual        float64   `msgpack:"max_residual,omitempty"`
	ResidualKnown      bool      `msgpack:"residual_known,omitempty"`
	MaxCoordinateError []float64 `msgpack:"max_coordinate_error,omitempty"`
}

type ivfpqCodebooksSnapshot struct {
	Codebooks []ivfpqCodebook `msgpack:"codebooks"`
}

type ivfpqListsSnapshot struct {
	Lists    []ivfpqList           `msgpack:"lists"`
	Overflow []ivfpqOverflowVector `msgpack:"overflow,omitempty"`
}

const ivfpqDirName = "ivfpq"

func ivfpqBundleDir(basePath string) string {
	if basePath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(basePath), ivfpqDirName)
}

// SaveIVFPQBundle persists an IVFPQ index as an atomic multipart bundle.
func SaveIVFPQBundle(basePath string, idx *IVFPQIndex) error {
	return saveIVFPQBundle(basePath, idx, nil, nil)
}

func saveIVFPQBundle(basePath string, idx *IVFPQIndex, overlay *annMutationOverlay, vectorStore *VectorFileStore) error {
	mutations := overlay.snapshot()
	mutations.VectorStoreCount, mutations.VectorStoreSlots, mutations.VectorStoreGeneration = vectorStore.stateVersion()
	return saveIVFPQBundleSnapshot(basePath, idx, mutations, nil)
}

func saveIVFPQBundleSnapshot(basePath string, idx *IVFPQIndex, mutations annMutationOverlaySnapshot, files *savedFiles) error {
	if basePath == "" || idx == nil {
		return nil
	}
	dir := ivfpqBundleDir(basePath)
	if dir == "" {
		return nil
	}
	return writeMsgpackSnapshotsAtomic(dir, map[string]any{
		"meta":      ivfpqMetaSnapshot{FormatVersion: ivfpqBundleFormatVersion, Profile: idx.profile, BuiltAtUnixNano: idx.builtAtUnixNano, MaxResidual: idx.maxResidual, ResidualKnown: idx.residualKnown, MaxCoordinateError: idx.maxCoordinateError},
		"centroids": idx.centroids,
		"codebooks": ivfpqCodebooksSnapshot{Codebooks: idx.codebooks},
		"lists":     ivfpqListsSnapshot{Lists: idx.lists, Overflow: idx.overflow},
		"mutations": mutations,
	}, files)
}

// removeIVFPQBundle removes a saved compressed index and what is listed of it.
func (f *savedFiles) removeIVFPQBundle(basePath string) error {
	dir := ivfpqBundleDir(basePath)
	if dir == "" {
		return nil
	}
	if _, err := security.RootedStat(dir); security.NoSuchPath(err) {
		return nil
	}
	if err := security.RemoveAllRootedPath(dir); err != nil {
		return err
	}
	return f.drop(dir)
}

// LoadIVFPQBundle loads an IVFPQ multipart snapshot bundle.
func LoadIVFPQBundle(basePath string) (*IVFPQIndex, error) {
	idx, _, err := loadIVFPQBundle(basePath, nil)
	return idx, err
}

func loadIVFPQBundle(basePath string, files *savedFiles) (*IVFPQIndex, annMutationOverlaySnapshot, error) {
	if basePath == "" {
		return nil, annMutationOverlaySnapshot{}, nil
	}
	dir := ivfpqBundleDir(basePath)
	if dir == "" {
		return nil, annMutationOverlaySnapshot{}, nil
	}
	if _, err := security.RootedStat(dir); err != nil {
		if os.IsNotExist(err) {
			return nil, annMutationOverlaySnapshot{}, nil
		}
		return nil, annMutationOverlaySnapshot{}, err
	}

	meta := ivfpqMetaSnapshot{}
	if err := decodeMsgpackFile(filepath.Join(dir, "meta"), &meta, files); err != nil {
		return nil, annMutationOverlaySnapshot{}, err
	}
	if meta.FormatVersion != ivfpqBundleFormatVersion {
		return nil, annMutationOverlaySnapshot{}, nil
	}
	centroids := make([][]float32, 0)
	if err := decodeMsgpackFile(filepath.Join(dir, "centroids"), &centroids, files); err != nil {
		return nil, annMutationOverlaySnapshot{}, err
	}
	codebooks := ivfpqCodebooksSnapshot{}
	if err := decodeMsgpackFile(filepath.Join(dir, "codebooks"), &codebooks, files); err != nil {
		return nil, annMutationOverlaySnapshot{}, err
	}
	lists := ivfpqListsSnapshot{}
	if err := decodeMsgpackFile(filepath.Join(dir, "lists"), &lists, files); err != nil {
		return nil, annMutationOverlaySnapshot{}, err
	}
	mutations := annMutationOverlaySnapshot{}
	if err := decodeMsgpackFile(filepath.Join(dir, "mutations"), &mutations, files); err != nil && !os.IsNotExist(err) {
		return nil, annMutationOverlaySnapshot{}, err
	}
	idx := &IVFPQIndex{
		profile:            meta.Profile,
		centroids:          centroids,
		centroidNorm:       normalizeCentroids(centroids),
		codebooks:          codebooks.Codebooks,
		lists:              lists.Lists,
		overflow:           lists.Overflow,
		formatVersion:      meta.FormatVersion,
		builtAtUnixNano:    meta.BuiltAtUnixNano,
		maxResidual:        meta.MaxResidual,
		residualKnown:      meta.ResidualKnown,
		maxCoordinateError: meta.MaxCoordinateError,
	}
	idx.population() // deduplicate the immutable union before publication
	idx.initScratchPool()
	return idx, mutations, nil
}

func decodeMsgpackFile(path string, dst any, files *savedFiles) error {
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	return files.decode(file.File, path, dst)
}

func (s *Service) ivfpqPersistenceBasePath(vectorPath, hnswPath string) string {
	if hnswPath != "" {
		return hnswPath
	}
	return vectorPath
}

func (s *Service) persistIVFPQBackground(vectorPath, hnswPath string) {
	basePath := s.ivfpqPersistenceBasePath(vectorPath, hnswPath)
	if basePath == "" {
		return
	}
	s.indexMu.Lock()
	s.ivfpqMu.RLock()
	idx := s.servingIVFPQ()
	mutations := s.ivfpqOverlay.snapshot()
	s.ivfpqMu.RUnlock()
	s.mu.RLock()
	vectorStore := s.vectorFileStore
	s.mu.RUnlock()
	mutations.VectorStoreCount, mutations.VectorStoreSlots, mutations.VectorStoreGeneration = vectorStore.stateVersion()
	s.indexMu.Unlock()
	if idx == nil || idx.Count() == 0 {
		return
	}
	if err := saveIVFPQBundleSnapshot(basePath, idx, mutations, s.savedFiles); err != nil {
		s.recordSaveOutcome("IVFPQ save", err)
		s.logPrintf("⚠️ Background persist: failed to save IVFPQ bundle (%s): %v", basePath, err)
		return
	}
	s.logPrintf("📇 Background persist: IVFPQ bundle saved (%s, vectors=%d)", basePath, idx.Count())
}

// loadSavedIVFPQLocked serves the saved compressed index if it is the one of the
// vectors as they are now. The caller owns ivfpqMu, and either creates the
// pipeline under pipelineMu or builds the indexes, when none is cached: it
// publishes without retiring one.
func (s *Service) loadSavedIVFPQLocked(profile IVFPQProfile, vfs *VectorFileStore) bool {
	s.mu.RLock()
	basePath := s.ivfpqPersistenceBasePath(s.vectorIndexPath, s.hnswIndexPath)
	s.mu.RUnlock()
	loaded, mutations, err := loadIVFPQBundle(basePath, s.savedFiles)
	if err != nil || loaded == nil || !loaded.compatibleProfile(profile) || !mutations.matchesVectorStore(vfs) {
		return false
	}
	// Query-only knobs do not require rebuilding the compressed codes.
	loaded.profile.NProbe = profile.NProbe
	loaded.profile.RerankTopK = profile.RerankTopK
	s.publishVectorServing(func() {
		s.ivfpqOverlay.restore(mutations)
		s.ivfpqIndex = loaded
	}, false)
	return true
}

// loadCompressedForComparison serves the saved compressed index, if one is used,
// before a build compares the saved vectors with the stored nodes: the vectors
// that change are then recorded as those of live writes are.
func (s *Service) loadCompressedForComparison(vfs *VectorFileStore) {
	if vfs == nil {
		return
	}
	profile := ResolveCompressedANNProfile(vfs.Count(), vfs.GetDimensions(), vfs.Count() > 0)
	if !profile.Active {
		return
	}
	s.ivfpqMu.Lock()
	defer s.ivfpqMu.Unlock()
	s.loadSavedIVFPQLocked(ivfpqProfileFromCompressed(profile), vfs)
}

// seedIDs (pipelineBuildSeeds) are resolved by the caller before pipelineMu,
// since they read the node metadata under indexMu.
func (s *Service) getOrBuildIVFPQIndex(ctx context.Context, profile IVFPQProfile, vfs *VectorFileStore, seedIDs []string) (*IVFPQIndex, error) {
	s.ivfpqMu.RLock()
	if s.servingIVFPQ() != nil && s.servingIVFPQ().compatibleProfile(profile) {
		idx := s.servingIVFPQ()
		s.ivfpqMu.RUnlock()
		return idx, nil
	}
	s.ivfpqMu.RUnlock()

	s.ivfpqMu.Lock()
	defer s.ivfpqMu.Unlock()
	if s.servingIVFPQ() != nil && s.servingIVFPQ().compatibleProfile(profile) {
		return s.servingIVFPQ(), nil
	}

	if s.loadSavedIVFPQLocked(profile, vfs) {
		return s.servingIVFPQ(), nil
	}

	if vfs == nil {
		return nil, localizedError(localization.SearchIVFPQVectorStoreUnavailable(), nil)
	}
	built, stats, err := BuildIVFPQFromVectorStore(ctx, vfs, profile, seedIDs)
	if err != nil {
		return nil, err
	}
	s.logPrintf("[IVFPQ] ✅ built | vectors=%d sample=%d lists=%d avg_list=%.1f max_list=%d bytes_per_vector=%.2f duration=%v",
		stats.VectorCount, stats.TrainingSampleCount, stats.ListCount, stats.AvgListSize, stats.MaxListSize, stats.BytesPerVector, stats.BuildDuration)
	s.publishVectorServing(func() {
		s.ivfpqIndex = built
		s.ivfpqOverlay.Reset()
	}, false)
	return s.servingIVFPQ(), nil
}
