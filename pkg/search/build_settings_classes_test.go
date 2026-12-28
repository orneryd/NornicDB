package search

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/search/stemmer"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// setting says for one setting of the package what a start does after it alone
// changed: it builds the text and the vectors anew (sources), or what is built over
// the vectors (graph). For any other, why says why the saved files stay right.
type setting struct {
	builds  string
	value   string                // of an environment variable
	options func(*ServiceOptions) // of a new service
	set     func(*Service)
	why     string
}

const (
	sources = "sources"
	graph   = "graph"

	asked  = "is read when a search runs"
	runs   = "says when or how the service works, not what it saves"
	stored = "shapes what is built from storage at every start"
	encode = "is compared when the graph is loaded, whose codes are then made anew (setQuantizationLocked)"
	whole  = "a build holds all entries or fails; under a limit files are not compared"
)

var environmentSettings = map[string]setting{
	"NORNICDB_BM25_IDF_MIN_DOC_FREQ":               {builds: graph, value: "5"},
	"NORNICDB_GPU_BACKEND":                         {builds: graph, value: "cpu"},
	"NORNICDB_HNSW_BUILD_GPU_BATCH_SIZE":           {builds: graph, value: "512"},
	"NORNICDB_HNSW_BUILD_GPU_BEAM_QUERY_GROUP":     {builds: graph, value: "3"},
	"NORNICDB_HNSW_BUILD_GPU_BEAM_UNION_MAX":       {builds: graph, value: "777"},
	"NORNICDB_HNSW_BUILD_GPU_BEAM_WIDTH":           {builds: graph, value: "9"},
	"NORNICDB_HNSW_BUILD_GPU_CANDIDATE_K":          {builds: graph, value: "99"},
	"NORNICDB_HNSW_BUILD_GPU_DISTANCE_PRECISION":   {builds: graph, value: "fp16"},
	"NORNICDB_HNSW_BUILD_GPU_ENABLED":              {builds: graph, value: "false"},
	"NORNICDB_KMEANS_MAX_ITERATIONS":               {builds: graph, value: "50"},
	"NORNICDB_KMEANS_NUM_CLUSTERS":                 {builds: graph, value: "3"},
	"NORNICDB_KMEANS_SEED_DOCS_PER_TERM":           {builds: graph, value: "4"},
	"NORNICDB_KMEANS_SEED_MAX_TERMS":               {builds: graph, value: "99"},
	"NORNICDB_VECTOR_ANN_QUALITY":                  {builds: graph, value: "accurate"},
	"NORNICDB_VECTOR_HNSW_EF_CONSTRUCTION":         {builds: graph, value: "77"},
	"NORNICDB_VECTOR_HNSW_EF_SEARCH":               {builds: graph, value: "77"},
	"NORNICDB_VECTOR_HNSW_M":                       {builds: graph, value: "9"},
	"NORNICDB_VECTOR_HYBRID_ROUTING_LEX_TOP_TERMS": {builds: graph, value: "33"},
	"NORNICDB_VECTOR_HYBRID_ROUTING_W_LEX":         {builds: graph, value: "0.9"},
	"NORNICDB_VECTOR_HYBRID_ROUTING_W_SEM":         {builds: graph, value: "0.1"},
	"NORNICDB_VECTOR_IVFPQ_OVERFLOW_MAX":           {builds: graph, value: "99"},
	"NORNICDB_VECTOR_IVFPQ_TRAINING_SAMPLE_MAX":    {builds: graph, value: "5000"},
	"NORNICDB_VECTOR_IVF_HNSW_ENABLED":             {builds: graph, value: "true"},
	"NORNICDB_VECTOR_IVF_LISTS":                    {builds: graph, value: "32"},
	"NORNICDB_VECTOR_PQ_BITS":                      {builds: graph, value: "6"},
	"NORNICDB_VECTOR_PQ_SEGMENTS":                  {builds: graph, value: "2"},
	"NORNICDB_VECTOR_ROUTING_MODE":                 {builds: graph, value: "semantic"},

	"NORNICDB_BM25_PREFIX_MAX_EXPANSIONS":                  {why: asked},
	"NORNICDB_BM25_PREFIX_MIN_LEN":                         {why: asked},
	"NORNICDB_HNSW_MAINT_INTERVAL_MS":                      {why: runs},
	"NORNICDB_HNSW_MAX_TOMBSTONE_OVERHEAD_FACTOR":          {why: runs},
	"NORNICDB_HNSW_MIN_REBUILD_INTERVAL_SEC":               {why: runs},
	"NORNICDB_HNSW_REBUILD_ENABLED":                        {why: runs},
	"NORNICDB_HNSW_TOMBSTONE_REBUILD_RATIO":                {why: runs},
	"NORNICDB_KMEANS_NPROBE":                               {why: asked},
	"NORNICDB_SEARCH_BUILD_PROGRESS_LOG_SEC":               {why: runs},
	"NORNICDB_SEARCH_INDEX_PERSIST_DELAY_SEC":              {why: runs},
	"NORNICDB_SEARCH_LOG_TIMINGS":                          {why: runs},
	"NORNICDB_SEARCH_QUERY_CHUNK_OVERFLOW":                 {why: asked},
	"NORNICDB_SEARCH_QUERY_MAX_CHUNKS":                     {why: asked},
	"NORNICDB_SEARCH_RERANK_CONTEXT_PROPERTIES":            {why: asked},
	"NORNICDB_SEARCH_RERANK_MAX_DOCUMENT_BYTES":            {why: asked},
	"NORNICDB_SEARCH_RERANK_MAX_DOCUMENT_CHARS":            {why: asked},
	"NORNICDB_SEARCH_RESULT_CACHE_ENABLED":                 {why: asked},
	"NORNICDB_VECTOR_CPU_BRUTE_MAX_N":                      {why: asked},
	"NORNICDB_VECTOR_GPU_BRUTE_MAX_N":                      {why: asked},
	"NORNICDB_VECTOR_GPU_BRUTE_MIN_N":                      {why: asked},
	"NORNICDB_VECTOR_HNSW_BEAM_FACTOR":                     {why: asked},
	"NORNICDB_VECTOR_HNSW_BINARY_QUERY_BITS":               {why: encode},
	"NORNICDB_VECTOR_HNSW_METAL_MIN_CANDIDATES":            {why: asked},
	"NORNICDB_VECTOR_HNSW_PQ_COMPRESSION":                  {why: encode},
	"NORNICDB_VECTOR_HNSW_PQ_TRAINING_ITERATIONS":          {why: encode},
	"NORNICDB_VECTOR_HNSW_PQ_TRAINING_SAMPLE_MAX":          {why: encode},
	"NORNICDB_VECTOR_HNSW_QUANTIZATION":                    {why: encode},
	"NORNICDB_VECTOR_IVFPQ_NPROBE":                         {why: asked},
	"NORNICDB_VECTOR_IVFPQ_RERANK_TOPK":                    {why: asked},
	"NORNICDB_VECTOR_RUNTIME_STRATEGY_TRANSITIONS_ENABLED": {why: runs},
	"NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO":               {why: runs},
	"NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE":             {why: runs},
	"NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB":              {why: runs},
}

var optionSettings = map[string]setting{
	"BM25Stemmer": {builds: sources, options: func(o *ServiceOptions) {
		o.BM25Stemmer = &stemmer.Registration{APIVersion: 1, ID: "test", Version: "1", Stem: func(word string) string { return strings.TrimSuffix(word, "a") }}
	}},
	"BM25StemmerID":            {why: "names the stemmer, whose registration carries the ID that is compared"},
	"BM25MemoryMaxBytes":       {why: whole},
	"VectorMemoryMaxBytes":     {why: whole},
	"MetadataMemoryMaxBytes":   {why: whole},
	"BM25StorageMode":          {why: runs},
	"VectorStorageMode":        {why: runs},
	"DatabaseID":               {why: "decides which files belong to the database"},
	"MemoryPolicy":             {why: runs},
	"RequireInitialBuild":      {why: runs},
	"SearchCursorMaxPageSize":  {why: asked},
	"SearchResultCacheEntries": {why: asked},
	"SearchResultCacheTTL":     {why: asked},
}

var serviceSettings = map[string]setting{
	"SetFulltextProperties": {builds: sources, set: func(s *Service) { s.SetFulltextProperties([]string{"title"}) }},
	"SetFulltextLabels":     {builds: sources, set: func(s *Service) { s.SetFulltextLabels([]string{"Doc"}) }},
	"SetEmbeddingSpace":     {builds: sources, set: func(s *Service) { s.SetEmbeddingSpace("another") }},
	"SetIndexFlags":         {builds: sources, set: func(s *Service) { s.SetIndexFlags(false, true) }},
	"FixVectorDimensions":   {builds: sources, set: func(s *Service) { s.FixVectorDimensions() }},

	"ConfigureHNSWQuantization":            {why: encode},
	"ConfigureRelationshipEmbedding":       {why: "is in the hash of each saved relationship vector (relationshipSearch.source)"},
	"EnableRelationshipSearch":             {why: "what makes the vectors is named by SetRelationshipModel"},
	"SetRelationshipModel":                 {why: "is in the hash of each saved relationship vector (relationshipEntry.model)"},
	"SetRelationshipEmbedPolicy":           {why: "is in that hash"},
	"SetRelationshipEmbeddingAdmission":    {why: runs},
	"EnableClustering":                     {why: "the number of clusters is in the clusters' file (clusterGenerationSettings)"},
	"SetMinEmbeddingsForClustering":        {why: "says from which number on clusters are used"},
	"SetRelationshipFulltextProperties":    {why: stored},
	"SetEmbedTextOptions":                  {why: "places of chunks in the text are not saved"},
	"SetCompleteContinuationPolicy":        {why: asked},
	"SetContinuationRegistry":              {why: asked},
	"SetDefaultMinSimilarity":              {why: asked},
	"SetNodeDecayFilter":                   {why: asked},
	"SetReranker":                          {why: asked},
	"SetSearchResultCachePolicy":           {why: asked},
	"SetFulltextIndexPath":                 {why: "decides which files are read"},
	"SetVectorIndexPath":                   {why: "decides which files are read"},
	"SetHNSWIndexPath":                     {why: "decides which files are read"},
	"SetPersistenceEnabled":                {why: "decides whether files are read"},
	"SetGPUManager":                        {why: runs},
	"SetLazyWarming":                       {why: runs},
	"SetLocalizer":                         {why: runs},
	"SetLogger":                            {why: runs},
	"SetRefreshRetry":                      {why: runs},
	"SetRefreshRetryOwner":                 {why: runs},
	"SetRuntimeStrategyTransitionsEnabled": {why: runs},
}

// TestEverySettingIsClassified: whoever adds a setting to the package decides here
// whether a start may use files saved under another value.
func TestEverySettingIsClassified(t *testing.T) {
	found := map[string]map[string]bool{"environment": {}, "setter": {}, "option": {}}
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	variable, setter := regexp.MustCompile(`"(NORNICDB_[A-Z0-9_]+)"`), regexp.MustCompile(`(?m)^func \(s \*Service\) ((?:Set|Enable|Configure|Fix)\w*)\(`)
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		code, err := os.ReadFile(name)
		require.NoError(t, err)
		for _, m := range variable.FindAllSubmatch(code, -1) {
			found["environment"][string(m[1])] = true
		}
		for _, m := range setter.FindAllSubmatch(code, -1) {
			found["setter"][string(m[1])] = true
		}
	}
	options := reflect.TypeFor[ServiceOptions]()
	for i := range options.NumField() {
		found["option"][options.Field(i).Name] = true
	}
	for kind, classified := range map[string]map[string]setting{"environment": environmentSettings, "setter": serviceSettings, "option": optionSettings} {
		for name := range found[kind] {
			s, known := classified[name]
			require.True(t, known, "%s %s: say whether files saved under another value may be used", kind, name)
			require.NotEqual(t, s.builds == "", s.why == "", "%s %s: either it is built anew or there is a reason not to", kind, name)
		}
		for name := range classified {
			require.True(t, found[kind][name], "%s %s does not exist any more", kind, name)
		}
	}
}

// TestChangedSettingBuildsAnew: after each setting that shapes the saved files alone
// has changed, a start of the unchanged database builds what depends on it, and
// changed back it does so again.
func TestChangedSettingBuildsAnew(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "0")
	source := vectorCheckpointPhysicalSource(t)
	for _, id := range []string{"a", "b", "c"} {
		_, err := source.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha", "title": "bravo " + id}, ChunkEmbeddings: [][]float32{vectorOwnerAxis(0)}})
		require.NoError(t, err)
	}
	type start struct{ took, graphLoaded bool }
	run := func(t *testing.T, dir string, s setting) (did start) {
		options := DefaultServiceOptions("checkpoint")
		if s.options != nil {
			s.options(&options)
		}
		svc := NewService(source, vectorOwnerDims, &options)
		defer func() { require.NoError(t, svc.Close()) }()
		svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
		svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
		svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
		svc.SetPersistenceEnabled(true)
		if s.set != nil {
			s.set(svc)
		}
		var took, graphLoaded atomic.Bool
		svc.SetLogger(slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
			if strings.Contains(r.Message, "skipping node-iteration rebuild") {
				took.Store(true)
			}
			if strings.Contains(r.Message, "HNSW index loaded from disk") {
				graphLoaded.Store(true)
			}
			require.NotContains(t, r.Message, "comparing them with the stored nodes")
			return nil
		})))
		require.NoError(t, svc.BuildIndexes(t.Context()))
		svc.BeginShutdownSaving()
		return start{took.Load(), graphLoaded.Load()}
	}
	saved := t.TempDir()
	run(t, saved, setting{})
	require.Equal(t, start{true, true}, run(t, saved, setting{}), "without a change the files are taken as they are")
	check := func(kind, name string, s setting) {
		if s.builds == "" {
			return
		}
		t.Run(kind+" "+name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "files")
			require.NoError(t, os.CopyFS(dir, os.DirFS(saved)))
			want := start{took: s.builds == graph}
			changed := func() start {
				if s.value != "" {
					t.Setenv(name, s.value)
				}
				return run(t, dir, s)
			}
			require.Equal(t, want, changed(), "changed")
			if s.value != "" {
				require.NoError(t, os.Unsetenv(name)) // t.Setenv restores it at the end
			}
			require.Equal(t, want, run(t, dir, setting{}), "changed back")
			require.Equal(t, start{true, true}, run(t, dir, setting{}), "unchanged since")
		})
	}
	for name, s := range environmentSettings {
		check("environment", name, s)
	}
	for name, s := range serviceSettings {
		check("setter", name, s)
	}
	for name, s := range optionSettings {
		check("option", name, s)
	}
}

// TestListSettingReadsInOneWay: no two lists are written alike, whatever characters
// their names hold.
func TestListSettingReadsInOneWay(t *testing.T) {
	engine := newInstallHookEngine(t)
	seen := map[string][]string{}
	for _, names := range [][]string{nil, {"*"}, {"text", "title"}, {"title", "text"}, {"text,title"}, {"text;labels=Doc"}, {"text;enabled=false"}, {"text%2Ctitle"}, {"text=title"}, {"text title"}, {"text+title"}} {
		svc := ownVectorService(t, engine, 3)
		svc.SetFulltextProperties(names)
		written := svc.composeBM25BuildSettings()
		for other, list := range seen {
			require.False(t, bm25SettingsEquivalent(other, written, bm25V2FormatVersion), "%q and %q", list, names)
		}
		seen[written] = names
	}
}
