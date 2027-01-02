// Package main provides the NornicDB CLI entry point.
// Author: Codex, NOR-180 shell terminal-outcome diagnostics, 2026-10-27.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/bolt"
	"github.com/orneryd/nornicdb/pkg/buildinfo"
	"github.com/orneryd/nornicdb/pkg/cli"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/embed"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/errors/compose"
	"github.com/orneryd/nornicdb/pkg/gpu"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/pool"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/server"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txsession"
	"github.com/orneryd/nornicdb/ui"
	"github.com/spf13/cobra"
	"go.opentelemetry.io/otel"
)

func main() {
	// Route logs to stdout so container/system log collectors see them.
	log.SetOutput(os.Stdout)
	preferences, err := localization.ResolveProcessPreferences(localization.AutoLanguage)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
	localizer, err := localization.NewManager(preferences.Preferences, nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}

	root := cli.NewRoot("nornicdb", localizer, localization.NornicDBCLIRootShort(), localization.NornicDBCLIRootLong())
	root.SetContext(context.WithValue(context.Background(), commandLocalizerContextKey{}, &commandLocalization{manager: localizer}))
	registerServerCommands(root, localizer)
	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

type commandLocalizerContextKey struct{}

type commandLocalization struct {
	mu      sync.RWMutex
	manager *localization.Manager
}

type commandError struct {
	cmd     *cobra.Command
	manager *localization.Manager
	message localization.Message
	cause   error
}

func (e *commandError) Error() string {
	manager := e.manager
	if e.cmd != nil {
		manager = commandLocalizer(e.cmd)
	}
	return cli.Render(manager, e.message)
}
func (e *commandError) Unwrap() error { return e.cause }

func newCommandError(cmd *cobra.Command, message localization.Message, cause error) error {
	return &commandError{cmd: cmd, message: message, cause: cause}
}

func newCLIError(manager *localization.Manager, message localization.Message, cause error) error {
	return &commandError{manager: manager, message: message, cause: cause}
}

func commandLocalizer(cmd *cobra.Command) *localization.Manager {
	if cmd == nil {
		return nil
	}
	state, _ := cmd.Context().Value(commandLocalizerContextKey{}).(*commandLocalization)
	if state == nil {
		return nil
	}
	state.mu.RLock()
	defer state.mu.RUnlock()
	return state.manager
}

func setCommandLocalizer(cmd *cobra.Command, manager *localization.Manager) {
	if cmd == nil {
		return
	}
	state, _ := cmd.Context().Value(commandLocalizerContextKey{}).(*commandLocalization)
	if state == nil {
		state = &commandLocalization{}
		cmd.SetContext(context.WithValue(cmd.Context(), commandLocalizerContextKey{}, state))
	}
	state.mu.Lock()
	state.manager = manager
	state.mu.Unlock()
}

func commandPrintln(cmd *cobra.Command, message localization.Message) {
	cmd.Println(cli.Render(commandLocalizer(cmd), message))
}

func printRuntimeMemoryLimit(cmd *cobra.Command, memory config.MemoryConfig, resolution config.RuntimeLimitResolution) {
	if memory.RuntimeLimit <= 0 {
		commandPrintln(cmd, localization.NornicDBCLIMemoryUnlimited())
		return
	}
	switch {
	case resolution.Clamped:
		commandPrintln(cmd, localization.NornicDBCLIMemoryLimitClamped(config.FormatMemorySize(resolution.Configured), config.FormatMemorySize(resolution.Ceiling), config.FormatMemorySize(memory.RuntimeLimit)))
	case resolution.Derived && resolution.CgroupLimit > 0 && resolution.Ceiling == resolution.CgroupLimit:
		commandPrintln(cmd, localization.NornicDBCLIMemoryLimitFromCgroup(config.FormatMemorySize(memory.RuntimeLimit), config.FormatMemorySize(resolution.CgroupLimit), config.RuntimeLimitCgroupPercent))
	default:
		commandPrintln(cmd, localization.NornicDBCLIMemoryLimit(config.FormatMemorySize(memory.RuntimeLimit)))
	}
}

// registerServerCommands owns the server binary's commands. Root identity and
// localized rendering are shared with the admin binary through pkg/cli.
func registerServerCommands(rootCmd *cobra.Command, localizer *localization.Manager) {
	text := func(message localization.Message) string { return cli.Render(localizer, message) }

	// Global config flag (applies to all subcommands that load config).
	// This is the primary configuration mechanism for Docker/K8s where the config
	// is commonly mounted at a fixed path (e.g. /config/nornicdb.yaml).
	rootCmd.PersistentFlags().String("config", getEnvStr("NORNICDB_CONFIG", ""), text(localization.NornicDBCLIFlagConfig()))

	// Version command
	rootCmd.AddCommand(&cobra.Command{
		Use:   "version",
		Short: text(localization.NornicDBCLIVersionShort()),
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("NornicDB %s\n", buildinfo.DisplayVersion())
		},
	})

	// Serve command
	serveCmd := &cobra.Command{
		Use:   "serve",
		Short: text(localization.NornicDBCLIServeShort()),
		Long:  text(localization.NornicDBCLIServeLong()),
		RunE:  runServe,
	}
	serveCmd.Flags().Int("bolt-port", getEnvInt("NORNICDB_BOLT_PORT", 7687), text(localization.NornicDBCLIFlagBoltPort()))
	serveCmd.Flags().Int("http-port", getEnvInt("NORNICDB_HTTP_PORT", 7474), text(localization.NornicDBCLIFlagHTTPPort()))
	serveCmd.Flags().String("address", getEnvStr("NORNICDB_ADDRESS", "127.0.0.1"), text(localization.NornicDBCLIFlagAddress()))
	serveCmd.Flags().String("data-dir", getEnvStr("NORNICDB_DATA_DIR", "./data"), text(localization.NornicDBCLIFlagDataDir()))
	serveCmd.Flags().Bool("upgrade-storage", getEnvBool("NORNICDB_UPGRADE_STORAGE", false), text(localization.NornicDBCLIFlagUpgradeStorage()))
	serveCmd.Flags().String("embedding-provider", getEnvStr("NORNICDB_EMBEDDING_PROVIDER", "local"), text(localization.NornicDBCLIFlagEmbeddingProvider()))
	serveCmd.Flags().String("embedding-url", getEnvStr("NORNICDB_EMBEDDING_API_URL", "http://localhost:11434"), text(localization.NornicDBCLIFlagEmbeddingURL()))
	serveCmd.Flags().String("embedding-key", getEnvStr("NORNICDB_EMBEDDING_API_KEY", ""), text(localization.NornicDBCLIFlagEmbeddingKey()))
	serveCmd.Flags().String("embedding-mode", getEnvStr("NORNICDB_EMBEDDING_MODE", "text"), text(localization.NornicDBCLIFlagEmbeddingMode()))
	serveCmd.Flags().String("embedding-model", getEnvStr("NORNICDB_EMBEDDING_MODEL", "bge-m3"), text(localization.NornicDBCLIFlagEmbeddingModel()))
	serveCmd.Flags().Int("embedding-dim", getEnvInt("NORNICDB_EMBEDDING_DIMENSIONS", 1024), text(localization.NornicDBCLIFlagEmbeddingDimensions()))
	serveCmd.Flags().Int("embedding-cache", getEnvInt("NORNICDB_EMBEDDING_CACHE_SIZE", 10000), text(localization.NornicDBCLIFlagEmbeddingCache()))
	serveCmd.Flags().Int("embedding-gpu-layers", getEnvInt("NORNICDB_EMBEDDING_GPU_LAYERS", -1), text(localization.NornicDBCLIFlagEmbeddingGPULayers()))
	serveCmd.Flags().Bool("embedding-enabled", getEnvBool("NORNICDB_EMBEDDING_ENABLED", false), text(localization.NornicDBCLIFlagEmbeddingEnabled()))
	// Per-database search index master switches and warming triggers (global
	// defaults; per-DB overrides via /admin/databases/{name}/config always win).
	// Defaults reproduce today's behaviour: both indexes enabled, both built at startup.
	serveCmd.Flags().Bool("search-bm25-enabled", getEnvBool("NORNICDB_SEARCH_BM25_ENABLED", true), text(localization.NornicDBCLIFlagSearchBM25Enabled()))
	serveCmd.Flags().String("search-bm25-warming", getEnvStr("NORNICDB_SEARCH_BM25_WARMING", "startup"), text(localization.NornicDBCLIFlagSearchBM25Warming()))
	serveCmd.Flags().Bool("search-vector-enabled", getEnvBool("NORNICDB_SEARCH_VECTOR_ENABLED", true), text(localization.NornicDBCLIFlagSearchVectorEnabled()))
	serveCmd.Flags().String("search-vector-warming", getEnvStr("NORNICDB_SEARCH_VECTOR_WARMING", "startup"), text(localization.NornicDBCLIFlagSearchVectorWarming()))
	serveCmd.Flags().String("gpu-backend", getEnvStr("NORNICDB_GPU_BACKEND", ""), text(localization.NornicDBCLIFlagGPUBackend()))
	serveCmd.Flags().Bool("no-auth", false, text(localization.NornicDBCLIFlagNoAuth()))
	serveCmd.Flags().String("admin-password", "password", text(localization.NornicDBCLIFlagAdminPassword()))
	serveCmd.Flags().Bool("mcp-enabled", getEnvBool("NORNICDB_MCP_ENABLED", true), text(localization.NornicDBCLIFlagMCPEnabled()))
	// Parallel execution flags
	serveCmd.Flags().Bool("parallel", true, text(localization.NornicDBCLIFlagParallel()))
	serveCmd.Flags().Int("parallel-workers", 0, text(localization.NornicDBCLIFlagParallelWorkers()))
	serveCmd.Flags().Int("parallel-batch-size", 1000, text(localization.NornicDBCLIFlagParallelBatchSize()))
	// Memory management flags
	serveCmd.Flags().String("memory-limit", "", text(localization.NornicDBCLIFlagMemoryLimit()))
	serveCmd.Flags().String("go-memory-limit-bytes", "", text(localization.NornicDBCLIFlagGoMemoryLimit()))
	serveCmd.Flags().Int("gc-percent", 100, text(localization.NornicDBCLIFlagGCPercent()))
	serveCmd.Flags().Bool("pool-enabled", true, text(localization.NornicDBCLIFlagPoolEnabled()))
	serveCmd.Flags().Bool("low-memory", getEnvBool("NORNICDB_LOW_MEMORY", false), text(localization.NornicDBCLIFlagLowMemory()))
	serveCmd.Flags().Int("query-cache-size", 1000, text(localization.NornicDBCLIFlagQueryCacheSize()))
	serveCmd.Flags().Int64("query-cache-ttl", 300000, text(localization.NornicDBCLIFlagQueryCacheTTL()))
	// Logging flags
	serveCmd.Flags().Bool("log-queries", getEnvBool("NORNICDB_LOG_QUERIES", false), text(localization.NornicDBCLIFlagLogQueries()))
	serveCmd.Flags().Int("stdio-log-max-kb", getEnvInt("NORNICDB_STDIO_LOG_MAX_KB", 20480), text(localization.NornicDBCLIFlagStdioLogMaxKB()))
	serveCmd.Flags().Int("stdio-log-compact-seconds", getEnvInt("NORNICDB_STDIO_LOG_COMPACT_SECONDS", 3600), text(localization.NornicDBCLIFlagStdioLogCompactSeconds()))
	// Headless mode
	serveCmd.Flags().Bool("headless", getEnvBool("NORNICDB_HEADLESS", false), text(localization.NornicDBCLIFlagHeadless()))
	// Base path for reverse proxy deployment
	serveCmd.Flags().String("base-path", getEnvStr("NORNICDB_BASE_PATH", ""), text(localization.NornicDBCLIFlagBasePath()))

	// Replication / HA (pkg/replication). These map to NORNICDB_CLUSTER_* env vars.
	serveCmd.Flags().String("cluster-mode", getEnvStr("NORNICDB_CLUSTER_MODE", ""), text(localization.NornicDBCLIFlagClusterMode()))
	serveCmd.Flags().String("cluster-node-id", getEnvStr("NORNICDB_CLUSTER_NODE_ID", ""), text(localization.NornicDBCLIFlagClusterNodeID()))
	serveCmd.Flags().String("cluster-bind-addr", getEnvStr("NORNICDB_CLUSTER_BIND_ADDR", ""), text(localization.NornicDBCLIFlagClusterBindAddress()))
	serveCmd.Flags().String("cluster-advertise-addr", getEnvStr("NORNICDB_CLUSTER_ADVERTISE_ADDR", ""), text(localization.NornicDBCLIFlagClusterAdvertiseAddress()))
	serveCmd.Flags().String("cluster-data-dir", getEnvStr("NORNICDB_CLUSTER_DATA_DIR", ""), text(localization.NornicDBCLIFlagClusterDataDir()))

	// HA standby
	serveCmd.Flags().String("cluster-ha-role", getEnvStr("NORNICDB_CLUSTER_HA_ROLE", ""), text(localization.NornicDBCLIFlagClusterHARole()))
	serveCmd.Flags().String("cluster-ha-peer-addr", getEnvStr("NORNICDB_CLUSTER_HA_PEER_ADDR", ""), text(localization.NornicDBCLIFlagClusterHAPeerAddress()))

	// Raft
	serveCmd.Flags().Bool("cluster-raft-bootstrap", getEnvBool("NORNICDB_CLUSTER_RAFT_BOOTSTRAP", false), text(localization.NornicDBCLIFlagClusterRaftBootstrap()))
	serveCmd.Flags().String("cluster-raft-peers", getEnvStr("NORNICDB_CLUSTER_RAFT_PEERS", ""), text(localization.NornicDBCLIFlagClusterRaftPeers()))
	rootCmd.AddCommand(serveCmd)

	// Init command
	initCmd := &cobra.Command{
		Use:   "init",
		Short: text(localization.NornicDBCLIInitShort()),
		RunE:  runInit,
	}
	initCmd.Flags().String("data-dir", "./data", text(localization.NornicDBCLIFlagDataDir()))
	rootCmd.AddCommand(initCmd)

	// Shell command (interactive Cypher REPL)
	shellCmd := &cobra.Command{
		Use:   "shell",
		Short: text(localization.NornicDBCLIShellShort()),
		RunE:  runShell,
	}
	shellCmd.Flags().String("data-dir", getEnvStr("NORNICDB_DATA_DIR", "./data"), text(localization.NornicDBCLIFlagDataDir()))
	shellCmd.Flags().String("uri", "bolt://localhost:7687", text(localization.NornicDBCLIFlagURI()))
	rootCmd.AddCommand(shellCmd)

	// Decay command (manual decay operations)
	decayCmd := &cobra.Command{
		Use:   "decay",
		Short: text(localization.NornicDBCLIDecayShort()),
	}
	decaySuppressCmd := &cobra.Command{
		Use:   "suppress",
		Short: text(localization.NornicDBCLIDecaySuppressShort()),
		RunE:  runDecaySuppress,
	}
	decaySuppressCmd.Flags().String("data-dir", getEnvStr("NORNICDB_DATA_DIR", "./data"), text(localization.NornicDBCLIFlagDataDir()))
	decaySuppressCmd.Flags().Float64("threshold", 0.05, text(localization.NornicDBCLIFlagDecayThreshold()))
	decayCmd.AddCommand(decaySuppressCmd)

	decayStatsCmd := &cobra.Command{
		Use:   "stats",
		Short: text(localization.NornicDBCLIDecayStatsShort()),
		RunE:  runDecayStats,
	}
	decayStatsCmd.Flags().String("data-dir", getEnvStr("NORNICDB_DATA_DIR", "./data"), text(localization.NornicDBCLIFlagDataDir()))
	decayCmd.AddCommand(decayStatsCmd)
	rootCmd.AddCommand(decayCmd)
	rootCmd.AddCommand(newStemmerCommand(text))
	protectFlagDefaults(rootCmd)
}

// setCLIOverride stamps a single canonical NORNICDB_* key into
// cfg.CLIOverrides. Initializes the map lazily so non-CLI consumers
// (LoadFromEnv / LoadFromFile) don't have to remember to seed it.
//
// The CLI override layer is the highest-precedence source consulted by
// dbconfig.Resolve — an explicit boot-time CLI flag must trump any
// per-DB value stored in the dbconfig store, which in turn trumps the
// env/YAML-loaded global. See docs/operations/configuration.md for
// the full ladder.
func setCLIOverride(cfg *config.Config, key, value string) {
	if cfg.CLIOverrides == nil {
		cfg.CLIOverrides = make(map[string]string)
	}
	cfg.CLIOverrides[key] = value
}

// boolToCLIString renders a bool in the same shape the dbconfig store
// uses ("true"/"false"). The resolver's parseBoolFallback recognises
// both "true"/"false" and "1"/"0", so the literal here just needs to
// be unambiguous.
func boolToCLIString(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

// normalizeWarmingFlag mirrors the resolver's normalizeWarming: anything
// other than "lazy" (case-insensitive, trimmed) collapses to "startup".
// Centralised here so the CLI override path uses the same canonical
// values that dbconfig.Resolve produces.
func normalizeWarmingFlag(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "lazy":
		return "lazy"
	default:
		return "startup"
	}
}

func applyLowMemoryMode(cfg *config.Config) {
	cfg.Storage.Mode = "low"
	cfg.Database.BadgerNodeCacheMaxEntries = 1000
	cfg.Database.BadgerEdgeTypeCacheMaxTypes = 10
}

// applyServeEmbeddingOverrides overlays only explicitly supplied CLI flags.
// The loaded config already resolves environment variables, YAML and defaults;
// keeping it canonical also preserves YAML credentials when --embedding-key is omitted.
func applyServeEmbeddingOverrides(cmd *cobra.Command, cfg *config.Config) {
	if cmd.Flags().Changed("embedding-provider") {
		cfg.Memory.EmbeddingProvider, _ = cmd.Flags().GetString("embedding-provider")
	}
	if cmd.Flags().Changed("embedding-model") {
		cfg.Memory.EmbeddingModel, _ = cmd.Flags().GetString("embedding-model")
		cfg.EmbeddingExplicit.Model = true
	}
	if cmd.Flags().Changed("embedding-url") {
		cfg.Memory.EmbeddingAPIURL, _ = cmd.Flags().GetString("embedding-url")
		cfg.EmbeddingExplicit.APIURL = true
	}
	if cmd.Flags().Changed("embedding-key") {
		cfg.Memory.EmbeddingAPIKey, _ = cmd.Flags().GetString("embedding-key")
	}
	if cmd.Flags().Changed("embedding-mode") {
		cfg.Memory.EmbeddingMode, _ = cmd.Flags().GetString("embedding-mode")
		cfg.Memory.EmbeddingMode = strings.TrimSpace(cfg.Memory.EmbeddingMode)
	}
	if cmd.Flags().Changed("embedding-dim") {
		cfg.Memory.EmbeddingDimensions, _ = cmd.Flags().GetInt("embedding-dim")
		cfg.EmbeddingExplicit.Dimensions = true
	}
	if cmd.Flags().Changed("embedding-cache") {
		cfg.Memory.EmbeddingCacheSize, _ = cmd.Flags().GetInt("embedding-cache")
	}
	if cmd.Flags().Changed("embedding-gpu-layers") {
		cfg.Memory.EmbeddingGPULayers, _ = cmd.Flags().GetInt("embedding-gpu-layers")
	}
	if cmd.Flags().Changed("embedding-enabled") {
		cfg.Memory.EmbeddingEnabled, _ = cmd.Flags().GetBool("embedding-enabled")
	}
}

// The command constructor dependency remains the native DB owner. Tests may
// decorate its configuration and still execute the real Open/Close paths.
var openCommandDB = nornicdb.Open

func runServe(cmd *cobra.Command, args []string) error {
	return runServeWithMemoryResolver(cmd, args, (*config.MemoryConfig).ResolveRuntimeLimitChecked)
}

func runServeWithMemoryResolver(cmd *cobra.Command, args []string, resolveMemory func(*config.MemoryConfig) (config.RuntimeLimitResolution, error)) (runErr error) {
	// Flag parsing has already succeeded. A runtime or shutdown failure is
	// not a command-line usage error and should not print every serve flag.
	cmd.SilenceUsage = true
	owned := &serveLifetime{}
	var restoreTracerProvider func()
	defer func() {
		runErr = compose.Outcomes(runErr, owned.close())
		if restoreTracerProvider != nil {
			restoreTracerProvider()
		}
		if runErr == nil && owned.supervised {
			commandPrintln(cmd, localization.NornicDBCLIServerStopped())
		}
	}()
	boltPort, _ := cmd.Flags().GetInt("bolt-port")
	httpPort, _ := cmd.Flags().GetInt("http-port")
	address, _ := cmd.Flags().GetString("address")
	dataDir, _ := cmd.Flags().GetString("data-dir")
	upgradeStorage, _ := cmd.Flags().GetBool("upgrade-storage")
	gpuBackend, _ := cmd.Flags().GetString("gpu-backend")
	noAuth, _ := cmd.Flags().GetBool("no-auth")

	adminPasswordFlag, _ := cmd.Flags().GetString("admin-password")
	adminPasswordFlagChanged := cmd.Flags().Changed("admin-password")
	mcpEnabled, _ := cmd.Flags().GetBool("mcp-enabled")
	parallelEnabled, _ := cmd.Flags().GetBool("parallel")
	parallelWorkers, _ := cmd.Flags().GetInt("parallel-workers")
	parallelBatchSize, _ := cmd.Flags().GetInt("parallel-batch-size")
	// Memory management flags
	memoryLimit, _ := cmd.Flags().GetString("memory-limit")
	goMemoryLimit, _ := cmd.Flags().GetString("go-memory-limit-bytes")
	gcPercent, _ := cmd.Flags().GetInt("gc-percent")
	poolEnabled, _ := cmd.Flags().GetBool("pool-enabled")
	queryCacheSize, _ := cmd.Flags().GetInt("query-cache-size")
	queryCacheTTL, _ := cmd.Flags().GetInt64("query-cache-ttl")
	logQueries, _ := cmd.Flags().GetBool("log-queries")
	stdioLogMaxKB, _ := cmd.Flags().GetInt("stdio-log-max-kb")
	stdioLogCompactSeconds, _ := cmd.Flags().GetInt("stdio-log-compact-seconds")
	headless, _ := cmd.Flags().GetBool("headless")
	basePath, _ := cmd.Flags().GetString("base-path")

	// Apply cluster flags as env vars so pkg/replication (and nornicdb.Open) can pick them up.
	// This keeps the replication config source-of-truth in NORNICDB_CLUSTER_* while providing a CLI UX.
	setEnvIfChanged := func(flagName, envName, value string) {
		if cmd.Flags().Changed(flagName) && value != "" {
			_ = os.Setenv(envName, value)
		}
	}
	setEnvIfChangedBool := func(flagName, envName string, value bool) {
		if cmd.Flags().Changed(flagName) {
			_ = os.Setenv(envName, fmt.Sprintf("%t", value))
		}
	}

	setEnvIfChanged("gpu-backend", "NORNICDB_GPU_BACKEND", gpuBackend)

	clusterMode, _ := cmd.Flags().GetString("cluster-mode")
	clusterNodeID, _ := cmd.Flags().GetString("cluster-node-id")
	clusterBindAddr, _ := cmd.Flags().GetString("cluster-bind-addr")
	clusterAdvertiseAddr, _ := cmd.Flags().GetString("cluster-advertise-addr")
	clusterDataDir, _ := cmd.Flags().GetString("cluster-data-dir")
	clusterHARole, _ := cmd.Flags().GetString("cluster-ha-role")
	clusterHAPeerAddr, _ := cmd.Flags().GetString("cluster-ha-peer-addr")
	clusterRaftBootstrap, _ := cmd.Flags().GetBool("cluster-raft-bootstrap")
	clusterRaftPeers, _ := cmd.Flags().GetString("cluster-raft-peers")

	setEnvIfChanged("cluster-mode", "NORNICDB_CLUSTER_MODE", clusterMode)
	setEnvIfChanged("cluster-node-id", "NORNICDB_CLUSTER_NODE_ID", clusterNodeID)
	setEnvIfChanged("cluster-bind-addr", "NORNICDB_CLUSTER_BIND_ADDR", clusterBindAddr)
	setEnvIfChanged("cluster-advertise-addr", "NORNICDB_CLUSTER_ADVERTISE_ADDR", clusterAdvertiseAddr)
	setEnvIfChanged("cluster-data-dir", "NORNICDB_CLUSTER_DATA_DIR", clusterDataDir)
	setEnvIfChanged("cluster-ha-role", "NORNICDB_CLUSTER_HA_ROLE", clusterHARole)
	setEnvIfChanged("cluster-ha-peer-addr", "NORNICDB_CLUSTER_HA_PEER_ADDR", clusterHAPeerAddr)
	setEnvIfChangedBool("cluster-raft-bootstrap", "NORNICDB_CLUSTER_RAFT_BOOTSTRAP", clusterRaftBootstrap)
	setEnvIfChanged("cluster-raft-peers", "NORNICDB_CLUSTER_RAFT_PEERS", clusterRaftPeers)

	if stdioLogCompactSeconds < 0 {
		cause := fmt.Errorf("stdio-log-compact-seconds must be >= 0")
		return newCommandError(cmd, localization.NornicDBCLIInvalidStdioInterval(stdioLogCompactSeconds), cause)
	}
	owned.stopCompactor = startStdioLogCompactor(stdioLogMaxKB, time.Duration(stdioLogCompactSeconds)*time.Second)

	// Apply memory configuration FIRST (before heavy allocations)
	// First, try to load from config file, then fall back to environment variables
	explicitConfigPath, _ := cmd.Flags().GetString("config") // persistent
	configPath := strings.TrimSpace(explicitConfigPath)
	if configPath == "" {
		configPath = config.FindConfigFile()
	}
	cfg, loadedConfigFile, configStatus, err := loadServeConfig(configPath)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIConfigLoadFailed(configPath, err), err)
	}
	cfg.Observability.ApplyEnv()
	// CLI flags override the loaded environment/YAML/default configuration only
	// when explicitly given; otherwise the canonical loader owns the value.
	if cmd.Flags().Changed("data-dir") {
		cfg.Database.DataDir = dataDir
	} else {
		dataDir = cfg.Database.DataDir
	}
	if cmd.Flags().Changed("bolt-port") {
		cfg.Server.BoltPort = boltPort
	} else {
		boltPort = cfg.Server.BoltPort
	}
	if cmd.Flags().Changed("http-port") {
		cfg.Server.HTTPPort = httpPort
	} else {
		httpPort = cfg.Server.HTTPPort
	}
	processPreferences, err := localization.ResolveProcessPreferences(cfg.Localization.Language)
	if err != nil {
		return fmt.Errorf("resolve localization preferences: %w", err)
	}
	localizer, err := localization.NewManager(processPreferences.Preferences, nil)
	if err != nil {
		return fmt.Errorf("initialize localization: %w", err)
	}
	setCommandLocalizer(cmd, localizer)
	commandPrintln(cmd, configStatus)

	httpAddress, boltAddress := resolveBindAddresses(cmd, cfg, address, loadedConfigFile)
	cfg.Server.HTTPAddress = httpAddress
	cfg.Server.BoltAddress = boltAddress
	applyServeSecurityOverrides(cfg, noAuth, adminPasswordFlag, adminPasswordFlagChanged)
	if err := config.ValidateSecurityConfiguration(cfg); err != nil {
		return err
	}
	if oauth := auth.GetOAuthConfig(); oauth != nil && oauth.Issuer != "" {
		if err := security.ValidateURL(oauth.Issuer, security.URLPolicy{SchemePolicy: security.URLAbsoluteScheme, MaxLength: -1, HostPolicy: security.URLAnyHost, RejectCredentials: true}); err != nil {
			return fmt.Errorf("invalid OAuth issuer: %w", err)
		}
	}

	// Explicit CLI flags override the loaded env/YAML/default configuration.
	applyServeEmbeddingOverrides(cmd, cfg)
	applyEmbeddingProviderDefaults(cfg)
	embeddingProvider := cfg.Memory.EmbeddingProvider
	embeddingModel := cfg.Memory.EmbeddingModel
	embeddingURL := cfg.Memory.EmbeddingAPIURL
	embeddingDim := cfg.Memory.EmbeddingDimensions
	embeddingGPULayers := cfg.Memory.EmbeddingGPULayers
	// Per-DB search index master switches.
	//
	// CLI flags here serve two purposes:
	//   1. Update cfg.Memory.Search* so the global default reflects
	//      the operator's choice (lower-precedence sources like YAML
	//      and env-loaded values are already in cfg by this point;
	//      the assignment here is the "CLI > env > YAML" overlay).
	//   2. Stamp cfg.CLIOverrides with the canonical NORNICDB_* key.
	//      dbconfig.Resolve treats CLIOverrides as the highest
	//      precedence source — strictly above per-DB store entries —
	//      so an operator's `--search-*=false` at boot acts as a
	//      kill switch even if a tenant has set per-DB values.
	//
	// Keys parallel the dbconfig store's NORNICDB_* namespace so
	// the resolver consults a single override map regardless of who
	// produced the value.
	if cmd.Flags().Changed("search-bm25-enabled") {
		v, _ := cmd.Flags().GetBool("search-bm25-enabled")
		cfg.Memory.SearchBM25Enabled = v
		setCLIOverride(cfg, "NORNICDB_SEARCH_BM25_ENABLED", boolToCLIString(v))
	}
	if cmd.Flags().Changed("search-bm25-warming") {
		v, _ := cmd.Flags().GetString("search-bm25-warming")
		warming := normalizeWarmingFlag(v)
		cfg.Memory.SearchBM25Warming = warming
		setCLIOverride(cfg, "NORNICDB_SEARCH_BM25_WARMING", warming)
	}
	if cmd.Flags().Changed("search-vector-enabled") {
		v, _ := cmd.Flags().GetBool("search-vector-enabled")
		cfg.Memory.SearchVectorEnabled = v
		setCLIOverride(cfg, "NORNICDB_SEARCH_VECTOR_ENABLED", boolToCLIString(v))
	}
	if cmd.Flags().Changed("search-vector-warming") {
		v, _ := cmd.Flags().GetString("search-vector-warming")
		warming := normalizeWarmingFlag(v)
		cfg.Memory.SearchVectorWarming = warming
		setCLIOverride(cfg, "NORNICDB_SEARCH_VECTOR_WARMING", warming)
	}

	// Override with CLI flags if provided
	// TODO: Migrate users of the legacy MiB --memory-limit flag to byte integers.
	choice, runtimeErr := config.ResolveRuntimeLimitAliases(memoryLimit, goMemoryLimit)
	if errors.Is(runtimeErr, config.ErrRuntimeLimitAliasConflict) {
		return newCommandError(cmd, localization.NornicDBCLIGoMemoryLimitConflict(), runtimeErr)
	}
	if memoryLimit != "" {
		cmd.PrintErrln(cli.Render(commandLocalizer(cmd), localization.NornicDBCLIGoMemoryLimitDeprecated()))
	}
	if choice.Raw != "" || runtimeErr != nil {
		if runtimeErr != nil {
			if goMemoryLimit != "" {
				return newCommandError(cmd, localization.NornicDBCLIInvalidGoMemoryLimit(goMemoryLimit, runtimeErr), runtimeErr)
			}
			return newCommandError(cmd, localization.NornicDBCLIInvalidMemoryLimit(memoryLimit, runtimeErr), runtimeErr)
		}
		cfg.Memory.RuntimeLimitStr = choice.Raw
		cfg.Memory.RuntimeLimit = choice.Bytes
	}
	if cmd.Flags().Changed("gc-percent") {
		cfg.Memory.GCPercent = gcPercent
	}
	if cmd.Flags().Changed("pool-enabled") {
		cfg.Memory.PoolEnabled = poolEnabled
	}
	if cmd.Flags().Changed("query-cache-size") {
		cfg.Memory.QueryCacheEnabled = queryCacheSize > 0
		cfg.Memory.QueryCacheSize = queryCacheSize
	}
	if cmd.Flags().Changed("query-cache-ttl") && queryCacheTTL > 0 {
		cfg.Memory.QueryCacheTTL = time.Duration(queryCacheTTL) * time.Millisecond
	}
	// A soft limit above the detected cgroup or physical RAM protects nothing:
	// derive it from the tighter ceiling, or clamp it to that.
	memoryResolution, err := resolveMemory(&cfg.Memory)
	if err != nil {
		return fmt.Errorf("resolve server memory limit: %w", err)
	}
	cfg.Memory.ApplyRuntimeMemory()

	// Configure object pooling
	pool.Configure(pool.PoolConfig{
		Enabled: cfg.Memory.PoolEnabled,
		MaxSize: cfg.Memory.PoolMaxSize,
	})

	commandPrintln(cmd, localization.NornicDBCLIStarting(buildinfo.DisplayVersion()))
	commandPrintln(cmd, localization.NornicDBCLIDataDirectory(dataDir))
	if cfg.Server.BoltEnabled {
		commandPrintln(cmd, localization.NornicDBCLIBoltEndpoint(boltPort))
	}
	commandPrintln(cmd, localization.NornicDBCLIHTTPEndpoint(httpPort))
	if cfg.Memory.EmbeddingEnabled {
		commandPrintln(cmd, localization.NornicDBCLIEmbeddingsEnabled(embeddingProvider, embeddingModel, embeddingDim))
	} else {
		commandPrintln(cmd, localization.NornicDBCLIEmbeddingsDisabled())
	}
	if embeddingProvider == "local" {
		modelsDir := cfg.Memory.ModelsDir
		if modelsDir == "" {
			modelsDir = "/data/models"
		}
		gpuMode := "auto"
		if embeddingGPULayers == 0 {
			gpuMode = "CPU only"
		} else if embeddingGPULayers > 0 {
			gpuMode = fmt.Sprintf("%d layers", embeddingGPULayers)
		}
		commandPrintln(cmd, localization.NornicDBCLIEmbeddingLocal(modelsDir, embeddingModel, embeddingDim, gpuMode))
	} else {
		commandPrintln(cmd, localization.NornicDBCLIEmbeddingURL(observability.RedactURL(embeddingURL)))
		commandPrintln(cmd, localization.NornicDBCLIEmbeddingModel(embeddingModel, embeddingDim))
	}
	if parallelEnabled {
		workers := parallelWorkers
		if workers == 0 {
			workers = runtime.NumCPU()
		}
		commandPrintln(cmd, localization.NornicDBCLIParallelEnabled(workers, parallelBatchSize))
	} else {
		commandPrintln(cmd, localization.NornicDBCLIParallelDisabled())
	}
	// Memory management info
	printRuntimeMemoryLimit(cmd, cfg.Memory, memoryResolution)
	if cfg.Memory.GCPercent != 100 {
		commandPrintln(cmd, localization.NornicDBCLIGCPercent(cfg.Memory.GCPercent))
	}
	if cfg.Memory.PoolEnabled {
		commandPrintln(cmd, localization.NornicDBCLIObjectPooling())
	}
	if cfg.Memory.QueryCacheEnabled {
		commandPrintln(cmd, localization.NornicDBCLIQueryCache(cfg.Memory.QueryCacheSize, cfg.Memory.QueryCacheTTL))
	}
	cmd.Println()

	// Create data directory
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return newCommandError(cmd, localization.NornicDBCLICreateDataDirectoryFailed(err), err)
	}

	// Configure database. cfg is the canonical config snapshot built by
	// LoadFromEnv / LoadFromFile + the CLI override block above. Past
	// versions of this code copied a hand-picked subset of fields into
	// a fresh DefaultConfig() — that pattern silently dropped any new
	// field unless someone remembered to add a copy line (lab incident
	// 80719f25 hit exactly this with the Search* flags). Pass cfg
	// directly: any field that lives on Config now flows through.
	dbConfig := cfg
	dbConfig.Server.BoltPort = boltPort
	dbConfig.Server.HTTPPort = httpPort
	dbConfig.Database.AllowStorageUpgrade = upgradeStorage

	// Memory mode flag is CLI-only (no Config field today). Apply it
	// before Open so cache sizing is correct.
	lowMemory, _ := cmd.Flags().GetBool("low-memory")
	if lowMemory {
		applyLowMemoryMode(dbConfig)
	}

	// pkg/server installs the per-DB search-flags resolver after Open
	// returns. Tell Open to hold the warmup gate until then — server.New
	// releases it via db.MarkSearchWarmupReady once SetDbSearchFlagsResolver
	// has run. Without this, the warmup goroutine could race past resolver
	// installation and warm the default DB with global fallbacks instead of
	// the operator's per-DB overrides.
	dbConfig.DeferSearchWarmup = true

	// Phase 2 D-08 reordering: build the production *slog.Logger BEFORE
	// nornicdb.Open so storage (BadgerEngine, WAL, AsyncEngine) emits
	// through the structured handler stack from the very first line. The
	// logger flows into Open via dbConfig.Logger; storage ctors install
	// discard fallbacks if it is nil per D-01a.
	earlyLoggerInfo := observability.ServiceInfo{
		Name:    "nornicdb",
		Version: buildinfo.Version(),
		NodeID:  clusterNodeID,
	}
	earlyLogger, earlyWriterRef, earlyLogErr := observability.NewLogger(observability.LoggerConfig{
		Level:  cfg.Logging.Level,
		Format: cfg.Logging.Format,
		Output: cfg.Logging.Output,
	}, earlyLoggerInfo)
	if file, opened := earlyWriterRef.(*os.File); opened && file != os.Stdout && file != os.Stderr {
		owned.writer = file
	}
	if earlyLogErr != nil {
		fmt.Fprintln(os.Stderr, "WARN logger init: ", earlyLogErr)
	}
	localizer, err = localization.NewManager(processPreferences.Preferences, earlyLogger)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLILocalizationInitFailed(err), err)
	}
	setCommandLocalizer(cmd, localizer)
	localization.LogProcessFallback(earlyLogger, processPreferences, localizer.Match(processPreferences.Preferences...))
	// Phase 2 D-01 storage threading: assign the slog logger into nornicdb.Config
	// so storage ctors (BadgerEngine, AsyncEngine, WAL) inherit it through
	// the field-literal threading inside nornicdb.Open (BadgerOptions{Logger: ...},
	// AsyncEngineConfig{Logger: ...}, WALConfig.SlogLogger).
	dbConfig.Logger = earlyLogger
	dbConfig.Localizer = localizer
	// earlyWriterRef is reused below by observability.New so the same
	// underlying io.Writer flushes during Provider.Shutdown (D-09a).

	// Open the audit trail before the storage, so a path that cannot be written
	// ends the start at once and not after a large store has been opened, and
	// before authentication bootstrap, so account creation and the first login
	// have the same durable event sink as later requests.
	auditLogger, err := newServeAuditLogger(cfg, earlyLogger)
	if err != nil {
		return fmt.Errorf("open audit log: %w", err)
	}
	owned.audit = auditLogger

	// Open database
	commandPrintln(cmd, localization.NornicDBCLIOpeningDatabase())
	db, err := openCommandDB(dataDir, dbConfig)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIOpenDatabaseFailed(err), err)
	}
	owned.db = db

	// Initialize GPU acceleration (Metal on macOS, auto-detect otherwise)
	commandPrintln(cmd, localization.NornicDBCLIInitializingGPU())
	gpuConfig := gpuConfigForBackend(gpuBackend)

	gpuManager, gpuErr := gpu.NewManager(gpuConfig)
	if gpuErr != nil {
		commandPrintln(cmd, localization.NornicDBCLIGPUUnavailable(gpuErr))
	} else if gpuManager.IsEnabled() {
		device := gpuManager.Device()
		db.SetGPUManager(gpuManager)
		commandPrintln(cmd, localization.NornicDBCLIGPUEnabled(device.Name, string(device.Backend), device.MemoryMB))
	} else {
		// Check if GPU hardware is present but CUDA not compiled in
		device := gpuManager.Device()
		if device != nil && device.MemoryMB > 0 {
			commandPrintln(cmd, localization.NornicDBCLIGPUDetectedNoCUDA(device.Name, device.MemoryMB))
			commandPrintln(cmd, localization.NornicDBCLIBuildCUDA())
		} else {
			commandPrintln(cmd, localization.NornicDBCLIGPUDisabled())
		}
	}

	// Use system namespace storage directly for auth bootstrap.
	// Server.New() initializes the shared DatabaseManager once for runtime usage.
	storageEngine := db.GetBaseStorageForManager()
	systemStorage := storage.NewNamespacedEngine(storageEngine, "system")

	// Setup authentication
	var authenticator *auth.Authenticator
	authEnabled := serveAuthEnabled(cfg, noAuth)
	if authEnabled {
		commandPrintln(cmd, localization.NornicDBCLISettingUpAuth())
		authConfig := auth.DefaultAuthConfig()
		// Enforce the configured password, lockout, and absolute session limits
		// on the authenticator that serves native HTTP and Bolt logins.
		authConfig.MinPasswordLength = cfg.Auth.MinPasswordLength
		authConfig.MaxFailedLogins = cfg.Compliance.MaxFailedLogins
		authConfig.LockoutDuration = cfg.Compliance.LockoutDuration
		authConfig.TokenExpiry = cfg.Auth.TokenExpiry
		if timeout := cfg.Compliance.SessionTimeout; timeout > 0 &&
			(authConfig.TokenExpiry <= 0 || timeout < authConfig.TokenExpiry) {
			authConfig.TokenExpiry = timeout
		}
		authConfig.AccountJWTMinRSABits = cfg.Auth.AccountJWTMinRSABits
		authConfig.AccountJWTDenyRSA = cfg.Auth.AccountJWTDenyRSA
		authConfig.WebAuthnOrigin = strings.TrimSpace(os.Getenv("NORNICDB_AUTH_WEBAUTHN_ORIGIN"))
		// Use JWT secret from config (auto-generated if not set)
		if cfg.Auth.JWTSecret != "" {
			authConfig.JWTSecret = []byte(cfg.Auth.JWTSecret)
			commandPrintln(cmd, localization.NornicDBCLIConfiguredJWT(len(cfg.Auth.JWTSecret)))
		} else {
			// Fallback to a generated secret (will change on restart!)
			authConfig.JWTSecret = []byte(rand.Text() + rand.Text())
			commandPrintln(cmd, localization.NornicDBCLINoJWT())
		}

		// Use configured default admin username (from env/config, default: "admin")
		if cfg.Auth.InitialUsername != "" {
			authConfig.DefaultAdminUsername = cfg.Auth.InitialUsername
		}

		var authErr error
		authenticator, authErr = auth.NewAuthenticator(authConfig, systemStorage)
		if authErr != nil {
			return newCommandError(cmd, localization.NornicDBCLICreateAuthenticatorFailed(authErr), authErr)
		}
		attachServeAuthAudit(authenticator, auditLogger)

		// Create admin user with configured credentials (fallback from auth defaults).
		adminUsername := authConfig.DefaultAdminUsername
		if adminUsername == "" {
			adminUsername = auth.DefaultAuthConfig().DefaultAdminUsername
		}
		adminPassword := cfg.Auth.InitialPassword
		if adminPassword == "" {
			adminPassword = adminPasswordFlag
		}
		// Preserve explicit CLI override when intentionally provided.
		if adminPasswordFlagChanged && adminPasswordFlag != "" {
			adminPassword = adminPasswordFlag
		}
		// Bootstrap runs under the command's own lifecycle, not a later HTTP request.
		_, err := authenticator.CreateUser(cmd.Context(), adminUsername, adminPassword, []auth.Role{auth.RoleAdmin})
		switch {
		case err == nil:
			commandPrintln(cmd, localization.NornicDBCLIAdminCreated(adminUsername))
			if usesDefaultAdminPassword(cfg) {
				commandPrintln(cmd, localization.NornicDBCLIDefaultPasswordWarning())
			}
		case errors.Is(err, auth.ErrUserExists):
			// An existing admin account is the expected steady state on restart:
			// keep the established nonfatal wording and continue startup.
			commandPrintln(cmd, localization.NornicDBCLIAdminSetupFailed())
		default:
			// Any other bootstrap failure (cancellation, rejected credential, failed
			// persistence) is reported with its own cause instead of starting a
			// server that has no intended admin account.
			return newCommandError(cmd, localization.NornicDBCLICreateAuthenticatorFailed(err), err)
		}
	}
	// Note: Auth status logged at server startup

	// Phase 2 D-08: the production *slog.Logger was built BEFORE nornicdb.Open
	// above so storage, WAL, and AsyncEngine emit through the structured
	// handler stack from the very first line. The same logger + writerRef +
	// loggerInfo are reused for observability.New below — single source of
	// truth for the entire process lifetime.
	loggerInfo := earlyLoggerInfo
	logger := earlyLogger
	writerRef := earlyWriterRef

	// Phase 2 D-01 + D-04c: thread the structured logger and the slow-query
	// threshold from cfg.Logging into the primary cypher executor so the
	// LOG-07 slow-query record schema fires on the production code path.
	if exec := db.GetCypherExecutor(); exec != nil {
		exec.SetLogger(logger)
		exec.SetSlowQueryThreshold(cfg.Logging.SlowQueryThreshold)
	}

	// Create and start HTTP server
	serverConfig := server.DefaultConfig()
	serverConfig.ProcessConfig = cfg
	applyHTTPTransportConfig(serverConfig, cfg, httpPort, cmd.Flags().Changed("http-port"))
	httpPort = serverConfig.Port
	serverConfig.BoltPort = boltPort
	serverConfig.BoltEnabled = cfg.Server.BoltEnabled
	serverConfig.Address = httpAddress
	// MCP server configuration
	serverConfig.MCPEnabled = mcpEnabled
	// Pass embedding settings to server (from loaded config)
	serverConfig.EmbeddingEnabled = cfg.Memory.EmbeddingEnabled
	serverConfig.EmbeddingProvider = cfg.Memory.EmbeddingProvider
	serverConfig.EmbeddingAPIURL = cfg.Memory.EmbeddingAPIURL
	serverConfig.EmbeddingAPIKey = cfg.Memory.EmbeddingAPIKey
	serverConfig.EmbeddingMode = cfg.Memory.EmbeddingMode
	serverConfig.EmbeddingModel = cfg.Memory.EmbeddingModel
	serverConfig.EmbeddingDimensions = cfg.Memory.EmbeddingDimensions
	serverConfig.EmbeddingCacheSize = cfg.Memory.EmbeddingCacheSize
	serverConfig.EmbeddingGPULayers = cfg.Memory.EmbeddingGPULayers
	serverConfig.ModelsDir = cfg.Memory.ModelsDir
	serverConfig.EmbeddingCtxType = cfg.Memory.EmbeddingCtxType
	serverConfig.EmbeddingPoolingType = cfg.Memory.EmbeddingPoolingType
	serverConfig.EmbeddingAttentionType = cfg.Memory.EmbeddingAttentionType
	serverConfig.EmbeddingFlashAttn = cfg.Memory.EmbeddingFlashAttn
	serverConfig.EmbeddingLazyMode = cfg.Memory.EmbeddingLazyMode
	serverConfig.Headless = headless
	serverConfig.BasePath = basePath
	serverConfig.Features = &cfg.Features // Pass features loaded from YAML config
	// Pass plugin directories from loaded config
	serverConfig.PluginsDir = cfg.Server.PluginsDir
	serverConfig.HeimdallPluginsDir = cfg.Server.HeimdallPluginsDir
	serverConfig.StemmerPluginsDir = cfg.Server.StemmerPluginsDir
	// CORS configuration from loaded config
	serverConfig.EnableCORS = cfg.Server.EnableCORS
	serverConfig.CORSOrigins = cfg.Server.CORSOrigins
	// Phase 2 D-01: thread the observability *slog.Logger into the server
	// Config so all pkg/server log emission flows through the production
	// 4-layer handler stack (recovering → mandatory → redactor → JSON).
	// Uses the `logger` built above (same value Provider.Logger() returns
	// later, since obs.New stores this reference). nil-safe: pkg/server.New
	// installs a discard fallback if Logger is nil.
	serverConfig.Logger = logger
	serverConfig.Localizer = localizer

	// Phase 2 D-04d: thread the canonical pkg/config.LoggingConfig snapshot
	// into the server. SlowQueryThreshold + SlowQueryLogFile readers in
	// pkg/server now go through s.config.Logging.* exclusively.
	serverConfig.Logging = cfg.Logging

	// Enable embedded UI from the ui package (unless headless mode)
	if !headless {
		server.SetUIAssets(ui.Assets)
	}

	// Pass the yaml-declared `databases:` map through Config so server.New
	// seeds dbconfig.Store during construction. Threading via Config (rather
	// than a post-construction setter) is load-bearing: New() opens the
	// system database and runs LoadWithYAMLDefaults before returning, so the
	// overrides MUST be visible to the constructor.
	if cfg != nil && len(cfg.PerDBOverrides) > 0 {
		serverConfig.PerDBYAMLOverrides = cfg.PerDBOverrides
	}

	httpServer, err := server.New(db, authenticator, serverConfig)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLICreateServerFailed(err), err)
	}
	owned.http = httpServer
	httpServer.SetAuditLogger(auditLogger)
	// The command return-frame owns construction until the supervisor starts.
	var boltServer *bolt.Server
	var boltLifetime *lifecycle.WorkLifetime

	// HTTP server START is deferred until AFTER observability.New runs
	// below — Plan 04-02 D-02c init-order chokepoint. The Plan 04-02
	// instrumentedMux wrapper consults s.httpMetrics at Handler-mount
	// time inside Start(); we must therefore inject the bag (via
	// SetHTTPMetrics) AFTER obs.Registry() exists. The two-phase
	// bootstrap (Phase 2 D-08) keeps server.New BEFORE obs so the same
	// *slog.Logger reference threads through both — only Start() moves.

	// Create and start Bolt server for Neo4j driver compatibility.
	// Plan 02-05 D-01: Logger flows in via Config.Logger so Bolt records
	// share the assembled handler stack (recovering -> mandatory -> redact
	// -> json) and Bolt HELLO "credentials" are auto-redacted (D-03a).
	boltConfig := bolt.DefaultConfig()
	boltLifetime = &lifecycle.WorkLifetime{}
	owned.boltLifetime = boltLifetime
	boltConfig.Lifetime = boltLifetime
	boltConfig.Host = boltAddress
	boltConfig.Port = boltPort
	boltConfig.LogQueries = resolveBoltQueryLogging(cmd, cfg, logQueries)
	boltConfig.AuditLogger = auditLogger
	applyBoltListenerConfig(boltConfig, cfg)
	// `logger` is the same *slog.Logger reference Provider.Logger() returns
	// (built BEFORE observability.New per D-08's two-phase bootstrap), so
	// records emitted by the Bolt server flow through the production
	// 4-layer recovering -> mandatory -> redact -> json handler stack.
	boltConfig.Logger = logger
	boltConfig.Localizer = localizer
	if !noAuth && authenticator != nil {
		boltAuth := bolt.NewAuthenticatorAdapter(authenticator)
		boltAuth.SetGetEffectivePermissions(httpServer.GetEffectivePermissions)
		boltConfig.SetRequestAuthenticator(boltAuth)
		boltConfig.RequireAuth = true
	}

	// Bolt-over-WebSocket + TLS plumbing. Each setting flows through
	// the precedence ladder (CLI > env > YAML > defaults) via cfg.Server,
	// then lands here as plain Go values. Cert+key paths construct a
	// *tls.Config with cert rotation; mTLS is opt-in via ClientCAFile.
	if cfg.Server.BoltTLSEnabled && cfg.Server.BoltTLSCert != "" && cfg.Server.BoltTLSKey != "" {
		mode, err := bolt.ParseClientAuthMode(cfg.Server.BoltTLSClientAuthMode)
		if err != nil {
			return newCommandError(cmd, localization.NornicDBCLIBoltTLSClientAuthFailed(err), err)
		}
		var tlsCfg *tls.Config
		if cfg.Server.BoltTLSClientCAFile != "" {
			tlsCfg, err = bolt.LoadTLSConfigForLifetime(
				boltConfig.Lifetime,
				cfg.Server.BoltTLSCert,
				cfg.Server.BoltTLSKey,
				cfg.Server.BoltTLSClientCAFile,
				mode,
			)
		} else {
			tlsCfg, err = bolt.LoadTLSConfigForLifetime(boltConfig.Lifetime, cfg.Server.BoltTLSCert, cfg.Server.BoltTLSKey, "", bolt.ClientAuthNone)
		}
		if err != nil {
			return newCommandError(cmd, localization.NornicDBCLIBoltTLSLoadFailed(err), err)
		}
		if err := cfg.Server.TLSPolicy.ApplyToRotatingServer(tlsCfg); err != nil {
			return newCommandError(cmd, localization.NornicDBCLIBoltTLSLoadFailed(err), err)
		}
		boltConfig.TLSConfig = tlsCfg
		if cfg.Server.TLSPolicy.Active() {
			boltConfig.RequireTLS = true
		}
	}
	// Discovery body is derived from auth.OAuthConfig at startup. The
	// Bolt server pre-encodes the response and refreshes the Date header
	// once per second.
	boltConfig.OAuthConfig = auth.GetOAuthConfig()

	// Create query executor adapter (fallback for single-DB mode) and bind Bolt
	// to the same database manager used by HTTP so multi-db/composite/fabric
	// semantics are identical across protocols.
	queryExecutor := NewDBQueryExecutor(db)
	queryExecutor.localizer = localizer
	// Bolt's database-scoped executors come from the HTTP server's canonical
	// per-database factory, so both protocols share one configuration
	// (query-result cache policy, statement-cache owner, settings, logger,
	// search and mutation wiring). Wired before the server is created: the
	// callback runs once per executor construction, never per query.
	boltConfig.DatabaseExecutorOptions = httpServer.DatabaseScopedExecutorOptions
	boltServer = bolt.NewWithDatabaseManager(boltConfig, queryExecutor, httpServer.GetDatabaseManager())
	owned.bolt = boltServer
	boltServer.SetMemoryPolicy(db.MemoryPolicy())
	httpServer.SetConnectionLister(boltServer.ConnectionListings)
	connectionTracker := multidb.NewConnectionTracker()
	boltServer.SetDatabaseConnectionAdmission(httpServer.GetDatabaseManager().ResolveConnectionLimitOwner, func(databaseName string) error {
		return connectionTracker.TryIncrementConnection(httpServer.GetDatabaseManager(), databaseName)
	}, connectionTracker.DecrementConnection)
	// Wire per-database access from HTTP server so Bolt enforces same policy (allowlist + principal roles)
	boltServer.SetDatabaseAccessModeResolver(httpServer.GetDatabaseAccessModeForRoles)
	// Wire per-DB read/write for mutation checks (Phase 4)
	boltServer.SetResolvedAccessResolver(httpServer.GetResolvedAccessForRoles)
	// EXECUTE BOOSTED PROCEDURE grants, as the HTTP server applies them.
	boltServer.SetProcedureGrantResolver(httpServer.ProcedureGrantChecker)
	// A database created over Bolt opens to its creator's roles, as over HTTP.
	boltServer.SetDatabaseCreatedHandler(httpServer.DatabaseCreated)
	boltServer.SetFineGrainedAdmission(httpServer.FineGrainedAdmission())

	// Phase 1 OBS-07/OBS-08: lifecycle.Run is the canonical supervisor.
	// The previous channel-based pattern (signal.Notify + sequential
	// shutdown with workers stopped FIRST) is replaced because it
	// violated OBS-08's mandated drain order. lifecycle.Run encodes the
	// reverse-order drain as a function of the registration order below.
	//
	// 1. Logger, loggerInfo, and writerRef were built earlier (BEFORE
	//    server.New) per Phase 2 D-08's two-phase bootstrap so the same
	//    *slog.Logger flows into pkg/server's Config.Logger and into
	//    observability.New below. The 4-layer handler stack
	//    (recovering → mandatory → redactor → JSONHandler) was assembled
	//    against cfg.Logging.Level/Output + ServiceInfo at construction.

	// 2. Build the observability provider (OTel SDK + Prometheus
	//    registry; OBS-11 noop fallback if OTLP exporter init fails —
	//    NEVER fatal). The logger + writerRef thread through so
	//    Provider.Logger() exposes the assembled *slog.Logger to
	//    downstream business-package constructors per D-01.
	obs, obsErr := observability.New(cmd.Context(), cfg.Observability, loggerInfo, logger, writerRef)
	if obsErr != nil {
		return newCommandError(cmd, localization.NornicDBCLIObservabilityInitFailed(obsErr), obsErr)
	}
	owned.components = []lifecycle.Component{&providerConstructionComponent{Provider: obs}}
	previousTracerProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(obs.TracerProvider())
	restoreTracerProvider = func() { otel.SetTracerProvider(previousTracerProvider) }
	log.Printf("INFO observability: instance_id=%s (source=%s)", obs.InstanceID(), obs.InstanceIDSource())

	// Phase 5 D-02d: resolve the tenant-labels-enabled bool BEFORE any Phase
	// 4 bag constructor below reads cfg.Observability.Metrics.TenantLabelsEnabled.
	// Precedence (D-02a): explicit YAML (TenantLabelsExplicit *bool, R-02) >
	// K8s autodetect (KUBERNETES_SERVICE_HOST + non-empty SA-token) > default
	// false. The helper logs the outcome via the injected slog logger
	// (Phase 2 D-08 plumbing — LOG-09 compliant, no slog.Default).
	cfg.Observability.Metrics.TenantLabelsEnabled = observability.ResolveAndLogTenantLabelsLocalized(
		cfg.Observability.Metrics.TenantLabelsExplicit, localizer, logger,
	)

	// Phase 5 / Plan 05-04: plumb the unified prometheus registry to the
	// legacy :7474/metrics adapter so handleMetrics can call
	// observability.RenderLegacy. Mirrors the Phase 4 SetHTTPMetrics
	// injection pattern (post-construction setter; nil-safe handler).
	// MUST happen BEFORE httpServer.Start() — the legacy /metrics handler
	// reads s.obsRegistry on every scrape via the RLock-protected
	// obsRegistryForHandler accessor; injecting before Start eliminates
	// the (otherwise possible) nil-body race window for early scrapes.
	httpServer.SetObsRegistry(obs.Registry())

	// 2a. Construct the Cache + Runtime metric bag (Plan 04-01 / MET-16).
	//     Inserted between the registry build (inside observability.New) and
	//     the telemetry listener — Phase 4 D-02c init-order chokepoint.
	//     Registers six families (cache_hits_total, cache_misses_total,
	//     cache_size_bytes, cache_evictions_total, process_uptime_seconds,
	//     build_info) on obs.Registry(). MUST NOT crash startup if go/process
	//     collectors are already there (Phase 1 registry.go:34-35) — the cache
	//     bag adds disjoint families so AlreadyRegisteredError cannot occur.
	cacheMetrics := observability.NewCacheMetrics(obs.Registry())

	// 2b. Plan 04-02: construct HTTP + Bolt metric bags and inject into the
	//     existing httpServer / boltServer instances via setters. Both bags
	//     register against obs.Registry() — disjoint families per the
	//     Phase-3 typed constructors so AlreadyRegisteredError cannot
	//     occur with cacheMetrics or the Phase-1 go/process collectors.
	//     The D-08 tenantLabelsEnabled bool is taken from the loaded
	//     observability config; Phase 5's K8s autodetect will set it
	//     automatically once it lands.
	httpMetrics := observability.NewHTTPMetrics(obs.Registry(), cfg.Observability.Metrics.TenantLabelsEnabled)
	httpServer.SetHTTPMetrics(httpMetrics)

	boltMetrics := observability.NewBoltMetrics(obs.Registry())
	boltServer.SetBoltMetrics(boltMetrics)
	// Plan 04-06 forward-compat: AuthMetrics bag ships in 04-06; until
	// then the Bolt HELLO completion site no-ops on its nil-check.
	// boltServer.SetAuthMetrics(authMetrics) // wired by Plan 04-06.

	// 2b'. Plan 04-03: construct CypherMetrics (MET-08) — 11 families
	//      including planner_cache_*, transaction_conflicts_total, and the
	//      D-15b/MET-26 slow_query_threshold_seconds GaugeFunc that reads
	//      cfg.Logging.SlowQueryThreshold().Seconds() on every scrape so
	//      config reload is reflected without event wiring. The Cypher
	//      bag is injected into the primary executor via SetCypherMetrics
	//      (which also propagates into the executor's owned planCache for
	//      D-12a planner-cache observation), and the cross-cutting Cache
	//      bag is injected via SetCacheMetrics (which routes into the
	//      owned SmartQueryCache for cache_hits_total{cache="query_result"}
	//      bridge per D-12a).
	cypherMetrics := observability.NewCypherMetrics(
		obs.Registry(),
		cfg.Observability.Metrics.TenantLabelsEnabled,
		func() float64 { return cfg.Logging.SlowQueryThreshold.Seconds() },
	)
	if exec := db.GetCypherExecutor(); exec != nil {
		exec.SetCypherMetrics(cypherMetrics, defaultBoltDatabaseName(db))
		exec.SetCacheMetrics(cacheMetrics)
	}

	// 2b''. Knowledge-policy metrics (decay / promotion / suppression /
	//       on-access mutations / access-flush batches). See
	//       docs/plans/knowledge-policy-observability-plan.md. Published
	//       via the package-level ref so the storage read-path filter
	//       (deep-nested; threading a handle through every iterator
	//       signature would widen the Engine interface) picks it up.
	//       Construction happens AFTER nornicdb.Open so any startup fire
	//       from within Open (e.g. the startup Reconcile counter) is lost
	//       — acceptable; the handle is picked up lazily for all
	//       subsequent fires via observability.GetKnowledgePolicyMetrics.
	kpMetrics := observability.NewKnowledgePolicyMetrics(
		obs.Registry(),
		cfg.Observability.Metrics.TenantLabelsEnabled,
		func() float64 {
			if af := db.GetAccessFlusher(); af != nil {
				return af.BufferFullness()
			}
			return 0
		},
	)
	observability.SetKnowledgePolicyMetrics(kpMetrics)

	// 2b''. Plan 04-04: construct StorageMetrics (MET-10) + MVCCMetrics
	//       (MET-11). The bags register against obs.Registry() — disjoint
	//       families, no AlreadyRegisteredError risk. Inject into the
	//       underlying *BadgerEngine via AttachMetrics, which pre-binds
	//       the four op-duration observers (MET-25). The bytes_metrics
	//       sweeper is registered as a lifecycle.Component below between
	//       pprof and workers per RESEARCH §Q4 ordering — it drains AFTER
	//       workers and BEFORE the telemetry listener so the final scrape
	//       during drain reflects last-known sizes.
	var bytesSweeper *storage.BytesMetricsSweeper
	if badgerEngine := unwrapBadgerEngine(db.GetStorage()); badgerEngine != nil {
		storageMetrics := observability.NewStorageMetrics(
			obs.Registry(),
			cfg.Observability.Metrics.TenantLabelsEnabled,
			badgerStorageProbe{be: badgerEngine},
		)
		mvccMetrics := observability.NewMVCCMetrics(
			obs.Registry(),
			cfg.Observability.Metrics.TenantLabelsEnabled,
			badgerMVCCProbe{be: badgerEngine},
		)
		badgerEngine.AttachMetrics(storageMetrics, mvccMetrics)

		// D-07 sweep cadence: 30s default; Plan 04-04 introduces
		// cfg.Storage.BytesMetricInterval. Override path is exercised by
		// the BytesMetricsSweeper interval-override unit test.
		interval := cfg.Storage.BytesMetricInterval
		if interval <= 0 {
			interval = storage.DefaultBytesMetricsInterval
		}
		bytesSweeper = storage.NewBytesMetricsSweeper(
			storageMetrics,
			badgerEngine,
			nil, // Search payload estimates are reported separately by SearchMetrics.
			interval,
			db.WALPendingBytes,
		)
	}

	// 2b'''. Plan 04-05: construct EmbedMetrics (MET-12 — 6 families +
	//        ffi_panics_total) and SearchMetrics (MET-13 — 4 families).
	//        Same Phase-4 D-02c init-order chokepoint Plans 04-01..04-04
	//        used. EmbedMetrics is NOT tenant-tagged per CONTEXT MET-21
	//        omission. SearchMetrics IS tenant-tagged (D-08); the bool
	//        threads through cfg.Observability.Metrics.TenantLabelsEnabled.
	embedMetrics := observability.NewEmbedMetrics(
		obs.Registry(),
		embedQueueProbe{q: db.GetEmbedQueue()},
	)
	// D-09: attach the FFI panic counter to the underlying
	// LocalGGUFEmbedder if one exists; no-op otherwise. The cached
	// embedder wrapper layer is not yet traversed (deferred — future
	// enhancement adds CachedEmbedder.Base()).
	if exec := db.GetCypherExecutor(); exec != nil {
		_ = attachEmbedMetricsToEmbedder(exec.GetEmbedder(), embedMetrics)
	}

	attachSearchMetrics(db, obs.Registry(), cfg.Observability.Metrics.TenantLabelsEnabled)

	// 2b''''. Plan 04-06: construct ReplicationMetrics + AuthMetrics bags
	//        and wire them into the Bolt server (Plan-04-02 HELLO call
	//        site already added; this lights it up), the Authenticator
	//        (HTTP/gRPC adapter chokepoints), and the Replicator (when
	//        replication is enabled — Standalone/HAStandby/Raft/MultiRegion
	//        all satisfy the MetricsAware optional interface).
	//
	//        The peer_metrics_gc lifecycle.Component is registered between
	//        the bytes_metrics_sweeper and workersC per RESEARCH §Q4
	//        ordering — drains AFTER workers and BEFORE telemetry so the
	//        final scrape during drain reflects the last GC pass.
	replicationMode := os.Getenv("NORNICDB_CLUSTER_MODE")
	replicatorIface := db.GetReplicator()
	var replicatorAny any
	if replicatorIface != nil {
		replicatorAny = replicatorIface
	}
	replAuthWiring := initReplicationAuthMetrics(
		obs.Registry(),
		replicationMode,
		cfg.Observability.Metrics.TenantLabelsEnabled,
		authenticator,
		boltServer,
		replicatorAny,
	)
	attachAuditMetrics(obs.Registry(), auditLogger)
	_ = replAuthWiring.authMetrics
	_ = replAuthWiring.replMetrics

	// 2c. NOW that the HTTP metrics bag is injected, start the HTTP
	//     server. The instrumentedMux wrapper picks up s.httpMetrics at
	//     Handler-mount time inside Start() (Plan 04-02 D-03 chokepoint).
	if cfg.Server.HTTPEnabled {
		if err := httpServer.Start(); err != nil {
			return newCommandError(cmd, localization.NornicDBCLIStartServerFailed(err), err)
		}
	}

	// 2. Build the health registry.
	health := observability.NewHealth()

	// 3. Build the telemetry listener (Component) — opens :9090 in
	//    constructor so EADDRINUSE surfaces synchronously.
	telemetry, telemetryErr := observability.NewTelemetryListener(obs, health)
	if telemetryErr != nil {
		return newCommandError(cmd, localization.NornicDBCLITelemetryListenerFailed(telemetryErr), telemetryErr)
	}
	owned.components[0] = telemetry

	// 4. Build the optional pprof listener (Component, may be nil when
	//    cfg.Observability.Pprof.Enabled is false — OBS-06 / Phase-success-2).
	pprof, pprofErr := observability.NewPprofListener(cfg.Observability.Pprof)
	if pprofErr != nil {
		return newCommandError(cmd, localization.NornicDBCLIPprofListenerFailed(pprofErr), pprofErr)
	}
	if pprof != nil {
		owned.components = append(owned.components, pprof)
	}

	// 5. Register health checks AFTER storage/search are open (D-03c).
	//    db.HealthCheck is the W-4 fix Pitfall 11 mitigation: it probes
	//    db.storage.NodeCount() so a closed engine returns
	//    storage.ErrStorageClosed and /readyz flips to 503.
	health.Register("storage", db.HealthCheck)

	// search_warm is informational (Required: false) — operators see it
	// in /readyz JSON during index rebuild but it does NOT gate readiness.
	// We probe lazily on every check (rather than capturing a service at
	// registration time) because GetOrCreateSearchService may not yet
	// have an instance for the default database when /readyz is first
	// scraped during cold start.
	defaultDBName := defaultBoltDatabaseName(db)
	health.Register("search_warm", func(ctx context.Context) error {
		searchSvc, sErr := db.GetOrCreateSearchService(defaultDBName, db.GetStorage())
		if sErr != nil || searchSvc == nil {
			return errors.New("search service not yet available")
		}
		if !searchSvc.IsReady() {
			return errors.New("search indexes not yet warm")
		}
		return nil
	}, observability.CheckOpts{Required: false})

	// 6. Build adapter components for HTTP, Bolt, and embed-workers.
	httpC := &httpAdapter{srv: httpServer}
	boltC := &boltAdapter{srv: boltServer, localizer: localizer}
	workersC := &workersAdapter{db: db}

	// 7. D-04a registration order:
	//    Forward = startup; reverse = drain (OBS-08 encoded directly).
	//    telemetry FIRST (drains LAST so kubelet keeps scraping during drain)
	//    → optional pprof
	//    → workers
	//    → bolt
	//    → http LAST (drains FIRST — stop accepting new requests immediately).
	components := owned.components
	// Plan 04-04: bytes_metrics_sweeper drains AFTER workers and BEFORE
	// the telemetry listener (RESEARCH §Q4 ordering). It sits between
	// pprof and workers in registration order — that places it earlier
	// in the drain path than workers (drain runs in reverse), guaranteeing
	// the final /metrics scrape during drain still reflects the last
	// sweep's gauge values before the engine starts shutting down.
	if bytesSweeper != nil {
		components = append(components, bytesSweeper)
	}
	// Plan 04-06: peer_metrics_gc drains AFTER workers and BEFORE telemetry
	// so the final scrape during drain reflects the last GC sweep. Registered
	// unconditionally — when replication is disabled the GC runs idle waiting
	// for ctx cancel (D-05b nil-metrics tolerated path).
	if replAuthWiring.peerGC != nil {
		components = append(components, replAuthWiring.peerGC)
	}
	components = appendProtocolComponents(components, workersC, boltC, httpC, cfg.Server.BoltEnabled, cfg.Server.HTTPEnabled)

	cmd.Println()
	commandPrintln(cmd, localization.NornicDBCLIReady())
	cmd.Println()
	// Determine the display address for user-friendly output
	displayAddr := httpAddress
	mcpEndpoint := ""
	if mcpEnabled && cfg.Server.HTTPEnabled {
		mcpEndpoint = fmt.Sprintf("http://%s:%d/mcp", displayAddr, httpPort)
	}
	pprofEndpoint := ""
	if pprof != nil {
		pprofEndpoint = fmt.Sprintf("http://%s/debug/pprof/", cfg.Observability.Pprof.Listen)
	}
	metricsEndpoint := fmt.Sprintf("http://%s%s/metrics", displayAddr, cfg.Observability.Metrics.Listen)
	commandPrintln(cmd, localization.NornicDBCLIEndpoints(displayAddr, boltAddress, httpPort, boltPort, metricsEndpoint, pprofEndpoint, mcpEndpoint, cfg.Server.BoltEnabled, cfg.Server.HTTPEnabled, pprof != nil))
	cmd.Println()
	if authEnabled {
		adminUsername := cfg.Auth.InitialUsername
		if adminUsername == "" {
			adminUsername = auth.DefaultAuthConfig().DefaultAdminUsername
		}
		adminPassword := cfg.Auth.InitialPassword
		if adminPassword == "" {
			adminPassword = adminPasswordFlag
		}
		if adminPasswordFlagChanged && adminPasswordFlag != "" {
			adminPassword = adminPasswordFlag
		}
		commandPrintln(cmd, localization.NornicDBCLIAuthentication(adminUsername))
	}
	cmd.Println()
	commandPrintln(cmd, localization.NornicDBCLIPressToStop())
	cmd.Println()

	// 8. Run the supervisor. lifecycle.Run installs a SIGINT/SIGTERM
	//    NotifyContext, runs every Component.Start in an errgroup, and
	//    on cancellation drains in REVERSE order on a fresh
	//    context.WithTimeout(context.Background(), 30s) (OBS-09).
	owned.components = components
	owned.supervised = true
	if runErr := lifecycle.Run(cmd.Context(), components...); runErr != nil {
		return newCommandError(cmd, localization.NornicDBCLISupervisedRunFailed(runErr), runErr)
	}

	return nil
}

func applyEmbeddingProviderDefaults(cfg *config.Config) {
	if cfg == nil {
		return
	}
	resolved := embed.ResolveProviderConfigWithProvenance(&embed.Config{
		Provider:   cfg.Memory.EmbeddingProvider,
		APIURL:     cfg.Memory.EmbeddingAPIURL,
		APIKey:     cfg.Memory.EmbeddingAPIKey,
		Model:      cfg.Memory.EmbeddingModel,
		Mode:       cfg.Memory.EmbeddingMode,
		Dimensions: cfg.Memory.EmbeddingDimensions,
	}, embed.ProviderConfigExplicit{
		APIURL:     cfg.EmbeddingExplicit.APIURL,
		Model:      cfg.EmbeddingExplicit.Model,
		Dimensions: cfg.EmbeddingExplicit.Dimensions,
	})
	cfg.Memory.EmbeddingProvider = resolved.Provider
	cfg.Memory.EmbeddingAPIURL = resolved.APIURL
	cfg.Memory.EmbeddingModel = resolved.Model
	cfg.Memory.EmbeddingDimensions = resolved.Dimensions
}

func appendProtocolComponents(
	components []lifecycle.Component,
	workers lifecycle.Component,
	boltServer lifecycle.Component,
	httpServer lifecycle.Component,
	boltEnabled bool,
	httpEnabled bool,
) []lifecycle.Component {
	components = append(components, workers)
	if boltEnabled {
		components = append(components, boltServer)
	}
	if httpEnabled {
		components = append(components, httpServer)
	}
	return components
}

func resolveBindAddresses(cmd *cobra.Command, cfg *config.Config, cliAddress string, loadedConfigFile bool) (httpAddress, boltAddress string) {
	base := strings.TrimSpace(cliAddress)
	if base == "" {
		base = "127.0.0.1"
	}
	httpAddress, boltAddress = base, base
	if cmd != nil && cmd.Flags().Changed("address") {
		return httpAddress, boltAddress
	}
	if loadedConfigFile && cfg != nil && strings.TrimSpace(os.Getenv("NORNICDB_ADDRESS")) == "" {
		if cfg.Server.HTTPAddress != "" {
			httpAddress = cfg.Server.HTTPAddress
		}
		if cfg.Server.BoltAddress != "" {
			boltAddress = cfg.Server.BoltAddress
		}
	}
	for _, candidate := range []string{"NEO4J_dbms_connector_http_listen__address", "NORNICDB_HTTP_ADDRESS"} {
		if value := strings.TrimSpace(os.Getenv(candidate)); value != "" {
			httpAddress = value
		}
	}
	for _, candidate := range []string{"NEO4J_dbms_connector_bolt_listen__address", "NORNICDB_BOLT_ADDRESS"} {
		if value := strings.TrimSpace(os.Getenv(candidate)); value != "" {
			boltAddress = value
		}
	}
	return httpAddress, boltAddress
}

// applyBoltListenerConfig copies the Bolt listener settings (connection
// limit, announcement, TLS requirement, timeouts, WebSocket transport) from
// the server configuration; unset durations and sizes keep the Bolt defaults.
func applyBoltListenerConfig(boltConfig *bolt.Config, cfg *config.Config) {
	boltConfig.MaxConnections = cfg.Server.BoltMaxConnections
	boltConfig.ServerAnnouncement = cfg.Server.BoltServerAnnouncement
	boltConfig.RequireTLS = cfg.Server.BoltTLSRequire
	if cfg.Server.BoltSniffTimeout > 0 {
		boltConfig.BoltSniffTimeout = cfg.Server.BoltSniffTimeout
	}
	if cfg.Server.BoltAuthTimeout > 0 {
		boltConfig.BoltAuthTimeout = cfg.Server.BoltAuthTimeout
	}
	if cfg.Server.BoltStatementTimeout > 0 {
		boltConfig.BoltStatementTimeout = cfg.Server.BoltStatementTimeout
	}
	boltConfig.WebSocketEnabled = cfg.Server.BoltWebSocketEnabled
	if cfg.Server.BoltWebSocketAllowedOrigins != "" {
		boltConfig.WebSocketAllowedOrigins = cfg.Server.BoltWebSocketAllowedOrigins
	}
	if cfg.Server.BoltWebSocketMaxMessageSize > 0 {
		boltConfig.WebSocketMaxMessageSize = cfg.Server.BoltWebSocketMaxMessageSize
	}
	if cfg.Server.BoltWebSocketWriteBufferSize > 0 {
		boltConfig.WebSocketWriteBufferSize = cfg.Server.BoltWebSocketWriteBufferSize
	}
	if cfg.Server.BoltWebSocketPingInterval > 0 {
		boltConfig.WebSocketPingInterval = cfg.Server.BoltWebSocketPingInterval
	}
	if cfg.Server.BoltWebSocketPongTimeout > 0 {
		boltConfig.WebSocketPongTimeout = cfg.Server.BoltWebSocketPongTimeout
	}
}

func applyHTTPTransportConfig(serverConfig *server.Config, cfg *config.Config, cliPort int, cliPortChanged bool) {
	serverConfig.Port = cliPort
	if !cliPortChanged && cfg.Server.HTTPPort > 0 {
		serverConfig.Port = cfg.Server.HTTPPort
	}
	if cfg.Server.HTTPSEnabled {
		if !cliPortChanged && cfg.Server.HTTPSPort > 0 {
			serverConfig.Port = cfg.Server.HTTPSPort
		}
		serverConfig.TLSCertFile = cfg.Server.HTTPTLSCert
		serverConfig.TLSKeyFile = cfg.Server.HTTPTLSKey
	}
	serverConfig.TLSPolicy = cfg.Server.TLSPolicy
	serverConfig.TrustedProxies = append([]string(nil), cfg.Server.HTTPTrustedProxies...)
}

func loadServeConfig(path string) (*config.Config, bool, localization.Message, error) {
	if path == "" {
		cfg, err := config.LoadFromEnvChecked()
		return cfg, false, localization.NornicDBCLINoConfig(), err
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		cfg, err := config.LoadFromEnvChecked()
		return cfg, false, localization.NornicDBCLINoConfig(), err
	} else if err != nil {
		return nil, false, localization.Message{}, err
	}
	cfg, err := config.LoadFromFile(path)
	if err != nil {
		return nil, false, localization.Message{}, err
	}
	// LoadFromFile permits absent paths for embedded callers. A file that
	// disappears during startup must not turn into wildcard defaults here.
	if _, err := os.Stat(path); err != nil {
		return nil, false, localization.Message{}, err
	}
	return cfg, true, localization.NornicDBCLIConfigLoaded(path), nil
}

func startStdioLogCompactor(maxKB int, interval time.Duration) func() error {
	if maxKB <= 0 {
		return func() error { return nil }
	}
	if interval <= 0 {
		interval = time.Hour
	}
	maxBytes := int64(maxKB) * 1024
	// The command's native producer uses the same lifetime protocol as its
	// listeners. Its ticket exists before startup I/O or dispatch, and Close
	// signals the ticker worker and joins its actual return.
	work := &lifecycle.WorkLifetime{}
	ctx, release, accepted := work.Acquire(work.Context())
	if !accepted {
		panic("new stdio lifetime rejected its initial worker")
	}
	compact := func() {
		work.RecordError("stdio stdout compaction", compactStreamIfOversized("stdout", os.Stdout, maxBytes))
		work.RecordError("stdio stderr compaction", compactStreamIfOversized("stderr", os.Stderr, maxBytes))
	}
	compact()
	go func() {
		defer release()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				compact()
			case <-ctx.Done():
				return
			}
		}
	}()
	return work.Close
}

func compactStreamIfOversized(name string, stream *os.File, maxBytes int64) error {
	if stream == nil {
		return nil
	}
	info, err := stream.Stat()
	if err != nil {
		return fmt.Errorf("%s stat: %w", name, err)
	}
	// Only manage file-backed streams (for example launchd StandardOutPath/StandardErrorPath).
	if !info.Mode().IsRegular() || info.Size() <= maxBytes {
		return nil
	}

	prevSize := info.Size()
	if err := stream.Truncate(0); err != nil {
		log.Printf("⚠️ stdio log compaction failed for %s: truncate: %v", name, err)
		return fmt.Errorf("%s truncate: %w", name, err)
	}
	// Keep writes in the truncated file instead of previous offset.
	if _, err := stream.Seek(0, io.SeekStart); err != nil {
		log.Printf("⚠️ stdio log compaction for %s truncated but seek failed: %v", name, err)
		return fmt.Errorf("%s seek after truncate: %w", name, err)
	}
	log.Printf("🧹 compacted %s stream log from %d bytes to 0 bytes (limit=%d bytes)", name, prevSize, maxBytes)
	return nil
}

// DBQueryExecutor adapts nornicdb.DB to bolt.QueryExecutor interface.
type DBQueryExecutor struct {
	db        *nornicdb.DB
	localizer *localization.Manager

	txMu     sync.Mutex
	txID     string
	txDBName string
	txMgr    *txsession.Manager
}

func NewDBQueryExecutor(db *nornicdb.DB) *DBQueryExecutor {
	txDBName := defaultBoltDatabaseName(db)
	exec := &DBQueryExecutor{
		db:       db,
		txDBName: txDBName,
	}
	exec.txMgr = txsession.NewManager(30*time.Second, func(dbName string) (*cypher.StorageExecutor, error) {
		return newTxScopedExecutor(db, dbName)
	}, db.LifetimeContext())
	return exec
}

func defaultBoltDatabaseName(db *nornicdb.DB) string {
	if db == nil {
		return "nornic"
	}
	if namespaced, ok := db.GetStorage().(interface{ Namespace() string }); ok {
		if ns := strings.TrimSpace(namespaced.Namespace()); ns != "" {
			return ns
		}
	}
	return "nornic"
}

func newTxScopedExecutor(db *nornicdb.DB, dbName string) (*cypher.StorageExecutor, error) {
	if db == nil {
		cause := errors.New("database is not initialized")
		return nil, newCLIError(nil, localization.NornicDBCLIDatabaseNotInitialized(), cause)
	}

	storageEngine := db.GetStorage()
	executor := cypher.NewStorageExecutor(storageEngine)

	// Keep query embedding and search behavior consistent with the base DB executor.
	if baseExec := db.GetCypherExecutor(); baseExec != nil {
		executor.ShareQueryStatisticsFrom(baseExec)
		executor.ShareStatementCachesFrom(baseExec)
		executor.ShareEmbedderFrom(baseExec)
		executor.ShareInferenceManagerFrom(baseExec)
		// Phase 2 D-01 + D-04c: inherit logger and slow-query threshold from
		// the base executor so per-transaction scoped executors emit the
		// LOG-07 slow-query record on the same logger pipeline.
		executor.SetLogger(baseExec.Logger())
		executor.SetSlowQueryThreshold(baseExec.SlowQueryThreshold())
	}
	if _, err := db.GetOrCreateSearchService(dbName, storageEngine); err == nil {
		executor.SetSearchServiceResolver(dbName, db.SearchServiceResolver())
	}

	if q := db.GetEmbedQueue(); q != nil {
		executor.SetNodeMutatedCallback(func(nodeID string) {
			q.Enqueue(nodeID)
		})
	}

	return executor, nil
}

func (e *DBQueryExecutor) NewSessionExecutor() bolt.QueryExecutor {
	executor := NewDBQueryExecutor(e.db)
	executor.localizer = e.localizer
	return executor
}

// BaseCypherExecutor exposes the base executor behind DBQueryExecutor. Bolt
// consumes it through its baseCypherExecutorProvider interface: a successful
// COMMIT with writes invalidates the committed write caches of both the
// database-scoped executor and this base executor
// (pkg/bolt/committed_write_cache.go), and a standalone Bolt server that
// supplies no Config.DatabaseExecutorOptions factory also inherits the base
// embedder and inference manager here. Database-scoped executor configuration
// itself comes from the host factory (bolt.Config.DatabaseExecutorOptions,
// wired to the HTTP server by runServe).
func (e *DBQueryExecutor) BaseCypherExecutor() *cypher.StorageExecutor {
	if e == nil || e.db == nil {
		return nil
	}
	return e.db.GetCypherExecutor()
}

// Execute runs a Cypher query against the database.
func (e *DBQueryExecutor) Execute(ctx context.Context, query string, params map[string]any) (*bolt.QueryResult, error) {
	e.txMu.Lock()
	txID := e.txID
	e.txMu.Unlock()

	if txID != "" {
		txSession, ok := e.txMgr.Get(txID)
		if !ok || txSession == nil {
			cause := errors.New("transaction not found")
			return nil, newCLIError(e.localizer, localization.NornicDBCLITransactionNotFound(), cause)
		}
		result, err := e.txMgr.ExecuteInSession(ctx, txSession, query, params)
		if err != nil {
			return nil, err
		}
		return &bolt.QueryResult{
			Columns:  result.Columns,
			Rows:     result.Rows,
			Metadata: result.Metadata,
		}, nil
	}

	result, err := e.db.ExecuteCypher(ctx, query, params)
	if err != nil {
		return nil, err
	}

	return &bolt.QueryResult{
		Columns:  result.Columns,
		Rows:     result.Rows,
		Metadata: result.Metadata,
	}, nil
}

func (e *DBQueryExecutor) BeginTransaction(ctx context.Context, metadata map[string]any) error {
	e.txMu.Lock()
	defer e.txMu.Unlock()
	if e.txID != "" {
		cause := errors.New("transaction already active")
		return newCLIError(e.localizer, localization.NornicDBCLITransactionAlreadyActive(), cause)
	}

	session, err := e.txMgr.Open(ctx, e.txDBName)
	if err != nil {
		return err
	}
	e.txID = session.ID
	return nil
}

// TransactionTermination reports the end of the open transaction from outside
// its statements, for the Bolt session that holds its open answers.
func (e *DBQueryExecutor) TransactionTermination() *cypher.TransactionTermination {
	e.txMu.Lock()
	defer e.txMu.Unlock()
	if session, ok := e.txMgr.Get(e.txID); ok {
		return session.Executor.TransactionTermination()
	}
	return nil
}

// ClientActive restarts the idle time of the open transaction.
func (e *DBQueryExecutor) ClientActive() {
	e.txMu.Lock()
	defer e.txMu.Unlock()
	if session, ok := e.txMgr.Get(e.txID); ok {
		session.Executor.ClientActive()
	}
}

func (e *DBQueryExecutor) CommitTransaction(ctx context.Context) error {
	e.txMu.Lock()
	txID := e.txID
	e.txID = ""
	e.txMu.Unlock()
	if txID == "" {
		return nil
	}

	session, ok := e.txMgr.Get(txID)
	if !ok || session == nil {
		cause := errors.New("transaction not found")
		return newCLIError(e.localizer, localization.NornicDBCLITransactionNotFound(), cause)
	}

	_, err := e.txMgr.CommitAndDelete(ctx, session)
	return err
}

func (e *DBQueryExecutor) RollbackTransaction(ctx context.Context) error {
	e.txMu.Lock()
	txID := e.txID
	e.txID = ""
	e.txMu.Unlock()
	if txID == "" {
		return nil
	}

	session, ok := e.txMgr.Get(txID)
	if !ok || session == nil {
		return nil
	}
	return e.txMgr.RollbackAndDelete(ctx, session)
}

func runInit(cmd *cobra.Command, args []string) error {
	dataDir, _ := cmd.Flags().GetString("data-dir")

	commandPrintln(cmd, localization.NornicDBCLIInitProgress(dataDir))

	// Create directories
	dirs := []string{
		dataDir,
		filepath.Join(dataDir, "graph"),
		filepath.Join(dataDir, "indexes"),
		filepath.Join(dataDir, "embeddings"),
	}

	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return newCommandError(cmd, localization.NornicDBCLICreateDirectoryFailed(dir, err), err)
		}
	}

	// Create default config file
	configPath := filepath.Join(dataDir, "nornicdb.yaml")
	configContent := fmt.Sprintf(`# NornicDB Configuration
server:
  data_dir: %s
  bolt_port: 7687
  http_port: 7474

# Embedding settings
embedding:
  provider: local
  url: http://localhost:11434
  model: bge-m3
  dimensions: 1024

# Memory decay and automatic links
memory:
  decay_enabled: true
  auto_links_enabled: true
  auto_links_similarity_threshold: 0.82
`, strconv.Quote(dataDir))
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		return newCommandError(cmd, localization.NornicDBCLIWriteConfigFailed(err), err)
	}

	configArg := "'" + strings.ReplaceAll(configPath, "'", "'\\''") + "'"
	commandPrintln(cmd, localization.NornicDBCLIInitSummary(configPath, configArg))

	return nil
}

// commandDatabaseConfig keeps the embedded shell and decay commands' normal
// runtime defaults while using the same physical store settings as serve.
// A fresh DefaultConfig alone drops the external encryption credential and
// cannot reopen a store created by the server.
func commandDatabaseConfig(cmd *cobra.Command, dataDir string) (*nornicdb.Config, error) {
	settings := config.LoadDefaults()
	configPath, flagErr := cmd.Flags().GetString("config")
	if flagErr == nil {
		configPath = strings.TrimSpace(configPath)
		if configPath == "" {
			configPath = config.FindConfigFile()
		}
	}
	if configPath != "" {
		var err error
		settings, err = config.LoadFromFile(configPath)
		if err != nil {
			return nil, err
		}
	} else if err := config.ApplyEnvVars(settings); err != nil {
		return nil, err
	}
	cfg := nornicdb.DefaultConfig()
	cfg.Database = settings.Database
	// Standalone embedded commands without a config flag supply their own directory.
	if flagErr != nil || cmd.Flags().Changed("data-dir") {
		cfg.Database.DataDir = dataDir
	}
	return cfg, nil
}

func runShell(cmd *cobra.Command, args []string) (runErr error) {
	dataDir, _ := cmd.Flags().GetString("data-dir")

	config, err := commandDatabaseConfig(cmd, dataDir)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIOpenDatabaseFailed(err), err)
	}
	dataDir = config.Database.DataDir

	// Open database
	commandPrintln(cmd, localization.NornicDBCLIShellOpening(dataDir))
	db, err := openCommandDB(dataDir, config)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIOpenDatabaseFailed(err), err)
	}
	defer func() { runErr = compose.Outcomes(runErr, db.Close()) }()

	executor := db.GetCypherExecutor()
	if executor == nil {
		return newCommandError(cmd, localization.NornicDBCLIShellUnavailable(), nil)
	}

	commandPrintln(cmd, localization.NornicDBCLIShellIntro())
	cmd.Println()

	scanner := bufio.NewScanner(os.Stdin)
	ctx := context.Background()

	for {
		fmt.Print("nornicdb> ")
		if !scanner.Scan() {
			break // EOF or error
		}

		query := strings.TrimSpace(scanner.Text())
		if query == "" {
			continue
		}

		if query == "exit" || query == "quit" {
			break
		}

		// Execute query
		result, err := executor.Execute(ctx, query, nil)
		if err != nil {
			commandPrintln(cmd, localization.NornicDBCLIShellQueryFailed())
			if nornicerrors.HasStatusDiagnostic(err) {
				code, message := nornicerrors.RenderStatus(err, func(message localization.Message) string {
					return cli.Render(commandLocalizer(cmd), message)
				})
				// The interactive shell has no separate protocol status field. Render
				// the primary classification here alongside the retained child
				// diagnostics, so a committed write cannot look like a plain retry.
				cmd.Println(code + ": " + message)
			}
			continue
		}

		// Display results
		if len(result.Columns) > 0 {
			// Print header
			header := strings.Join(result.Columns, " | ")
			cmd.Println(header)
			cmd.Println(strings.Repeat("-", len(header)))

			// Print rows
			for _, row := range result.Rows {
				values := make([]string, len(row))
				for i, v := range row {
					values[i] = fmt.Sprintf("%v", v)
				}
				// lgtm[go/clear-text-logging] -- render caller-owned query results faithfully.
				cmd.Println(strings.Join(values, " | "))
			}
			cmd.Println()
			commandPrintln(cmd, localization.NornicDBCLIShellRows(len(result.Rows)))
		} else {
			commandPrintln(cmd, localization.NornicDBCLIShellQuerySucceeded())
		}
		cmd.Println()
	}

	if err := scanner.Err(); err != nil {
		return newCommandError(cmd, localization.NornicDBCLIReadInputFailed(err), err)
	}

	commandPrintln(cmd, localization.NornicDBCLIShellGoodbye())
	return nil
}

func runDecaySuppress(cmd *cobra.Command, args []string) (runErr error) {
	dataDir, _ := cmd.Flags().GetString("data-dir")
	threshold, _ := cmd.Flags().GetFloat64("threshold")

	cfg, err := commandDatabaseConfig(cmd, dataDir)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIOpenDatabaseFailed(err), err)
	}
	dataDir = cfg.Database.DataDir
	commandPrintln(cmd, localization.NornicDBCLIDecayOpening(dataDir))
	cfg.Memory.DecayEnabled = true

	db, err := openCommandDB(dataDir, cfg)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIOpenDatabaseFailed(err), err)
	}
	defer func() { runErr = compose.Outcomes(runErr, db.Close()) }()

	be := unwrapBadgerEngine(db.GetBaseStorageForManager())
	if be == nil {
		return newCommandError(cmd, localization.NornicDBCLIDecaySuppressStorage(), nil)
	}

	nodes, err := db.GetStorage().AllNodes(cmd.Context())
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLILoadNodesFailed(err), err)
	}

	nowNanos := storage.DecayScoringTime()
	commandPrintln(cmd, localization.NornicDBCLIDecaySuppressing(threshold, len(nodes)))

	var newlySuppressed, alreadySuppressed, aboveThreshold int
	for _, node := range nodes {
		if node.RuntimeMetadata().VisibilitySuppressed {
			alreadySuppressed++
			continue
		}

		entityID := storage.QualifiedEntityID(db.GetStorage(), string(node.ID))
		ns := storage.ExtractNamespaceFromID(entityID)
		scorer := be.ScorerForNamespace(ns)
		if scorer == nil {
			aboveThreshold++
			continue
		}

		var accessMeta *knowledgepolicy.AccessMetaEntry
		if result, metaErr := be.ReadAccessMeta(knowledgepolicy.AccessMetaReadRequest{Mode: knowledgepolicy.AccessMetaReadPoint, EntityID: entityID}); metaErr == nil {
			accessMeta = result.Entry
		}

		res := scorer.ScoreNode(
			entityID, node.Labels, accessMeta,
			node.CreatedAt.UnixNano(), node.UpdatedAt.UnixNano(), nowNanos,
		)

		if res.FinalScore < threshold {
			becameSuppressed, err := be.EnqueueDeindexIfSuppressed(cmd.Context(), entityID, false)
			if err != nil {
				commandPrintln(cmd, localization.NornicDBCLIDecaySuppressWarning(string(node.ID), err))
				continue
			}
			applySuppressionCounters(becameSuppressed, &newlySuppressed, &alreadySuppressed)
		} else {
			aboveThreshold++
		}
	}

	cmd.Println()
	commandPrintln(cmd, localization.NornicDBCLIDecaySuppressSummary(newlySuppressed, alreadySuppressed, aboveThreshold, len(nodes)))
	return nil
}

func applySuppressionCounters(becameSuppressed bool, newlySuppressed, alreadySuppressed *int) {
	if becameSuppressed {
		*newlySuppressed++
		return
	}
	*alreadySuppressed++
}

func runDecayStats(cmd *cobra.Command, args []string) (runErr error) {
	dataDir, _ := cmd.Flags().GetString("data-dir")

	cfg, err := commandDatabaseConfig(cmd, dataDir)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIOpenDatabaseFailed(err), err)
	}
	dataDir = cfg.Database.DataDir
	commandPrintln(cmd, localization.NornicDBCLIDecayOpening(dataDir))
	cfg.Memory.DecayEnabled = true

	db, err := openCommandDB(dataDir, cfg)
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLIOpenDatabaseFailed(err), err)
	}
	defer func() { runErr = compose.Outcomes(runErr, db.Close()) }()

	be := unwrapBadgerEngine(db.GetBaseStorageForManager())
	if be == nil {
		return newCommandError(cmd, localization.NornicDBCLIDecayStatsStorage(), nil)
	}

	nodes, err := db.GetStorage().AllNodes(cmd.Context())
	if err != nil {
		return newCommandError(cmd, localization.NornicDBCLILoadNodesFailed(err), err)
	}

	nowNanos := storage.DecayScoringTime()

	var totalScored, suppressed, noDecay int
	var scoreSum float64
	scoreBuckets := map[string]int{
		"0.00-0.10": 0,
		"0.10-0.25": 0,
		"0.25-0.50": 0,
		"0.50-0.75": 0,
		"0.75-1.00": 0,
		"1.00":      0,
	}
	labelStats := make(map[string]struct{ count, suppressed int })

	for _, node := range nodes {
		if node.RuntimeMetadata().VisibilitySuppressed {
			suppressed++
		}

		entityID := storage.QualifiedEntityID(db.GetStorage(), string(node.ID))
		ns := storage.ExtractNamespaceFromID(entityID)
		scorer := be.ScorerForNamespace(ns)
		if scorer == nil {
			noDecay++
			scoreBuckets["1.00"]++
			continue
		}

		var accessMeta *knowledgepolicy.AccessMetaEntry
		if result, metaErr := be.ReadAccessMeta(knowledgepolicy.AccessMetaReadRequest{Mode: knowledgepolicy.AccessMetaReadPoint, EntityID: entityID}); metaErr == nil {
			accessMeta = result.Entry
		}

		res := scorer.ScoreNode(
			entityID, node.Labels, accessMeta,
			node.CreatedAt.UnixNano(), node.UpdatedAt.UnixNano(), nowNanos,
		)

		if res.NoDecay {
			noDecay++
			scoreBuckets["1.00"]++
		} else {
			totalScored++
			scoreSum += res.FinalScore

			switch {
			case res.FinalScore >= 1.0:
				scoreBuckets["1.00"]++
			case res.FinalScore >= 0.75:
				scoreBuckets["0.75-1.00"]++
			case res.FinalScore >= 0.50:
				scoreBuckets["0.50-0.75"]++
			case res.FinalScore >= 0.25:
				scoreBuckets["0.25-0.50"]++
			case res.FinalScore >= 0.10:
				scoreBuckets["0.10-0.25"]++
			default:
				scoreBuckets["0.00-0.10"]++
			}
		}

		for _, label := range node.Labels {
			s := labelStats[label]
			s.count++
			if res.SuppressionEligible {
				s.suppressed++
			}
			labelStats[label] = s
		}
	}

	average := ""
	if totalScored > 0 {
		average = fmt.Sprintf("%.4f", scoreSum/float64(totalScored))
	}
	cmd.Println()
	commandPrintln(cmd, localization.NornicDBCLIDecayStatsSummary(len(nodes), suppressed, totalScored, noDecay, average))

	cmd.Println()
	commandPrintln(cmd, localization.NornicDBCLIScoreDistribution())
	for _, bucket := range []string{"1.00", "0.75-1.00", "0.50-0.75", "0.25-0.50", "0.10-0.25", "0.00-0.10"} {
		fmt.Printf("  [%-9s]: %d\n", bucket, scoreBuckets[bucket])
	}

	if len(labelStats) > 0 {
		cmd.Println()
		commandPrintln(cmd, localization.NornicDBCLIPerLabelBreakdown())
		for label, s := range labelStats {
			commandPrintln(cmd, localization.NornicDBCLIPerLabelRow(label, s.count, s.suppressed))
		}
	}

	return nil
}

// getEnvStr returns environment variable value or default
func getEnvStr(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

// getEnvInt returns environment variable as int or default
func getEnvInt(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}

// getEnvBool returns environment variable as bool or default
func getEnvBool(key string, defaultVal bool) bool {
	if val := os.Getenv(key); val != "" {
		switch strings.ToLower(val) {
		case "true", "1", "yes", "on":
			return true
		case "false", "0", "no", "off":
			return false
		}
	}
	return defaultVal
}

func serveAuthEnabled(cfg *config.Config, noAuth bool) bool {
	if noAuth || cfg == nil {
		return false
	}
	return cfg.Auth.Enabled
}

func applyServeSecurityOverrides(cfg *config.Config, noAuth bool, adminPassword string, adminPasswordChanged bool) {
	if cfg == nil {
		return
	}
	if noAuth {
		cfg.Auth.Enabled = false
	}
	if adminPasswordChanged {
		cfg.Auth.InitialPassword = adminPassword
	}
}

func usesDefaultAdminPassword(cfg *config.Config) bool {
	return cfg != nil && cfg.Auth.Enabled && cfg.Auth.InitialPassword == "password"
}
