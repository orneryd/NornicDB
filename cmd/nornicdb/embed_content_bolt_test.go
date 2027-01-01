package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/bolt"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

// A driver hands over a list of maps, up to a picture of the documented size. The same
// parts in a node get the same vector from the background worker. A statement that ends at its
// time limit ends the request to the provider, and nothing of a picture stays in memory or in the audit log.
func TestBoltEmbedsContentParts(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	var types []string
	var hold chan struct{}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The vector is made of the parts. The body is not kept: this process is measured.
		head := make([]byte, 0, 256)
		buffer, total := make([]byte, 32<<10), 0
		for {
			n, err := r.Body.Read(buffer)
			if room := cap(head) - len(head); room > 0 {
				head = append(head, buffer[:min(n, room)]...)
			}
			total += n
			if err != nil {
				break
			}
		}
		inputType := "query"
		if bytes.Contains(head, []byte(`"input_type":"document"`)) {
			inputType = "document"
			total -= len("document") - len("query")
		}
		mu.Lock()
		types = append(types, inputType)
		holding := hold
		mu.Unlock()
		if holding != nil {
			<-r.Context().Done()
			holding <- struct{}{}
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{map[string]any{"index": 0, "embedding": []float32{float32(total), 1}}}})
	}))
	defer provider.Close()

	config := nornicdb.DefaultConfig()
	config.Database.EncryptionPassword = cliTestStoragePassword
	config.Memory.DecayEnabled, config.Memory.AutoLinksEnabled = false, false
	config.Memory.EmbeddingEnabled, config.Memory.EmbeddingDimensions = true, 2
	config.Database.AsyncWritesEnabled = false
	db, err := nornicdb.Open(t.TempDir(), config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	embedder, err := embed.NewEmbedder(ctx, &embed.Config{Provider: "voyage", Mode: embed.VoyageModeMultimodal, APIURL: provider.URL, APIKey: "mock-only", Dimensions: 2, Timeout: 30 * time.Second})
	require.NoError(t, err)
	require.True(t, db.SetEmbedder(embed.NewCachedEmbedder(embedder, 16)))

	picture := func(size int) string {
		data := make([]byte, size)
		source := rand.NewChaCha8([32]byte{byte(size)})
		_, _ = source.Read(data)
		return "data:image/png;base64," + base64.StdEncoding.EncodeToString(data)
	}
	parts := func(image string) []any {
		return []any{map[string]any{"type": "text", "text": "a red teapot"}, map[string]any{"type": "image_base64", "image_base64": image}}
	}
	small := parts(picture(900))
	content, err := json.Marshal(small)
	require.NoError(t, err)
	_, err = db.ExecuteCypher(ctx, "CREATE (:Product {name: 'teapot', _embedding_content: $content})", map[string]any{"content": string(content)})
	require.NoError(t, err)
	require.NoError(t, db.WaitForEmbeddings(ctx))
	nodes, err := db.GetStorage().GetNodesByLabel(ctx, "Product")
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.Len(t, nodes[0].ChunkEmbeddings, 1)
	worker := nodes[0].ChunkEmbeddings[0]

	host := newBoltExecutorHost(t, db)
	boltConfig := bolt.DefaultConfig()
	boltConfig.DatabaseExecutorOptions = host.DatabaseScopedExecutorOptions
	var audited, logged bytes.Buffer
	logger := audit.NewLoggerWithWriter(&audited, audit.Config{Enabled: true})
	boltConfig.AuditLogger = logger
	boltConfig.Logger = slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	server := bolt.NewWithDatabaseManager(boltConfig, NewDBQueryExecutor(db), host.GetDatabaseManager())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	driver, err := neo4j.NewDriverWithContext("bolt://"+listener.Addr().String(), neo4j.NoAuth())
	require.NoError(t, err)
	session := driver.NewSession(ctx, neo4j.SessionConfig{DatabaseName: "nornic"})
	run := func(ctx context.Context, statement string, params map[string]any) ([]*neo4j.Record, error) {
		result, err := session.Run(ctx, statement, params)
		if err != nil {
			return nil, err
		}
		return result.Collect(ctx)
	}
	const byDocument = "CALL db.index.vector.embed($q, {inputType: 'document'}) YIELD embedding RETURN embedding"

	records, err := run(ctx, byDocument, map[string]any{"q": small})
	require.NoError(t, err)
	require.Equal(t, []any{float64(worker[0]), float64(worker[1])}, records[0].Values[0], "the vector of the worker")
	mu.Lock()
	require.Equal(t, []string{"document", "document"}, types)
	mu.Unlock()

	live := func() uint64 {
		var stats runtime.MemStats
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&stats)
		return stats.HeapAlloc
	}
	for _, size := range []int{3_000_000, 20_000_000} {
		image := picture(size)
		// The first call grows the buffers of the connection, on both sides.
		for round := range 3 {
			var begin, end, now runtime.MemStats
			before := live()
			runtime.ReadMemStats(&begin)
			stop, peak := make(chan struct{}), make(chan uint64)
			go func() {
				most := uint64(0)
				for {
					select {
					case <-stop:
						peak <- most
						return
					case <-time.After(2 * time.Millisecond):
						runtime.ReadMemStats(&now)
						most = max(most, now.HeapAlloc)
					}
				}
			}()
			started := time.Now()
			records, err := run(ctx, "CALL db.index.vector.embed($q) YIELD embedding RETURN embedding", map[string]any{"q": parts(image)})
			took := time.Since(started)
			close(stop)
			most := <-peak
			runtime.ReadMemStats(&end)
			require.NoError(t, err)
			require.Len(t, records, 1)
			after := live()
			t.Logf("PICTURE bolt %d bytes round %d: live before %.1f MiB, peak %.1f MiB, live after %.1f MiB, allocated %.1f MiB, %d ms", size, round,
				mib(before), mib(most), mib(after), mib(end.TotalAlloc-begin.TotalAlloc), took.Milliseconds())
			if round > 0 {
				// A connection can hold the last parameter it has read, whatever the statement.
				require.Less(t, int64(after)-int64(before), int64(size)*3/2, "pictures stay in memory")
			}
		}
		runtime.KeepAlive(image)
	}

	mu.Lock()
	hold = make(chan struct{}, 3)
	ended, before := hold, len(types)
	mu.Unlock()
	result, err := session.Run(ctx, byDocument, map[string]any{"q": small}, neo4j.WithTxTimeout(300*time.Millisecond))
	if err == nil {
		_, err = result.Collect(ctx)
	}
	require.Error(t, err)
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the request to the provider goes on after the end of its statement")
	}
	mu.Lock()
	require.Equal(t, before+1, len(types), "a cancelled request is not repeated")
	hold = nil
	mu.Unlock()

	_ = session.Close(ctx)
	_ = driver.Close(ctx)
	require.NoError(t, server.Close())
	require.NoError(t, <-served)
	require.NoError(t, logger.Close())
	require.Contains(t, audited.String(), "statement_read")
	encoded := small[1].(map[string]any)["image_base64"].(string)[40:100]
	for _, output := range []io.Reader{&audited, &logged} {
		text, err := io.ReadAll(output)
		require.NoError(t, err)
		require.NotContains(t, string(text), encoded)
	}
}

// A composite database hands the parts to a remote one, whose own model embeds them.
func TestRemoteDatabaseEmbedsContentParts(t *testing.T) {
	t.Setenv("NORNICDB_REMOTE_CREDENTIALS_KEY", "test-remote-credential-key-32b!")
	bodies := make(chan string, 10)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies <- string(body)
		_, _ = io.WriteString(w, `{"data":[{"index":0,"embedding":[0.5,0.25]}]}`)
	}))
	defer provider.Close()
	serve := func(mode string) neo4j.DriverWithContext {
		config := nornicdb.DefaultConfig()
		config.Database.EncryptionPassword = cliTestStoragePassword
		config.Memory.DecayEnabled, config.Memory.AutoLinksEnabled = false, false
		config.Memory.EmbeddingEnabled, config.Memory.EmbeddingDimensions = true, 2
		config.Database.AsyncWritesEnabled = false
		db, err := nornicdb.Open(t.TempDir(), config)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		embedder, err := embed.NewEmbedder(t.Context(), &embed.Config{Provider: "voyage", Mode: mode, APIURL: provider.URL, APIKey: "mock-only", Dimensions: 2, Timeout: 10 * time.Second})
		require.NoError(t, err)
		require.True(t, db.SetEmbedder(embedder))
		host := newBoltExecutorHost(t, db)
		boltConfig := bolt.DefaultConfig()
		boltConfig.DatabaseExecutorOptions = host.DatabaseScopedExecutorOptions
		server := bolt.NewWithDatabaseManager(boltConfig, NewDBQueryExecutor(db), host.GetDatabaseManager())
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		served := make(chan error, 1)
		go func() { served <- server.Serve(listener) }()
		t.Cleanup(func() {
			require.NoError(t, server.Close())
			require.NoError(t, <-served)
		})
		driver, err := neo4j.NewDriverWithContext("bolt://"+listener.Addr().String(), neo4j.NoAuth())
		require.NoError(t, err)
		t.Cleanup(func() { _ = driver.Close(context.Background()) })
		return driver
	}
	far, gateway := serve(embed.VoyageModeMultimodal), serve(embed.VoyageModeText)
	run := func(database, statement string, params map[string]any) ([]*neo4j.Record, error) {
		session := gateway.NewSession(t.Context(), neo4j.SessionConfig{DatabaseName: database})
		defer session.Close(context.Background())
		result, err := session.Run(t.Context(), statement, params)
		if err != nil {
			return nil, err
		}
		return result.Collect(t.Context())
	}
	target := far.Target()
	_, err := run("system", "CREATE COMPOSITE DATABASE shops ALIAS far FOR DATABASE nornic AT '"+target.String()+"' USER 'reader' PASSWORD 'unused' TYPE remote ACCESS read", nil)
	require.NoError(t, err)
	const picture = "data:image/png;base64,iVBORw0KGgo="
	params := map[string]any{"q": []any{map[string]any{"type": "image_base64", "image_base64": picture}}}
	const call = "CALL db.index.vector.embed($q, {inputType: 'document'}) YIELD embedding RETURN embedding"
	for range 2 { // no answer is kept
		records, err := run("shops", "USE shops.far "+call, params)
		require.NoError(t, err)
		require.Equal(t, []any{0.5, 0.25}, records[0].Values[0])
		body := <-bodies
		require.Contains(t, body, picture)
		require.Contains(t, body, `"input_type":"document"`)
	}
	_, err = run("nornic", call, params)
	require.ErrorContains(t, err, "takes text only", "the gateway's own model")
	require.Empty(t, bodies)
}

func mib(bytes uint64) float64 { return float64(bytes) / (1 << 20) }
