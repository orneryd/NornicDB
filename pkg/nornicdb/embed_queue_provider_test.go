package nornicdb

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// failingProvider takes several documents in a request and answers each one by answer.
type failingProvider struct {
	*mockEmbedder
	answer func(at time.Duration, texts []string) error
	began  time.Time
	mu     sync.Mutex
	asked  []askedTexts
	part   bool // a failed call brings documents all the same
}

type askedTexts struct {
	at    time.Duration
	texts []string
}

func (p *failingProvider) EmbedDocumentBatchChunks(_ context.Context, texts []string, _, _ int) ([]*embed.DocumentChunkResult, error) {
	at := time.Since(p.began)
	p.mu.Lock()
	p.asked = append(p.asked, askedTexts{at, slices.Clone(texts)})
	p.mu.Unlock()
	err := p.answer(at, texts)
	if err != nil && !p.part {
		return nil, err
	}
	documents := make([]*embed.DocumentChunkResult, len(texts))
	for i, text := range texts {
		documents[i] = &embed.DocumentChunkResult{Chunks: []string{text}, Embeddings: [][]float32{make([]float32, p.Dimensions())}}
		documents[i].Embeddings[0][0] = 1
	}
	return documents, err
}

func (p *failingProvider) EmbedDocumentChunks(ctx context.Context, text string, size, overlap int) (*embed.DocumentChunkResult, error) {
	documents, err := p.EmbedDocumentBatchChunks(ctx, []string{text}, size, overlap)
	if err != nil {
		return nil, err
	}
	return documents[0], nil
}

func (p *failingProvider) requests() []askedTexts {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.asked)
}

// withFailingProvider runs a queue with its default settings beside a clock that leaps.
func withFailingProvider(t *testing.T, answer func(time.Duration, []string) error, texts []string, run func(*testing.T, *EmbedWorker, *storage.MemoryEngine, *failingProvider), configure ...func(*EmbedWorkerConfig)) {
	synctest.Test(t, func(t *testing.T) {
		store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
		store.SetEmbeddingsEnabled(true)
		for _, text := range texts {
			addText(t, store, text)
		}
		provider := &failingProvider{mockEmbedder: newMockEmbedder(), answer: answer, began: time.Now()}
		config := DefaultEmbedWorkerConfig()
		config.DeferWorkerStart = true
		for _, change := range configure {
			change(config)
		}
		worker := NewEmbedWorker(provider, store, config)
		t.Cleanup(worker.Close)
		worker.StartWorkers()
		run(t, worker, store, provider)
	})
}

func addText(t *testing.T, store storage.Engine, text string) {
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID("db:" + strings.ReplaceAll(text, " ", "-")), Labels: []string{"Doc"}, Properties: map[string]any{"content": text}})
	require.NoError(t, err)
}

func numbered(name string, count int) []string {
	texts := make([]string, count)
	for i := range texts {
		texts[i] = fmt.Sprintf("%s %05d", name, i)
	}
	return texts
}

func answeredWith(status int) error {
	return &embed.ProviderError{Provider: "test", StatusCode: status, Body: "no"}
}

// A provider that is away for 40 seconds, longer than the retries of a text, costs no text.
func TestProviderOutageCostsNoText(t *testing.T) {
	withFailingProvider(t, func(at time.Duration, _ []string) error {
		if at < 40*time.Second {
			return answeredWith(503)
		}
		return nil
	}, numbered("text", 3), func(t *testing.T, worker *EmbedWorker, _ *storage.MemoryEngine, provider *failingProvider) {
		time.Sleep(2 * time.Minute)
		t.Logf("%+v requests at %v", worker.Stats(), provider.requests())
		require.Zero(t, worker.Stats().Parked, "given up")
		require.Equal(t, 3, worker.Stats().Processed)
		require.Zero(t, worker.PendingEmbeddingsCount())
		require.LessOrEqual(t, len(provider.requests()), 10)
	})
}

// limitedFor is a limit that names the time until it ends.
type limitedFor struct {
	*embed.ProviderError
	wait time.Duration
}

func (e limitedFor) Unwrap() error             { return e.ProviderError }
func (e limitedFor) RetryDelay() time.Duration { return e.wait }

// A wait that the provider asks for holds for every text, also for one that is new.
func TestProviderIsNotAskedWithinTheWaitItAskedFor(t *testing.T) {
	const wait = 5 * time.Minute
	refused := false
	withFailingProvider(t, func(at time.Duration, _ []string) error {
		if refused {
			return nil
		}
		refused = true
		return limitedFor{answeredWith(429).(*embed.ProviderError), wait}
	}, numbered("text", 100), func(t *testing.T, worker *EmbedWorker, store *storage.MemoryEngine, provider *failingProvider) {
		time.Sleep(time.Minute)
		addText(t, store, "a new one")
		worker.TriggerImmediate()
		time.Sleep(wait + time.Minute)
		asked := provider.requests()
		require.Greater(t, asked[1].at, asked[0].at+wait-time.Second)
		require.Len(t, asked[1].texts, 1, "one text finds out")
		require.Equal(t, 101, worker.Stats().Processed)
		require.LessOrEqual(t, len(asked), 2+4+4, "1, 2, 4, 8, 16 and then full calls")
	})
}

// A text that always fails holds up no other, is never given up, and is tried ever more rarely.
func TestTextThatAlwaysFailsHoldsUpNoOther(t *testing.T) {
	for _, status := range []int{429, 500, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			bad := func(text string) bool { return strings.Contains(text, "bad") }
			withFailingProvider(t, func(_ time.Duration, texts []string) error {
				if slices.ContainsFunc(texts, bad) {
					return answeredWith(status)
				}
				return nil
			}, append(numbered("bad", 1), numbered("text", 200)...), func(t *testing.T, worker *EmbedWorker, store *storage.MemoryEngine, provider *failingProvider) {
				time.Sleep(3 * time.Minute)
				require.Equal(t, 200, worker.Stats().Processed)
				time.Sleep(6 * time.Hour)
				addText(t, store, "a new one")
				worker.TriggerImmediate()
				time.Sleep(2 * time.Minute)
				require.Equal(t, 201, worker.Stats().Processed)
				require.Zero(t, worker.Stats().Parked)
				require.Equal(t, 1, worker.PendingEmbeddingsCount())
				tries, last, longest := 0, time.Duration(0), time.Duration(0)
				for _, request := range provider.requests() {
					if slices.ContainsFunc(request.texts, bad) {
						tries++
						last, longest = request.at, max(longest, request.at-last)
					}
				}
				t.Log("tries of the bad text in six hours:", tries, "the longest wait:", longest)
				require.Less(t, tries, 6*4+40)
				if status == 500 {
					require.Greater(t, longest, 30*time.Minute, "an eighth of its age")
				} else {
					require.InDelta(t, 15, longest.Minutes(), 1)
				}
			})
		})
	}
}

// An hour in which the provider says 500: nobody knows whose failure that is. No text is given
// up, and the provider is not asked for each of them.
func TestHourOfServerErrorsCostsNoText(t *testing.T) {
	const count = 3000
	withFailingProvider(t, func(at time.Duration, _ []string) error {
		if at < time.Hour {
			return answeredWith(500)
		}
		return nil
	}, numbered("text", count), func(t *testing.T, worker *EmbedWorker, _ *storage.MemoryEngine, provider *failingProvider) {
		time.Sleep(time.Hour)
		during := len(provider.requests())
		worker.claimMu.Lock()
		records := len(worker.nodeRetries)
		worker.claimMu.Unlock()
		time.Sleep(time.Hour)
		t.Logf("in the outage %d requests and %d records, after it %d requests", during, records, len(provider.requests())-during)
		require.Zero(t, worker.Stats().Parked)
		require.Equal(t, count, worker.Stats().Processed)
		require.LessOrEqual(t, during, 1810)
	})
}

// Where full calls always run into the time limit, the calls shrink and grow again, and every
// text is embedded in calls that fit.
func TestCallsThatTakeTooLongBecomeSmaller(t *testing.T) {
	withFailingProvider(t, func(_ time.Duration, texts []string) error {
		if len(texts) > 8 {
			time.Sleep(30 * time.Second)
			return fmt.Errorf("failed to send request: %w", context.DeadlineExceeded)
		}
		return nil
	}, numbered("text", 300), func(t *testing.T, worker *EmbedWorker, _ *storage.MemoryEngine, provider *failingProvider) {
		time.Sleep(20 * time.Minute)
		require.Equal(t, 300, worker.Stats().Processed)
		require.LessOrEqual(t, len(provider.requests()), 5*(300/15+1), "1, 2, 4 and 8 texts for each call that is too long")
	})
}

// The failures of an outage do not count against a text that the provider refuses afterwards.
func TestOutageDoesNotCountAgainstARefusedText(t *testing.T) {
	refused := 0
	withFailingProvider(t, func(at time.Duration, _ []string) error {
		if at < 10*time.Minute {
			return answeredWith(503)
		}
		refused++
		return answeredWith(400)
	}, numbered("text", 1), func(t *testing.T, worker *EmbedWorker, _ *storage.MemoryEngine, _ *failingProvider) {
		time.Sleep(time.Hour)
		require.Equal(t, 1, worker.Stats().Parked)
		require.Equal(t, 1+DefaultEmbedWorkerConfig().MaxRetries, refused)
	})
}

// A provider that is away holds up only the databases that use it, and is asked once for all of them.
func TestProviderThatIsAwayHoldsUpOnlyItsDatabases(t *testing.T) {
	away := func(at time.Duration, _ []string) error {
		if at < 10*time.Minute {
			return answeredWith(503)
		}
		return nil
	}
	withFailingProvider(t, away, nil, func(t *testing.T, worker *EmbedWorker, store *storage.MemoryEngine, down *failingProvider) {
		up := &failingProvider{mockEmbedder: newMockEmbedder(), answer: func(time.Duration, []string) error { return nil }, began: time.Now()}
		worker.SetEmbedderResolver(func(id storage.NodeID) (embed.Embedder, error) {
			if strings.HasPrefix(string(id), "up:") {
				return up, nil
			}
			return down, nil
		})
		for _, database := range []string{"down1", "down2", "up", "zdown3"} {
			for _, text := range numbered("text", 100) {
				_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(database + ":" + strings.ReplaceAll(text, " ", "-")), Properties: map[string]any{"content": text}})
				require.NoError(t, err)
			}
		}
		worker.TriggerImmediate()
		time.Sleep(time.Minute)
		require.Equal(t, 100, worker.Stats().Processed)
		require.LessOrEqual(t, len(up.requests()), 8)
		require.LessOrEqual(t, len(down.requests()), 8, "0, 2, 4, 8, 16 and 32 seconds after one another")
		time.Sleep(15 * time.Minute)
		require.Equal(t, 400, worker.Stats().Processed)
	})
}

// An answer to a call from before a failure says nothing about the time after it.
func TestOlderAnswerDoesNotEndAWait(t *testing.T) {
	const wait = 5 * time.Minute
	var calls atomic.Int32
	synctest.Test(t, func(t *testing.T) {
		store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
		store.SetEmbeddingsEnabled(true)
		for _, text := range numbered("text", 100) {
			addText(t, store, text)
		}
		provider := &failingProvider{mockEmbedder: newMockEmbedder(), began: time.Now(), answer: func(time.Duration, []string) error {
			switch calls.Add(1) {
			case 1:
				time.Sleep(20 * time.Second) // it is answered while the limit holds
			case 2:
				return limitedFor{answeredWith(429).(*embed.ProviderError), wait}
			}
			return nil
		}}
		config := DefaultEmbedWorkerConfig()
		config.NumWorkers = 2
		worker := NewEmbedWorker(provider, store, config)
		t.Cleanup(worker.Close)
		time.Sleep(wait - time.Second)
		require.EqualValues(t, 2, calls.Load())
		require.Equal(t, 32, worker.Stats().Processed)
		time.Sleep(time.Minute)
		require.Equal(t, 100, worker.Stats().Processed)
	})
}

// When a wait is over, one worker asks, and the others wait for what it finds, also if the
// provider takes its time to refuse.
func TestOneWorkerAsksAProviderThatIsAway(t *testing.T) {
	const slow = 1500 * time.Millisecond
	withFailingProvider(t, func(at time.Duration, _ []string) error {
		if at < 10*time.Minute {
			time.Sleep(slow)
			return answeredWith(503)
		}
		return nil
	}, numbered("text", 300), func(t *testing.T, worker *EmbedWorker, _ *storage.MemoryEngine, provider *failingProvider) {
		time.Sleep(10 * time.Minute)
		asked := provider.requests()
		first := 0 // the calls from before the first refusal
		for first < len(asked) && asked[first].at < asked[0].at+slow {
			first++
		}
		require.LessOrEqual(t, first, 4)
		for i := first; i < len(asked); i++ {
			require.Len(t, asked[i].texts, 1)
			require.GreaterOrEqual(t, asked[i].at-asked[i-1].at, 2*time.Second, "call %d of %d", i, len(asked))
		}
		require.LessOrEqual(t, len(asked)-first, 15, "2, 4, 8, 16, 32 and then 60 seconds after one another")
		time.Sleep(10 * time.Minute)
		require.Equal(t, 300, worker.Stats().Processed)
	}, func(config *EmbedWorkerConfig) { config.NumWorkers = 4 })
}

// A provider that asks for hours, as one whose daily limit is used up, is asked again after 15 minutes.
func TestProviderIsAskedAgainAfterFifteenMinutesAtMost(t *testing.T) {
	withFailingProvider(t, func(at time.Duration, _ []string) error {
		if at < time.Minute {
			return limitedFor{answeredWith(429).(*embed.ProviderError), 2 * time.Hour}
		}
		return nil
	}, numbered("text", 1), func(t *testing.T, worker *EmbedWorker, _ *storage.MemoryEngine, provider *failingProvider) {
		time.Sleep(time.Hour)
		asked := provider.requests()
		require.Len(t, asked, 2)
		require.InDelta(t, 15, (asked[1].at - asked[0].at).Minutes(), 0.1)
		require.Equal(t, 1, worker.Stats().Processed)
	})
}

// While a provider waits, nothing of its databases is claimed, also no text whose own wait is over.
func TestNothingIsClaimedWhileItsProviderWaits(t *testing.T) {
	withFailingProvider(t, func(time.Duration, []string) error { return answeredWith(503) }, numbered("text", 5),
		func(t *testing.T, worker *EmbedWorker, _ *storage.MemoryEngine, provider *failingProvider) {
			time.Sleep(10*time.Minute + 10*time.Second)
			sent := 0
			for _, request := range provider.requests() {
				sent += len(request.texts)
			}
			worker.claimMu.Lock()
			defer worker.claimMu.Unlock()
			require.Len(t, worker.nodeRetries, 5, "each has failed alone")
			require.EqualValues(t, sent, worker.claimSequence, "each claim is for a call")
		})
}

// A database goes on right after the wait of its provider, also beside another one with much work.
func TestDatabaseGoesOnAfterItsWaitBesideABusyOne(t *testing.T) {
	refused := false
	withFailingProvider(t, func(time.Duration, []string) error {
		if refused {
			return nil
		}
		refused = true
		return answeredWith(503)
	}, nil, func(t *testing.T, worker *EmbedWorker, store *storage.MemoryEngine, once *failingProvider) {
		busy := &failingProvider{mockEmbedder: newMockEmbedder(), answer: func(time.Duration, []string) error { return nil }, began: time.Now()}
		worker.SetEmbedderResolver(func(id storage.NodeID) (embed.Embedder, error) {
			if strings.HasPrefix(string(id), "z:") {
				return busy, nil
			}
			return once, nil
		})
		for database, count := range map[string]int{"a": 32, "z": 1000} {
			for _, text := range numbered("text", count) {
				_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(database + ":" + strings.ReplaceAll(text, " ", "-")), Properties: map[string]any{"content": text}})
				require.NoError(t, err)
			}
		}
		worker.TriggerImmediate()
		time.Sleep(time.Minute)
		require.Equal(t, 1032, worker.Stats().Processed)
		asked := once.requests()
		require.Less(t, asked[1].at-asked[0].at, 4*time.Second)
	})
}

// What a failed call brings for its only text is no whole document.
func TestFailedCallForOneTextIsNoAnswer(t *testing.T) {
	withFailingProvider(t, func(at time.Duration, _ []string) error {
		if at < 2*time.Second {
			return answeredWith(503)
		}
		return nil
	}, nil, func(t *testing.T, worker *EmbedWorker, store *storage.MemoryEngine, provider *failingProvider) {
		provider.part = true
		addText(t, store, "text")
		worker.TriggerImmediate()
		time.Sleep(time.Minute)
		require.Len(t, provider.requests(), 2)
		require.Equal(t, 1, worker.Stats().Processed)
	})
}

// An answer that breaks off over HTTP/2, more often than a text may fail, costs no text.
func TestAnswersThatBreakOffCostNoText(t *testing.T) {
	var asked atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if asked.Add(1) > 6 {
			_, _ = w.Write([]byte(`{"data": [{"index": 0, "embedding": [1, 2]}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data": [`))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	before := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = before })
	provider, err := embed.NewEmbedder(t.Context(), &embed.Config{Provider: "openai", APIURL: server.URL, APIPath: "/v1/embeddings", APIKey: "mock-only", Model: "test", Dimensions: 2, Timeout: 5 * time.Second})
	require.NoError(t, err)
	store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	store.SetEmbeddingsEnabled(true)
	addText(t, store, "text")
	config := DefaultEmbedWorkerConfig()
	config.BatchDelay, config.ProviderRetryBackoff, config.ProviderRetryBackoffMax = time.Millisecond, 20*time.Millisecond, 50*time.Millisecond
	worker := NewEmbedWorker(embed.NewTracedEmbedder(embed.NewCachedEmbedder(provider, 10)), store, config)
	t.Cleanup(worker.Close)
	require.Eventually(t, func() bool { return worker.Stats().Processed+worker.Stats().Parked == 1 }, 20*time.Second, 5*time.Millisecond)
	require.Zero(t, worker.Stats().Parked)
}
