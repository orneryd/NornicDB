package providerbatch

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const sentText = "the text of a node"

// textServer notes every request that brings the text, with what tells how it was sent.
type textServer struct {
	mu     sync.Mutex
	texts  []string
	before func(w http.ResponseWriter, r *http.Request) bool // answers instead, or not
	after  func(w http.ResponseWriter)                       // answers when the text is there
}

func (s *textServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.before != nil && s.before(w, r) {
		return
	}
	body, err := io.ReadAll(r.Body)
	if len(body) == 0 && err != nil {
		panic(http.ErrAbortHandler) // no text came: the connection is closed
	}
	if len(body) > 0 {
		s.mu.Lock()
		s.texts = append(s.texts, fmt.Sprintf("%s %s length=%d chunked=%t complete=%t", r.Method, r.URL.Path, r.ContentLength, len(r.TransferEncoding) > 0, err == nil && string(body) == sentText))
		s.mu.Unlock()
	}
	if s.after != nil {
		s.after(w)
		return
	}
	_, _ = io.WriteString(w, "answer")
}

func (s *textServer) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.texts...)
}

func whole(path string) string {
	return fmt.Sprintf("POST %s length=%d chunked=false complete=true", path, len(sentText))
}

// answer is a question whose answer a test changes.
type answer struct {
	no    atomic.Bool
	asked atomic.Int32
	late  time.Duration // from the second time on
	text  string        // what post sends, sentText if empty
}

func (a *answer) ask() error {
	if a.asked.Add(1) > 1 {
		time.Sleep(a.late)
	}
	if a.no.Load() {
		return errors.New("paused")
	}
	return nil
}

func (a *answer) post(t *testing.T, client *http.Client, address string) (string, error) {
	return a.postUntil(t.Context(), t, client, address)
}

func (a *answer) postUntil(ctx context.Context, t *testing.T, client *http.Client, address string) (string, error) {
	ctx = WithQuestion(ctx, a.ask)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, strings.NewReader(cmp.Or(a.text, sentText)))
	require.NoError(t, err)
	response, err := Do(ctx, client, request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	text, err := io.ReadAll(response.Body)
	return string(text), err
}

// protocols are the ways in which Go's transport sends a request.
var protocols = []string{"HTTP/1", "TLS", "HTTP/2"}

// serve starts the server with one of them and returns a client for it.
func serve(t *testing.T, handler http.Handler, protocol string, change ...func(*httptest.Server)) (*httptest.Server, *http.Client) {
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = protocol == "HTTP/2"
	for _, apply := range change {
		apply(server)
	}
	if protocol == "HTTP/1" {
		server.Start()
	} else {
		server.StartTLS()
	}
	t.Cleanup(server.Close)
	return server, server.Client()
}

// A request can wait for its connection after the first question. The answer that counts is
// the one at the first byte of the text: if it is no by then, nothing of the text leaves.
func TestRequestThatWaitsForItsConnectionAsksAgain(t *testing.T) {
	for _, protocol := range protocols {
		for _, wait := range []string{"the dial", "a free connection"} {
			if protocol == "HTTP/2" && wait == "a free connection" {
				continue // HTTP/2 carries many requests over one connection
			}
			for _, no := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/no=%t", protocol, wait, no), func(t *testing.T) {
					handler := &textServer{}
					busy, free := make(chan struct{}), make(chan struct{})
					release := sync.OnceFunc(func() { close(free) })
					defer release()
					handler.before = func(w http.ResponseWriter, r *http.Request) bool {
						if r.URL.Path != "/busy" {
							return false
						}
						close(busy)
						<-free
						return true
					}
					server, client := serve(t, handler, protocol)
					transport := client.Transport.(*http.Transport)
					waiting := make(chan struct{})
					isWaiting := sync.OnceFunc(func() { close(waiting) })
					if wait == "the dial" {
						dial := transport.DialContext
						if dial == nil {
							dial = (&net.Dialer{}).DialContext
						}
						transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
							isWaiting()
							<-free
							return dial(ctx, network, address)
						}
					} else {
						transport.MaxConnsPerHost = 1
						go func() {
							if response, err := client.Get(server.URL + "/busy"); err == nil {
								_ = response.Body.Close()
							}
						}()
						<-busy
						isWaiting()
					}
					question := &answer{}
					done := make(chan error, 1)
					go func() { _, err := question.post(t, client, server.URL+"/"); done <- err }()
					<-waiting
					require.Eventually(t, func() bool { return question.asked.Load() == 1 }, 10*time.Second, time.Millisecond)
					time.Sleep(50 * time.Millisecond)
					question.no.Store(no) // a pause has answered
					release()
					err := <-done
					require.EqualValues(t, 2, question.asked.Load())
					if no {
						require.ErrorIs(t, err, ErrNotSent)
						require.Empty(t, handler.got())
						question.no.Store(false) // and the client still works
						_, err = question.post(t, client, server.URL+"/")
					}
					require.NoError(t, err)
					require.Equal(t, []string{whole("/")}, handler.got())
				})
			}
		}
	}
}

// A redirect that hands the text on is a new way out, so it asks. One that does not hand it
// on takes no text along.
func TestRedirectAsksAgain(t *testing.T) {
	for _, protocol := range protocols {
		for _, code := range []int{301, 302, 303, 307, 308} {
			for _, no := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%d/no=%t", protocol, code, no), func(t *testing.T) {
					question := &answer{}
					handler := &textServer{}
					handler.before = func(w http.ResponseWriter, r *http.Request) bool {
						if r.URL.Path != "/first" {
							return false
						}
						_, _ = io.Copy(io.Discard, r.Body)
						question.no.Store(no)
						http.Redirect(w, r, "/second", code)
						return true
					}
					server, client := serve(t, handler, protocol)
					text, err := question.post(t, client, server.URL+"/first")
					switch {
					case code < 307:
						require.NoError(t, err)
						require.Equal(t, "answer", text)
						require.Empty(t, handler.got())
						require.EqualValues(t, 2, question.asked.Load())
					case no:
						require.ErrorIs(t, err, ErrNotSent)
						require.Empty(t, handler.got())
						require.EqualValues(t, 3, question.asked.Load())
					default:
						require.NoError(t, err)
						require.Equal(t, []string{whole("/second")}, handler.got())
						require.EqualValues(t, 3, question.asked.Load())
					}
				})
			}
		}
	}
}

// The outcome is one for the whole call. When the service that redirects has the text, a next
// request that ends without it is a failure like any other, whatever the transport says.
func TestFailureAfterARedirectCounts(t *testing.T) {
	for _, protocol := range protocols {
		for _, end := range []string{"service aborts", "time limit of the client", "408"} {
			t.Run(protocol+"/"+end, func(t *testing.T) {
				t.Parallel()
				first, next := make(chan string, 1), &atomic.Int32{}
				// A server that aborts waits for the rest of a short text first.
				question := &answer{late: 600 * time.Millisecond, text: strings.Repeat(sentText, 60000)}
				handler := &textServer{}
				handler.before = func(w http.ResponseWriter, r *http.Request) bool {
					if r.URL.Path == "/first" {
						text, _ := io.ReadAll(r.Body)
						first <- string(text)
						http.Redirect(w, r, "/second", http.StatusTemporaryRedirect)
						return true
					}
					next.Add(1)
					for wait := 0; question.asked.Load() < 3 && wait < 5000; wait++ {
						time.Sleep(time.Millisecond) // the last question is being answered
					}
					switch end {
					case "service aborts":
						panic(http.ErrAbortHandler)
					case "408":
						w.Header().Set("Connection", "close")
						w.WriteHeader(http.StatusRequestTimeout)
						return true
					}
					return false
				}
				server, client := serve(t, handler, protocol)
				if end == "time limit of the client" {
					client.Timeout = time.Second
				}
				_, err := question.post(t, client, server.URL+"/first")
				select {
				case text := <-first:
					require.True(t, text == question.text, "it has the whole text")
				case <-time.After(10 * time.Second):
					require.FailNow(t, "the first service got no text", "%v", err)
				}
				require.EqualValues(t, 1, next.Load())
				require.EqualValues(t, 3, question.asked.Load())
				require.Empty(t, handler.got())
				if end == "408" {
					require.NoError(t, err) // it was answered
					return
				}
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrNotSent)
			})
		}
	}
}

// failingConn takes nothing any more once it is broken, as one that the service has closed.
type failingConn struct {
	net.Conn
	broken *atomic.Bool
}

func (c failingConn) Write(p []byte) (int, error) {
	if c.broken.Load() {
		return 0, errors.New("closed by the service")
	}
	return c.Conn.Write(p)
}

// The transport repeats a request on a new connection if the kept one was closed before it
// took anything. The repeated one asks at its first byte too, and brings the whole text.
func TestRepeatedBodyAsksAgain(t *testing.T) {
	for _, no := range []bool{true, false} {
		t.Run(fmt.Sprintf("no=%t", no), func(t *testing.T) {
			handler := &textServer{}
			server, client := serve(t, handler, "HTTP/1")
			question := &answer{}
			dials := 0
			broken := &atomic.Bool{}
			client.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				dials++
				if dials == 2 {
					question.no.Store(no)
				}
				conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if dials == 1 && err == nil {
					return failingConn{conn, broken}, nil
				}
				return conn, err
			}
			response, err := client.Get(server.URL + "/") // leaves a connection to be used again
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, response.Body)
			require.NoError(t, response.Body.Close())
			broken.Store(true)

			_, err = question.post(t, client, server.URL+"/")
			require.Equal(t, 2, dials, "it was not repeated")
			if no {
				require.ErrorIs(t, err, ErrNotSent)
				require.Empty(t, handler.got())
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{whole("/")}, handler.got())
		})
	}
}

// The request can end while the last question is being answered. The yes comes too late then:
// nothing is handed over, and that is no failure of the service. This is what isClosed relies
// on, for each protocol.
func TestEndedRequestIsSeen(t *testing.T) {
	for _, protocol := range protocols {
		for _, end := range []string{"time limit of the client", "context cancelled", "service closes"} {
			t.Run(protocol+"/"+end, func(t *testing.T) {
				t.Parallel()
				handler := &textServer{}
				server, client := serve(t, handler, protocol, func(s *httptest.Server) {
					if end == "service closes" {
						s.Config.ReadTimeout = time.Second
					}
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				switch end {
				case "time limit of the client":
					client.Timeout = time.Second
				case "context cancelled":
					time.AfterFunc(time.Second, cancel)
				}
				question := &answer{late: 2 * time.Second}
				_, err := question.postUntil(ctx, t, client, server.URL+"/")
				require.ErrorIs(t, err, ErrNotSent)
				require.EqualValues(t, 2, question.asked.Load())
				time.Sleep(50 * time.Millisecond)
				require.Empty(t, handler.got())
			})
		}
	}
}

// A slow answer alone does no harm: the connection is open, and the text is sent. What
// happens after that is no question of time either. A connection that breaks when the text
// was handed over is a failure, as nobody can tell whether it has arrived.
func TestSlowAnswerOnAnOpenConnection(t *testing.T) {
	for _, protocol := range protocols {
		for _, breaks := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/breaks=%t", protocol, breaks), func(t *testing.T) {
				t.Parallel()
				handler := &textServer{}
				if breaks {
					handler.after = func(http.ResponseWriter) { panic(http.ErrAbortHandler) }
				}
				server, client := serve(t, handler, protocol)
				_, err := (&answer{late: 1200 * time.Millisecond}).post(t, client, server.URL+"/")
				require.Equal(t, []string{whole("/")}, handler.got())
				if !breaks {
					require.NoError(t, err)
					return
				}
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrNotSent)
			})
		}
	}
}

// 408 says that the service has waited for the text in vain. That is so only if it was not
// handed over.
func TestServiceThatHasWaitedInVain(t *testing.T) {
	timeout := func(w http.ResponseWriter) {
		w.Header().Set("Connection", "close")
		http.Error(w, "no text came", http.StatusRequestTimeout)
	}
	for _, protocol := range protocols {
		for _, handed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/handed over=%t", protocol, handed), func(t *testing.T) {
				t.Parallel()
				handler, late := &textServer{after: timeout}, time.Duration(0)
				if !handed {
					handler.before, late = func(w http.ResponseWriter, _ *http.Request) bool { timeout(w); return true }, 600*time.Millisecond
				}
				server, client := serve(t, handler, protocol)
				text, err := (&answer{late: late}).post(t, client, server.URL+"/")
				if handed {
					require.NoError(t, err)
					require.Contains(t, text, "no text came")
					require.Equal(t, []string{whole("/")}, handler.got())
					return
				}
				require.ErrorIs(t, err, ErrNotSent)
				time.Sleep(50 * time.Millisecond)
				require.Empty(t, handler.got())
			})
		}
	}
}

// An application can have a transport of its own, which tells nothing of its connection, or
// a connection of another kind. Then nobody knows whether the request has ended, and the
// texts count as handed over: a failure stays a failure.
func TestUnknownConnectionCountsAsOpen(t *testing.T) {
	t.Run("transport", func(t *testing.T) {
		taken := 0
		client := &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
			text, err := io.ReadAll(r.Body)
			taken += len(text)
			return nil, errors.Join(errors.New("broken"), err)
		})}
		_, err := (&answer{late: 100 * time.Millisecond}).post(t, client, "http://service/")
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrNotSent)
		require.Equal(t, len(sentText), taken)
	})
	t.Run("connection", func(t *testing.T) {
		server, client := serve(t, &textServer{}, "HTTP/1")
		client.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
			return struct{ net.Conn }{conn}, err
		}
		client.Timeout = 200 * time.Millisecond
		_, err := (&answer{late: 600 * time.Millisecond}).post(t, client, server.URL+"/")
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrNotSent)
	})
}

// No connection at all is the service's failure too, or one that is down would be tried
// without a break.
func TestServiceThatIsNotThere(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	address := server.URL
	server.Close()
	question := &answer{}
	_, err := question.post(t, &http.Client{Transport: &http.Transport{}}, address)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNotSent)
	require.EqualValues(t, 1, question.asked.Load())
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A body asks when it is about to give its first byte, also one that can't be taken anew. A
// read of nothing asks nothing.
func TestBodyAsksAtItsFirstByte(t *testing.T) {
	for _, again := range []bool{true, false} {
		question := &answer{}
		ctx := WithQuestion(t.Context(), question.ask)
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://service/", strings.NewReader(sentText))
		require.NoError(t, err)
		if !again {
			request.GetBody = nil
		}
		_, err = Do(ctx, &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
			n, err := r.Body.Read(nil)
			require.NoError(t, err)
			require.Zero(t, n)
			require.EqualValues(t, 1, question.asked.Load())
			question.no.Store(true)
			text, err := io.ReadAll(r.Body)
			require.Empty(t, text)
			require.EqualValues(t, 2, question.asked.Load())
			return nil, err
		})}, request)
		require.ErrorIs(t, err, ErrNotSent)
	}
}

// A request of a caller has no question and goes out as it is. One that is asked keeps its
// length and can be taken anew.
func TestRequestKeepsItsForm(t *testing.T) {
	for _, asks := range []bool{false, true} {
		ctx := t.Context()
		if asks {
			ctx = WithQuestion(ctx, func() error { return nil })
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://service/", strings.NewReader(sentText))
		require.NoError(t, err)
		_, err = Do(ctx, &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
			_, wrapped := r.Body.(*askingBody)
			require.Equal(t, asks, wrapped)
			require.EqualValues(t, len(sentText), r.ContentLength)
			require.NotNil(t, r.GetBody)
			for range 2 {
				body, err := r.GetBody()
				require.NoError(t, err)
				text, err := io.ReadAll(body)
				require.NoError(t, err)
				require.Equal(t, sentText, string(text))
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})}, request)
		require.NoError(t, err)
	}

	// The transport can take a body when the request is over. It gets nothing then, and what it
	// makes of that, for example for whoever reads the answer, does not say "not sent".
	var kept *http.Request
	asked := 0
	ctx := WithQuestion(t.Context(), func() error { asked++; return nil })
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://service/", strings.NewReader(sentText))
	require.NoError(t, err)
	_, err = Do(ctx, &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		kept = r
		return &http.Response{StatusCode: http.StatusUnauthorized, Body: http.NoBody}, nil
	})}, request)
	require.NoError(t, err)
	_, err = io.ReadAll(kept.Body)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNotSent)
	require.Equal(t, 1, asked)
}
