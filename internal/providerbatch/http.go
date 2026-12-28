package providerbatch

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"syscall"
)

// Do sends an HTTP request that carries texts, as Send does, and asks once more at the last
// moment: with the connection there, right before the first byte of the body is written. A
// request can wait long for its connection, and the answer can change meanwhile. A redirect
// that hands the body on (307, 308) and a request that the transport repeats take their body
// anew, and that one asks again. From a yes there the texts count as with the provider and
// are sent to the end.
//
// The outcome is one for the whole call, however many bodies it takes, and only end tells it:
//   - A no, at whichever body, is ErrNotSent: no further one is handed over. The first service
//     of a redirect can have the texts by then.
//   - If a body was handed over, to whichever service, and no answer comes, that is a failure,
//     since nobody can tell whether the texts have arrived.
//   - While the question is answered nothing is sent, so the client or the service can end the
//     request. Then the yes comes too late. If no body was handed over before, that is
//     ErrNotSent too.
//   - No connection, or a kept one that the service closes before the first byte, is a failure.
func Do(ctx context.Context, client *http.Client, request *http.Request) (*http.Response, error) {
	return Send(ctx, func() (*http.Response, error) {
		if _, asks := ctx.Value(questionKey{}).(func() error); !asks || request.Body == nil || request.Body == http.NoBody {
			return client.Do(request)
		}
		last := &lastQuestion{ask: Question(ctx)}
		// The length of the request stays as it is, so it is not sent in chunks.
		request := request.WithContext(httptrace.WithClientTrace(request.Context(), &httptrace.ClientTrace{GotConn: last.connected}))
		request.Body = &askingBody{ReadCloser: request.Body, question: last}
		if takeBody := request.GetBody; takeBody != nil {
			request.GetBody = func() (io.ReadCloser, error) {
				body, err := takeBody()
				if err != nil {
					return nil, err
				}
				return &askingBody{ReadCloser: body, question: last}, nil
			}
		}
		response, err := client.Do(request)
		if notSent := last.end(err != nil, response != nil && response.StatusCode == http.StatusRequestTimeout); notSent != nil {
			if response != nil {
				_ = response.Body.Close()
			}
			return nil, notSent
		}
		return response, err
	})
}

// lastQuestion is the question of one Do, for each body that it takes.
type lastQuestion struct {
	ask  func() error
	over atomic.Bool // the client has answered; the transport can still read a body

	mu      sync.Mutex
	conn    net.Conn // of the latest request, nil if the transport does not tell
	refused error    // the answer was no
	late    bool     // a yes came when the request had ended
	handed  bool     // a body was handed over
}

func (q *lastQuestion) connected(info httptrace.GotConnInfo) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.conn = info.Conn
}

// allows reports whether body may be handed over now. When Do has returned nobody is asked
// any more, as whoever asks has gone on.
func (q *lastQuestion) allows(body *askingBody) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.refused == nil && !q.over.Load() {
		q.refused = asked(q.ask)
	}
	if q.refused != nil {
		return false
	}
	if q.over.Load() || body.closed.Load() || isClosed(q.conn) {
		q.late = true
		return false
	}
	q.handed = true
	return true
}

// end is ErrNotSent if the texts were held back, and nil if the outcome of the client counts:
// it has failed, or was answered, with 408 if the service has waited for the texts in vain.
func (q *lastQuestion) end(failed, waitedInVain bool) error {
	q.over.Store(true) // before the lock: a question that is being answered comes too late
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.refused == nil && !q.handed && (waitedInVain || failed && q.late) {
		return ErrNotSent
	}
	return q.refused
}

// isClosed reports whether a connection was closed on this side. Go's transport does so when
// a request ends early: at the client's time limit, when its context is cancelled, or when
// the service closes. With HTTP/1 it says so in no other way while it reads a body; with
// HTTP/2 it closes the body as well. An operation on the socket that does nothing tells a
// closed one. This relies on how the transport works, so TestEndedRequestIsSeen fails for
// HTTP/1, TLS and HTTP/2 each if that changes. A connection of another kind is not known,
// and counts as open: then the texts are handed over.
func isClosed(conn net.Conn) bool {
	if secure, ok := conn.(interface{ NetConn() net.Conn }); ok {
		conn = secure.NetConn() // TLS
	}
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return false
	}
	raw, err := socket.SyscallConn()
	if err == nil {
		err = raw.Control(func(uintptr) {})
	}
	return errors.Is(err, net.ErrClosed)
}

// errHeldBack is what the transport gets from a body that is not handed over. It does not say
// ErrNotSent, because the transport can pass it on or not, and an earlier body can have left.
var errHeldBack = errors.New("the request ended before its texts were handed over")

// askingBody asks at its first byte.
type askingBody struct {
	io.ReadCloser
	question *lastQuestion
	asked    bool
	closed   atomic.Bool
}

func (b *askingBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil // takes nothing, so it asks nothing
	}
	if !b.asked {
		if !b.question.allows(b) {
			return 0, errHeldBack
		}
		b.asked = true
	}
	return b.ReadCloser.Read(p)
}

func (b *askingBody) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

// asked is the answer to a question; a no is always ErrNotSent.
func asked(ask func() error) error {
	err := ask()
	if err != nil && !errors.Is(err, ErrNotSent) {
		err = errors.Join(ErrNotSent, err)
	}
	return err
}
