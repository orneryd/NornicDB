package server

import (
	"errors"
	"net/http"
	"sync"
	"time"
)

// longResponseWriter leaves the request's execution time outside the HTTP
// response write budget. It restores that budget before the first byte, so a
// slow client cannot hold the connection indefinitely after work completes.
type longResponseWriter struct {
	http.ResponseWriter
	controller *http.ResponseController
	timeout    time.Duration
	once       sync.Once
}

func (w *longResponseWriter) beginResponse() {
	w.once.Do(func() { _ = w.controller.SetWriteDeadline(time.Now().Add(w.timeout)) })
}

func (w *longResponseWriter) WriteHeader(status int) {
	w.beginResponse()
	w.ResponseWriter.WriteHeader(status)
}

func (w *longResponseWriter) Write(data []byte) (int, error) {
	w.beginResponse()
	return w.ResponseWriter.Write(data)
}

func (w *longResponseWriter) Flush() { _ = w.FlushError() }

func (w *longResponseWriter) FlushError() error {
	w.beginResponse()
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *longResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// allowLongResponse clears the server-wide deadline only for handlers that
// legitimately outlive it. The returned writer starts a fresh, bounded write
// period when those handlers begin their response.
func (s *Server) allowLongResponse(w http.ResponseWriter) (http.ResponseWriter, error) {
	if s.config.WriteTimeout <= 0 {
		return w, nil
	}
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil {
		if errors.Is(err, http.ErrNotSupported) {
			return w, nil
		}
		return nil, err
	}
	return &longResponseWriter{ResponseWriter: w, controller: controller, timeout: s.config.WriteTimeout}, nil
}
