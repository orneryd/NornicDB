package embed

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"

	"github.com/orneryd/nornicdb/internal/providerbatch"
)

// Fault says whose failure it is that a text got no vector.
type Fault uint8

const (
	FaultOfText     Fault = iota // the text's or its request's: it is refused again
	FaultOfProvider              // the provider's, its limit's, its key's, or that of the way to it: every text fares alike
	FaultUnknown                 // nobody can know: a provider that is out of order says the same as one that can't take this text
)

// ErrNoProvider reports that there is no provider to send a text to.
var ErrNoProvider = errors.New("embedding provider is not configured")

// FaultOf is the one place that judges a failure, for every provider. An error that says
// nothing more counts against the text.
func FaultOf(err error) Fault {
	var answer interface{ HTTPStatus() int }
	var network net.Error
	switch {
	case errors.As(err, &answer):
		switch status := answer.HTTPStatus(); status {
		case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusNotFound, http.StatusConflict, http.StatusTooEarly,
			http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return FaultOfProvider
		default:
			if status == http.StatusRequestTimeout || status >= 500 {
				return FaultUnknown
			}
		}
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout(), errors.Is(err, providerbatch.ErrUnreadable):
		return FaultUnknown // a long text can take too long, and a proxy can answer
	case errors.Is(err, ErrNoProvider), network != nil, errors.Is(err, providerbatch.ErrNoAnswer):
		return FaultOfProvider
	}
	return FaultOfText
}

// ProviderError reports a failed remote embedding request and whether retrying
// the same request can reasonably succeed without changing its input.
type ProviderError struct {
	Provider   string
	StatusCode int
	Body       string
}

func (e *ProviderError) Error() string {
	return fmt.Sprintf("%s returned %d: %s", e.Provider, e.StatusCode, e.Body)
}

// HTTPStatus is for FaultOf.
func (e *ProviderError) HTTPStatus() int { return e.StatusCode }

// Retryable reports whether the status represents a transient failure.
func (e *ProviderError) Retryable() bool {
	return e.StatusCode == 408 || e.StatusCode == 409 || e.StatusCode == 425 ||
		e.StatusCode == 429 || e.StatusCode >= 500
}

// IsRetryableError defaults unknown errors to retryable because transports,
// timeouts, and third-party embedders may recover on a later attempt.
func IsRetryableError(err error) bool {
	if err == nil {
		return false
	}
	type retryable interface{ Retryable() bool }
	var classified retryable
	if errors.As(err, &classified) {
		return classified.Retryable()
	}
	return true
}

// UnusableEmbeddingError reports a provider answer that isn't one usable
// vector per input: a vector missing (Got < Want inputs), empty, non-finite,
// or of another dimension than the embedder's. It is a failed embedding, never a
// result to search with or cache. It isn't
// retryable, so the embed worker splits a batch down to the input the
// provider can't embed instead of retrying the whole batch; a search asks
// again on its next call, since nothing is cached.
type UnusableEmbeddingError struct {
	Input      int  // the input's index; -1 when vectors are missing
	Dimensions int  // the vector's length
	Want       int  // the expected count (Input -1) or dimension
	NonFinite  bool // at least one coordinate is NaN or infinity
}

func (e *UnusableEmbeddingError) Error() string {
	switch {
	case e.Input < 0:
		return fmt.Sprintf("embedding provider returned %d vectors for %d inputs", e.Dimensions, e.Want)
	case e.NonFinite:
		return fmt.Sprintf("embedding provider returned a non-finite value for input %d", e.Input)
	case e.Dimensions == 0:
		return fmt.Sprintf("embedding provider returned an empty vector for input %d", e.Input)
	}
	return fmt.Sprintf("embedding provider returned %d dimensions for input %d; the embedder has %d", e.Dimensions, e.Input, e.Want)
}

// Retryable is false: retrying the same batch would get the same answer for
// the input; the embed worker isolates it instead.
func (e *UnusableEmbeddingError) Retryable() bool { return false }

// CheckEmbeddings returns an *UnusableEmbeddingError unless vectors holds
// count non-empty, finite vectors, each of dimensions values when dimensions > 0.
func CheckEmbeddings(vectors [][]float32, count, dimensions int) error {
	if len(vectors) != count {
		return &UnusableEmbeddingError{Input: -1, Dimensions: len(vectors), Want: count}
	}
	for index, vector := range vectors {
		if len(vector) == 0 {
			return &UnusableEmbeddingError{Input: index}
		}
		if dimensions > 0 && len(vector) != dimensions {
			return &UnusableEmbeddingError{Input: index, Dimensions: len(vector), Want: dimensions}
		}
		for _, value := range vector {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return &UnusableEmbeddingError{Input: index, Dimensions: len(vector), Want: dimensions, NonFinite: true}
			}
		}
	}
	return nil
}
