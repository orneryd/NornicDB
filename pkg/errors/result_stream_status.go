package errors

import (
	stderrors "errors"

	"github.com/orneryd/nornicdb/pkg/resultstream"
)

// ResultStreamStatus classifies continuation failures for Cypher protocols.
// HTTP search routes use their own HTTP status contract; this maps the same
// errors when a continuation is executed as a Cypher statement.
func ResultStreamStatus(err error) (code, message string, ok bool) {
	if err == nil {
		return "", "", false
	}
	if stderrors.Is(err, resultstream.ErrCapacity) || stderrors.Is(err, resultstream.ErrClosed) {
		return TransientDatabaseUnavailable, err.Error(), true
	}
	if stderrors.Is(err, resultstream.ErrDisabled) {
		return "Neo.ClientError.Statement.UnsupportedOperation", err.Error(), true
	}
	if stderrors.Is(err, resultstream.ErrExpiredQID) || stderrors.Is(err, resultstream.ErrGoneQID) || stderrors.Is(err, resultstream.ErrInvalidated) {
		return "Neo.ClientError.Statement.EntityNotFound", err.Error(), true
	}
	return "", "", false
}
