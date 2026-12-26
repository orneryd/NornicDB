// Author: Codex, NOR-180 localized status diagnostics, 2026-10-27.
package bolt

import (
	"errors"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/resultstream"
)

func (s *Session) sendRunQueryFailure(err error, query string) error {
	var refused *memory.RefusedError
	if errors.As(err, &refused) {
		// The answer also carries what the rollback of the transaction meets.
		return s.sendApplicationAdmissionFailure(refused.Cause)
	}
	err = nornicerrors.NormalizeTerminalOutcome(err)
	code, message := nornicerrors.RenderStatusWithFallback(err, s.localize, nornicerrors.ResultStreamStatus)
	var oversized *resultstream.PageSizeExceededError
	if !errors.As(err, &oversized) {
		return s.sendRunFailureWithDetail(code, message, boltErrorDetail(err))
	}
	s.failedUntilReset = true
	return s.sendFailureWithMetadata(code, message, boltErrorDetail(err), map[string]any{
		"request_status": "page_size_exceeded", "max_page_size": int64(oversized.MaxPageSize), "http_code": int64(400),
	})
}
