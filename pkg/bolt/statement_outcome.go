package bolt

import (
	"context"
	"sync"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/cypher"
)

// statementOutcome is the one owner of what the audit log says about a RUN. The
// line is written once, by whoever learns first how the statement ended, and
// before the answer that tells the client:
//
//   - RUN has the whole result: before the answer to RUN.
//   - The rows are sent while the statement still produces them (lazyResult):
//     before the answer that ends the result. RUN's SUCCESS and the rows until
//     then say nothing about the end, and it can still fail.
//
// The audit log decides how long settle waits for the disk. A nil
// *statementOutcome is a session without an audit log.
type statementOutcome struct {
	once   sync.Once
	record *cypher.StatementRecord
	log    func(change audit.Change, completed bool)
}

// observe returns the context to run the statement with, so that the outcome
// knows what the statement changes.
func (o *statementOutcome) observe(ctx context.Context) context.Context {
	if o != nil {
		ctx, o.record = cypher.WithStatementRecord(ctx)
	}
	return ctx
}

func (o *statementOutcome) settle(completed bool) {
	if o != nil {
		o.once.Do(func() {
			change := audit.NoChange // refused before it ran
			if o.record != nil {
				change = o.record.Change()
			}
			o.log(change, completed)
		})
	}
}

func (s *Session) newStatementOutcome(database, query string) *statementOutcome {
	if s.server == nil || s.server.config.AuditLogger == nil {
		return nil
	}
	config, userID, username := s.server.config, "", ""
	if s.authResult != nil {
		userID, username = s.authResult.PrincipalID, s.authResult.Username
	}
	return &statementOutcome{log: func(change audit.Change, completed bool) {
		reason := ""
		if !completed {
			reason = "statement_failed"
		}
		if err := config.AuditLogger.LogStatementChange(userID, username, database, query, "bolt", change, completed, reason); err != nil && config.Logger != nil {
			config.Logger.Error("audit event write failed", "error", err)
		}
	}}
}
