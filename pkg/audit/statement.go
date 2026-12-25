package audit

import (
	"crypto/sha256"
	"encoding/hex"
)

// LogStatement records a statement attempt without placing its text, literals
// or parameters in the audit trail. Success means execution completed; an
// enclosing explicit transaction can still be rolled back later. write says
// whether the statement has changed something. It is short for
// LogStatementChange with NoChange or DataChange.
func (l *Logger) LogStatement(userID, username, database, statement, protocol string, write, success bool, reason string) error {
	change := NoChange
	if write {
		change = DataChange
	}
	return l.LogStatementChange(userID, username, database, statement, protocol, change, success, reason)
}

// LogStatementChange records a statement as LogStatement does, for a caller that
// knows what the statement has changed (cypher.StatementRecord). It returns
// without waiting for the disk where Logger.answerWaits says so for this change.
func (l *Logger) LogStatementChange(userID, username, database, statement, protocol string, change Change, success bool, reason string) error {
	if l == nil {
		return nil
	}
	eventType, action := EventDataRead, "statement_read"
	if change >= DataChange {
		eventType, action = EventDataUpdate, "statement_write"
	}
	hash := sha256.Sum256([]byte(statement))
	return l.Log(Event{
		Type:       eventType,
		UserID:     userID,
		Username:   username,
		Resource:   "database",
		ResourceID: database,
		Action:     action,
		Success:    success,
		Reason:     reason,
		Metadata: map[string]string{
			"protocol":       protocol,
			"statement_hash": hex.EncodeToString(hash[:]),
		},
		Change: change,
	})
}
