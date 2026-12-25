package audit

import (
	"crypto/sha256"
	"encoding/hex"
)

// What a statement did to the data. Logger.answerWaits tells them apart.
const (
	actionStatementRead  = "statement_read"
	actionStatementWrite = "statement_write"
)

// LogStatement records a statement attempt without placing its text, literals
// or parameters in the audit trail. Success means execution completed; an
// enclosing explicit transaction can still be rolled back later. It returns
// without waiting for the disk unless Config.SyncChanges makes a changing
// statement wait.
func (l *Logger) LogStatement(userID, username, database, statement, protocol string, write, success bool, reason string) error {
	if l == nil {
		return nil
	}
	eventType, action := EventDataRead, actionStatementRead
	if write {
		eventType, action = EventDataUpdate, actionStatementWrite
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
	})
}
